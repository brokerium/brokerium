// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

//go:build e2e

package e2e

import (
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/brokerium/brokerium/internal/kafkalog"
)

// TestBoundedKafkaLogs runs real Kafka releases with the logging configuration the agent writes,
// rolled every second instead of every hour: rolled files appear for the logs of Kafka's default
// configuration, and only the newest ones of each log stay, while a planted rolled file that is
// too old goes. log4j2 of Kafka 4 deletes them at the rollover. log4j 1 of Kafka 3 rolls at most
// once a minute and keeps every file; the agent deletes them with kafkalog.Prune, here among
// planted recent files as well.
//
//	BROKERIUM_E2E_KAFKA4_IMAGE  image of Kafka 4 (default apache/kafka:4.3.1)
//	BROKERIUM_E2E_KAFKA3_IMAGE  image of Kafka 3 (default apache/kafka:3.9.2)
func TestBoundedKafkaLogs(t *testing.T) {
	heavy(t)
	if _, err := exec.LookPath("docker"); err != nil {
		t.Skip("docker is not installed")
	}
	tests := []struct {
		name, image string
		major       int
	}{
		{"Kafka 4", env("BROKERIUM_E2E_KAFKA4_IMAGE", "apache/kafka:"+labKafkaVersion), 4},
		{"Kafka 3", env("BROKERIUM_E2E_KAFKA3_IMAGE", "apache/kafka:3.9.2"), 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			runBoundedLogs(t, tt.image, tt.major)
		})
	}
}

// rolled matches the rolled files of a log of the test, which rolls every second.
func rolled(log string) *regexp.Regexp {
	return regexp.MustCompile(`^` + regexp.QuoteMeta(log) + `\.\d{4}-\d{2}-\d{2}-\d{2}-\d{2}-\d{2}$`)
}

func runBoundedLogs(t *testing.T, image string, major int) {
	const keep = 3
	limits := kafkalog.Limits{MaxAge: time.Hour, MaxFiles: keep, DatePattern: "yyyy-MM-dd-HH-mm-ss"}
	config, err := kafkalog.Config(major, limits)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	logs := filepath.Join(dir, "logs")
	name := kafkalog.FileName(major)
	// The container runs Kafka as another account, which writes the logs.
	if err := os.Mkdir(logs, 0o777); err != nil { //nolint:gosec // the account of the container writes here
		t.Fatal(err)
	}
	if err := os.Chmod(logs, 0o777); err != nil { //nolint:gosec // the umask may have dropped bits
		t.Fatal(err)
	}
	// A rolled file from before the limits: older than the maximum age.
	old := filepath.Join(logs, "server.log.2026-01-01-00-00-00")
	if err := os.WriteFile(old, []byte("old\n"), 0o666); err != nil { //nolint:gosec // Kafka deletes it as another account
		t.Fatal(err)
	}
	if err := os.Chtimes(old, time.Now().Add(-48*time.Hour), time.Now().Add(-48*time.Hour)); err != nil {
		t.Fatal(err)
	}
	planted := []string{filepath.Base(old)}
	if major == 3 {
		for i := range keep + 2 {
			name := fmt.Sprintf("controller.log.%s-00-00-0%d", time.Now().Format("2006-01-02"), i)
			if err := os.WriteFile(filepath.Join(logs, name), nil, 0o666); err != nil { //nolint:gosec // as above
				t.Fatal(err)
			}
			planted = append(planted, name)
		}
	}
	script := fmt.Sprintf(`#!/bin/bash
set -e
cat > /tmp/server.properties <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:9093
listeners=PLAINTEXT://:9092,CONTROLLER://:9093
advertised.listeners=PLAINTEXT://localhost:9092
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=/tmp/kraft-logs
offsets.topic.replication.factor=1
EOF
/opt/kafka/bin/kafka-storage.sh format -t "$(/opt/kafka/bin/kafka-storage.sh random-uuid)" -c /tmp/server.properties >/dev/null
export LOG_DIR=/logs KAFKA_LOG4J_OPTS=%q KAFKA_HEAP_OPTS="-Xmx384m -Xms384m"
exec /opt/kafka/bin/kafka-server-start.sh /tmp/server.properties
`, kafkalog.Option(major, "/cfg/"+name))
	for file, content := range map[string]string{name: string(config), "run.sh": script} {
		if err := os.WriteFile(filepath.Join(dir, file), []byte(content), 0o755); err != nil { //nolint:gosec // the script runs in the container
			t.Fatal(err)
		}
	}
	container := uniqueName(fmt.Sprintf("e2e-logs-%d-", major))
	if out, err := exec.Command("docker", "run", "-d", "--name", container, "--memory", "1g", "-v", dir+":/cfg:ro", "-v", logs+":/logs",
		"--entrypoint", "/cfg/run.sh", image).CombinedOutput(); err != nil {
		t.Fatalf("starting %s: %v\n%s", image, err, out)
	}
	t.Cleanup(func() {
		if t.Failed() {
			out, _ := exec.Command("docker", "logs", "--tail", "40", container).CombinedOutput()
			t.Logf("logs of %s:\n%s", container, out)
		}
		_ = exec.Command("docker", "rm", "-f", container).Run()
	})
	waitFor(t, 3*time.Minute, "Kafka to start", func() bool {
		raw, _ := os.ReadFile(filepath.Join(logs, "server.log"))
		return strings.Contains(string(raw), "Kafka Server started")
	})
	// Topics make the broker, the controller and the state change logger write, a second apart,
	// so their logs roll.
	for i := range 8 {
		if out, err := exec.Command("docker", "exec", container, "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092",
			"--create", "--topic", fmt.Sprintf("roll-%d", i), "--partitions", "3").CombinedOutput(); err != nil {
			t.Fatalf("creating a topic: %v\n%s", err, out)
		}
		time.Sleep(time.Second)
	}
	files := func() map[string][]string {
		entries, err := os.ReadDir(logs)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string][]string{}
		for _, e := range entries {
			for _, lg := range kafkalog.Logs {
				if rolled(lg.File).MatchString(e.Name()) {
					out[lg.File] = append(out[lg.File], e.Name())
				}
			}
		}
		return out
	}
	before := files()
	logged := []string{"controller.log", "state-change.log"}
	if major >= 4 {
		logged = append(logged, "server.log")
	}
	for _, lg := range logged {
		if !slices.ContainsFunc(before[lg], func(name string) bool { return !slices.Contains(planted, name) }) {
			t.Errorf("%s did not roll: %v", lg, before)
		}
	}
	if major == 3 {
		removed, err := kafkalog.Prune(logs, limits, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("the agent deleted %d rolled files of Kafka 3", len(removed))
	} else {
		// log4j2 deletes at the next rollover.
		waitFor(t, time.Minute, "log4j2 to delete the rolled files beyond the limits", func() bool {
			for _, f := range files() {
				if len(f) > keep {
					return false
				}
			}
			return true
		})
	}
	after := files()
	for lg, names := range after {
		if len(names) > keep {
			t.Errorf("%s keeps %d rolled files, want at most %d: %v", lg, len(names), keep, names)
		}
	}
	if slices.Contains(after["server.log"], filepath.Base(old)) {
		t.Errorf("the rolled file older than the maximum age stayed: %v", after["server.log"])
	}
	for _, lg := range kafkalog.Logs {
		if _, err := os.Stat(filepath.Join(logs, lg.File)); err != nil {
			t.Errorf("Kafka does not write %s: %v", lg.File, err)
		}
	}
	t.Logf("rolled files before the deletion %v, after it %v", before, after)
}

func waitFor(t *testing.T, timeout time.Duration, what string, done func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !done() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(time.Second)
	}
}

// checkAgentNodes checks what the agents of a Docker cluster report from 0.5.0, among it both data
// volumes of the nodes, and that its Kafka logs with the bounded logging configuration the agent
// wrote. Lab nodes run Kafka as a child of the agent, so autostart does not apply.
func checkAgentNodes(t *testing.T, c *client, clusterID string) {
	t.Helper()
	var res struct {
		Nodes []agentHost `json:"nodes"`
	}
	// Host facts arrive with the hello; the status of the nodes is the one after the start.
	waitFor(t, time.Minute, "the agents to report facts and paths", func() bool {
		c.must(http.StatusOK, "GET", "/api/v1/nodes?clusterId="+clusterID, nil, &res)
		for _, n := range res.Nodes {
			if n.HostFacts == nil || n.Status.Paths == nil || n.Status.Logging == nil {
				return false
			}
		}
		return len(res.Nodes) > 0
	})
	want := []string{"sealed-files", "artifacts", "host-facts", "paths", "logging", "sealed-config"}
	for _, n := range res.Nodes {
		if !slices.Equal(n.Capabilities, want) || n.SealPublicKey == nil || len(*n.SealPublicKey) != 44 {
			t.Errorf("%s: capabilities %v, seal key %v", n.Name, n.Capabilities, n.SealPublicKey)
		}
		f := n.HostFacts
		if f.OS == "" || f.Kernel == "" || f.MemoryBytes <= 0 || f.VMMaxMapCount <= 0 || f.KafkaUnitEnabled != "" || f.CollectedMs == 0 {
			t.Errorf("%s: host facts %+v", n.Name, f)
		}
		p := n.Status.Paths
		free := len(n.Status.Directories) == 2
		for _, d := range n.Status.Directories {
			free = free && d.FreeBytes > 0
		}
		if !slices.Equal(p.DataDirs, []string{"/var/lib/kafka/data", "/var/lib/kafka/data-2"}) || p.LogDir != "/var/lib/brokerium-agent/logs" ||
			p.ManagedDir != "/var/lib/brokerium-agent/kafka" || !free {
			t.Errorf("%s: paths %+v, directories %+v, want both data volumes with free space", n.Name, p, n.Status.Directories)
		}
		if l := n.Status.Logging; l.MaxAgeDays != 7 || l.MaxFiles != 100 {
			t.Errorf("%s: log limits %+v, want 7 days and 100 files", n.Name, l)
		}
	}
	node := res.Nodes[0].Name
	config, err := exec.Command("docker", "exec", node, "cat", "/var/lib/brokerium-agent/kafka/log4j2.yaml").CombinedOutput()
	if err != nil || !strings.Contains(string(config), "IfAccumulatedFileCount") {
		t.Errorf("the logging configuration on %s: %v\n%s", node, err, config)
	}
	cmdline, err := exec.Command("docker", "exec", node, "sh", "-c", "cat /proc/[0-9]*/cmdline | tr '\\0' ' '").CombinedOutput()
	if err != nil || !strings.Contains(string(cmdline), "-Dlog4j2.configurationFile=/var/lib/brokerium-agent/kafka/log4j2.yaml") {
		t.Errorf("Kafka on %s does not use the logging configuration of the agent: %v", node, err)
	}
	if out, err := exec.Command("docker", "exec", node, "test", "-s", "/var/lib/brokerium-agent/logs/server.log").CombinedOutput(); err != nil {
		t.Errorf("Kafka on %s writes no server.log: %v %s", node, err, out)
	}
}
