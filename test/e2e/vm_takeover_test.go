// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

//go:build e2e && enterprise

package e2e

import (
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/brokerium/brokerium/internal/edition"
)

// takeoverHosts are the lab hosts of TestAgentVMTakeover, apart from those of TestAgentVMs.
var takeoverHosts = []string{"vm-takeover-1", "vm-takeover-2", "vm-takeover-3"}

// operatorExporter is the JMX exporter javaagent the operator runs Kafka with.
const operatorExporter = "1.5.0"

// download fetches a file into .data/vm of the repository once and returns its path.
func download(t *testing.T, url, name string) string {
	t.Helper()
	path := filepath.Join("..", "..", ".data", "vm", name)
	if _, err := os.Stat(path); err == nil {
		return path
	}
	if out, err := exec.Command("curl", "-fsSL", "--retry", "3", "-o", path+".part", url).CombinedOutput(); err != nil {
		t.Fatalf("downloading %s: %v %s", url, err, out)
	}
	if err := os.Rename(path+".part", path); err != nil {
		t.Fatal(err)
	}
	return path
}

// operatorKafka installs Kafka on a lab host the way an operator would: a release in /opt/kafka,
// /etc/kafka/server.properties, data in /var/lib/kafka-data and kafka.service running as kafka
// with a heap and the JMX exporter in its environment, formatted for a static quorum of the three
// hosts as combined nodes.
func operatorKafka(t *testing.T, host string, id int, clusterID, release, exporter string) {
	t.Helper()
	// systemd of the hosts mounts a tmpfs on /tmp, so the files go to /opt.
	for _, f := range [][2]string{{release, "/opt/kafka.tgz"}, {exporter, "/opt/jmx_prometheus_javaagent.jar"}} {
		if out, err := exec.Command("docker", "cp", f[0], host+":"+f[1]).CombinedOutput(); err != nil {
			t.Fatalf("copying %s to %s: %v %s", f[0], host, err, out)
		}
	}
	ioThreads := 6
	if id == 2 {
		ioThreads = 7
	}
	voters := "1@vm-takeover-1:9093,2@vm-takeover-2:9093,3@vm-takeover-3:9093"
	script := fmt.Sprintf(`set -eu
id kafka >/dev/null 2>&1 || useradd --system --user-group --home-dir /var/lib/kafka --shell /usr/sbin/nologin kafka
rm -rf /opt/kafka /opt/kafka_2.13-%[1]s && tar -xzf /opt/kafka.tgz -C /opt && mv /opt/kafka_2.13-%[1]s /opt/kafka
mkdir -p /opt/jmx /etc/kafka /var/lib/kafka-data && mv /opt/jmx_prometheus_javaagent.jar /opt/jmx/jmx_prometheus_javaagent-%[6]s.jar
printf 'rules:\n- pattern: ".*"\n' > /opt/jmx/kafka.yml
cat > /etc/kafka/server.properties <<EOF
# Installed by hand
process.roles=broker,controller
node.id=%[2]d
controller.quorum.voters=%[3]s
listeners=PLAINTEXT://:9092,CONTROLLER://:9093
advertised.listeners=PLAINTEXT://%[4]s:9092,CONTROLLER://%[4]s:9093
controller.listener.names=CONTROLLER
inter.broker.listener.name=PLAINTEXT
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
log.dirs=/var/lib/kafka-data
num.io.threads=%[5]d
num.network.threads=3
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
default.replication.factor=3
min.insync.replicas=2
password.encoder.secret=e2e-takeover-secret
EOF
chmod 0644 /etc/kafka/server.properties
chown -R kafka:kafka /opt/kafka /var/lib/kafka-data
runuser -u kafka -- /opt/kafka/bin/kafka-storage.sh format --ignore-formatted -t %[7]s -c /etc/kafka/server.properties >/dev/null
cat > /etc/systemd/system/kafka.service <<EOF
[Unit]
Description=Apache Kafka installed by the operator
After=network-online.target

[Service]
User=kafka
Environment="KAFKA_HEAP_OPTS=-Xmx384m -Xms384m"
Environment="KAFKA_OPTS=-javaagent:/opt/jmx/jmx_prometheus_javaagent-%[6]s.jar=7071:/opt/jmx/kafka.yml"
ExecStart=/opt/kafka/bin/kafka-server-start.sh /etc/kafka/server.properties
Restart=on-failure

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable --now kafka.service
`, labKafkaVersion, id, voters, host, ioThreads, operatorExporter, clusterID)
	if out, err := exec.Command("docker", "exec", host, "sh", "-c", script).CombinedOutput(); err != nil {
		t.Fatalf("installing the operator's Kafka on %s: %v\n%s", host, err, out)
	}
}

// takeoverNode is the part of a node that TestAgentVMTakeover checks.
type takeoverNode struct {
	Name         string   `json:"name"`
	Role         string   `json:"role"`
	KafkaNodeID  *int32   `json:"kafkaNodeId"`
	Connected    bool     `json:"connected"`
	Capabilities []string `json:"capabilities"`
	Status       struct {
		Adopted bool `json:"adopted"`
	} `json:"status"`
}

// waitTakeoverNodes waits until every node of cluster id meets cond and returns them by name.
func waitTakeoverNodes(t *testing.T, c *client, id, what string, cond func(takeoverNode) bool) map[string]takeoverNode {
	t.Helper()
	byName := map[string]takeoverNode{}
	waitFor(t, 3*time.Minute, what, func() bool {
		var res struct {
			Nodes []takeoverNode `json:"nodes"`
		}
		c.must(http.StatusOK, "GET", "/api/v1/nodes?clusterId="+id, nil, &res)
		met := 0
		for _, n := range res.Nodes {
			byName[n.Name] = n
			if cond(n) {
				met++
			}
		}
		return met == len(takeoverHosts) && len(res.Nodes) == len(takeoverHosts)
	})
	return byName
}

// unitState is what systemctl says about a unit of a lab host.
func unitState(host, verb, unit string) string {
	out, _ := exec.Command("docker", "exec", host, "systemctl", verb, unit).Output()
	return strings.TrimSpace(string(out))
}

// TestAgentVMTakeover takes over a cluster that its operator installed by hand on systemd hosts
// (Brokerium Enterprise, feature node-takeover): three combined nodes with a static quorum under
// kafka.service, adopted by brokerium-agent with the takeover unit. takeover-nodes imports their
// configuration with a value of their own and a secret, maps the JMX exporter of the operator and
// switches them one at a time to brokerium-kafka.service with the release in the directory of the
// agent; the cluster keeps its data, and the nodes are managed like nodes Brokerium created.
// Prepare the lab with an Enterprise server that trusts the test signing key:
//
//	BROKERIUM_VM_EDITION=enterprise deploy/lab/vm/vm.sh up vm-takeover-1 vm-takeover-2 vm-takeover-3
//	BROKERIUM_E2E_VM=1 BROKERIUM_E2E_URL=http://localhost:18080 go test -tags e2e,enterprise -run TestAgentVMTakeover ./test/e2e
func TestAgentVMTakeover(t *testing.T) {
	if os.Getenv("BROKERIUM_E2E_VM") != "1" {
		t.Skip("set BROKERIUM_E2E_VM=1 after deploy/lab/vm/vm.sh up with the takeover hosts")
	}
	for _, h := range takeoverHosts {
		if err := exec.Command("docker", "inspect", h).Run(); err != nil {
			t.Skipf("lab host %s does not run: BROKERIUM_VM_EDITION=enterprise deploy/lab/vm/vm.sh up %s", h, strings.Join(takeoverHosts, " "))
		}
	}
	c := newClient(t)
	const name = "vm-takeover"
	var list struct {
		Clusters []summary `json:"clusters"`
	}
	c.must(http.StatusOK, "GET", "/api/v1/clusters", nil, &list)
	for _, s := range list.Clusters {
		if s.Cluster.Name == name {
			c.must(http.StatusNoContent, "DELETE", "/api/v1/clusters/"+s.Cluster.ID, nil, nil)
		}
	}

	release := download(t, fmt.Sprintf("https://archive.apache.org/dist/kafka/%[1]s/kafka_2.13-%[1]s.tgz", labKafkaVersion),
		"kafka_2.13-"+labKafkaVersion+".tgz")
	exporter := download(t, fmt.Sprintf("https://github.com/prometheus/jmx_exporter/releases/download/%[1]s/jmx_prometheus_javaagent-%[1]s.jar",
		operatorExporter), "jmx_prometheus_javaagent-"+operatorExporter+".jar")
	kafkaClusterID := "TakeoverE2eClusterId0w"
	for i, h := range takeoverHosts {
		operatorKafka(t, h, i+1, kafkaClusterID, release, exporter)
	}
	var created struct {
		Cluster struct {
			ID string `json:"id"`
		} `json:"cluster"`
	}
	bootstrap := []string{"vm-takeover-1:9092", "vm-takeover-2:9092", "vm-takeover-3:9092"}
	waitFor(t, 3*time.Minute, "the operator's cluster to answer", func() bool {
		return c.do("POST", "/api/v1/clusters", map[string]any{"name": name, "provider": "agent", "bootstrapServers": bootstrap},
			&created) == http.StatusCreated
	})
	id := created.Cluster.ID
	t.Cleanup(func() {
		if os.Getenv("BROKERIUM_E2E_KEEP") != "1" {
			c.do("DELETE", "/api/v1/clusters/"+id, nil, nil)
		}
	})
	waitView(t, c, id, 3*time.Minute, "the operator's cluster with three brokers", func(v view) bool {
		return len(v.Snapshot.Brokers) == 3 && healthy(v)
	})
	produce(t, c, id, "takeover-data", 3, 30)

	// brokerium-agent adopts the nodes with the takeover unit of the install script.
	command := fmt.Sprintf("curl -fsSL http://%s:8080/api/v1/agent/install.sh | %%s BROKERIUM_AGENT_KAFKA_CONFIG=/etc/kafka/server.properties "+
		"BROKERIUM_AGENT_PREINSTALLED=/opt/kafka BROKERIUM_AGENT_TAKEOVER_UNIT=kafka.service BROKERIUM_AGENT_URL=file:///opt/brokerium-agent sh", vmServer)
	for _, h := range takeoverHosts {
		installAgent(t, c, map[string]any{"clusterId": id}, h, command)
		if rule := hostOutput(t, h, "cat", "/etc/sudoers.d/brokerium-agent"); !strings.Contains(rule, "stop kafka.service, ") ||
			!strings.Contains(rule, "disable kafka.service, ") || !strings.HasSuffix(rule, "enable kafka.service") {
			t.Errorf("the sudo rule of %s: %s", h, rule)
		}
	}
	adopted := waitTakeoverNodes(t, c, id, "the adopted nodes", func(n takeoverNode) bool {
		return n.Connected && n.Role == "combined" && n.KafkaNodeID != nil && n.Status.Adopted && slices.Contains(n.Capabilities, "takeover")
	})

	// Without the license the operation is refused; with it the plan shows every node.
	if status, raw := c.send("POST", "/api/v1/clusters/"+id+"/operations", map[string]any{"type": "takeover-nodes", "params": map[string]any{}}); status != http.StatusForbidden {
		t.Errorf("takeover-nodes without a license: %d %s", status, raw)
	}
	if status, raw := c.send("PUT", "/api/v1/license", map[string]string{"key": signLicense(t, testSigningKey(t), edition.NodeTakeover)}); status != http.StatusOK {
		t.Fatalf("adding a key of the test key: %d %s; does the lab run BROKERIUM_VM_EDITION=enterprise?", status, raw)
	}
	t.Cleanup(func() { c.do("DELETE", "/api/v1/license", nil, nil) })
	var planned struct {
		ID   string `json:"id"`
		Plan struct {
			Irreversible bool     `json:"irreversible"`
			Warnings     []string `json:"warnings"`
			Details      struct {
				Nodes []struct {
					Name       string `json:"name"`
					Properties []struct {
						Key, From, To, Change string
						Secret                bool
					} `json:"properties"`
				} `json:"nodes"`
			} `json:"details"`
		} `json:"plan"`
	}
	c.must(http.StatusCreated, "POST", "/api/v1/clusters/"+id+"/operations", map[string]any{"type": "takeover-nodes", "params": map[string]any{}}, &planned)
	if !planned.Plan.Irreversible || len(planned.Plan.Details.Nodes) != 3 {
		t.Fatalf("plan %+v", planned.Plan)
	}
	for _, n := range planned.Plan.Details.Nodes {
		for _, r := range n.Properties {
			if r.Key == "password.encoder.secret" && (!r.Secret || r.From != "(secret)" || r.Change != "kept") {
				t.Errorf("%s shows the secret: %+v", n.Name, r)
			}
			if r.Key == "num.io.threads" && r.Change != "kept" {
				t.Errorf("%s changes num.io.threads: %+v", n.Name, r)
			}
		}
	}
	if status, _ := c.send("POST", "/api/v1/operations/"+planned.ID+"/confirm", map[string]string{"confirmName": "other"}); status != http.StatusBadRequest {
		t.Errorf("confirming with another name: %d", status)
	}
	c.must(http.StatusOK, "POST", "/api/v1/operations/"+planned.ID+"/confirm", map[string]string{"confirmName": name}, nil)
	op := c.wait(planned.ID, 40*time.Minute)
	t.Logf("takeover-nodes: %s", op.Summary)

	// Each node runs on brokerium-kafka.service with its own configuration, the release of the
	// agent and the JMX exporter of Brokerium on the port of the operator's.
	for i, h := range takeoverHosts {
		// Kafka ends with status 143 on SIGTERM, which the operator's unit does not count as success.
		if a, e := unitState(h, "is-active", "kafka.service"), unitState(h, "is-enabled", "kafka.service"); (a != "inactive" && a != "failed") || e != "disabled" {
			t.Errorf("kafka.service of %s is %s and %s, want stopped and disabled", h, a, e)
		}
		waitKafkaUnit(t, h, "active", "enabled")
		props := hostOutput(t, h, "cat", "/var/lib/brokerium-agent/server.properties")
		threads := "6"
		if i == 1 {
			threads = "7"
		}
		for _, want := range []string{"num.io.threads=" + threads, "password.encoder.secret=e2e-takeover-secret", "log.dirs=/var/lib/kafka-data",
			"controller.quorum.voters=1@vm-takeover-1:9093,2@vm-takeover-2:9093,3@vm-takeover-3:9093"} {
			if !strings.Contains(props, want+"\n") {
				t.Errorf("server.properties of %s lacks %s:\n%s", h, want, props)
			}
		}
		if mode := hostOutput(t, h, "stat", "-c", "%a", "/var/lib/brokerium-agent/server.properties"); mode != "640" {
			t.Errorf("server.properties of %s with a secret has mode %s", h, mode)
		}
		cmdline := hostOutput(t, h, "sh", "-c", "tr '\\0' ' ' < /proc/$(systemctl show -p MainPID --value brokerium-kafka.service)/cmdline")
		if !strings.Contains(cmdline, "/opt/brokerium/kafka/current/bin/../libs/kafka-clients-"+labKafkaVersion+".jar") ||
			!strings.Contains(cmdline, "-javaagent:/opt/brokerium/artifacts/jmx-exporter/") || strings.Contains(cmdline, "/opt/kafka/libs") {
			t.Errorf("Kafka of %s runs %s", h, cmdline)
		}
		if target := hostOutput(t, h, "readlink", "/opt/brokerium/kafka/current"); target != "/opt/brokerium/kafka/"+labKafkaVersion {
			t.Errorf("Kafka of %s runs the release in %s", h, target)
		}
		if metrics := hostOutput(t, h, "curl", "-fsS", "http://localhost:7071/metrics"); !strings.Contains(metrics, "kafka_server") {
			t.Errorf("the JMX exporter of %s on port 7071 serves no Kafka metrics", h)
		}
	}
	after := waitTakeoverNodes(t, c, id, "nodes that are no longer adopted", func(n takeoverNode) bool { return n.Connected && !n.Status.Adopted })
	v := waitView(t, c, id, 3*time.Minute, "a healthy cluster after the takeover", healthy)
	for _, tp := range v.Snapshot.Topics {
		if tp.Name == "takeover-data" && len(tp.Partitions) != 3 {
			t.Errorf("topic takeover-data has %d partitions after the takeover", len(tp.Partitions))
		}
	}
	for _, n := range after {
		if before := adopted[n.Name]; before.KafkaNodeID == nil || n.KafkaNodeID == nil || *n.KafkaNodeID != *before.KafkaNodeID || n.Role != before.Role {
			t.Errorf("%s runs %v as %q after the takeover, %v as %q before", n.Name, n.KafkaNodeID, n.Role, before.KafkaNodeID, before.Role)
		}
	}

	// The nodes are managed like nodes Brokerium created: a rolling restart writes their files.
	op = c.run(id, name, "rolling-restart", map[string]any{}, 20*time.Minute)
	t.Logf("rolling restart after the takeover: %s", op.Summary)
	for _, h := range takeoverHosts {
		if a := unitState(h, "is-active", "kafka.service"); a != "inactive" && a != "failed" {
			t.Errorf("kafka.service of %s is %s after the rolling restart", h, a)
		}
	}
	waitView(t, c, id, 3*time.Minute, "a healthy cluster after the rolling restart", healthy)
}
