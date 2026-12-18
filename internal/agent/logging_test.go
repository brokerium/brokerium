// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agent

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

var bounded = &agentv1.KafkaLogging{MaxAgeDays: 7, MaxFiles: 100}

func TestBoundedLogsUnderTheUnitOfTheInstaller(t *testing.T) {
	t.Parallel()
	k, cmds := newUnitKafka(t, false)
	cmds.reply = autostart(true)
	k.state.Installed["3.9.2"] = filepath.Join(k.cfg.KafkaDir, "3.9.2")
	if err := k.WriteConfig(&agentv1.WriteConfig{Properties: map[string]string{"node.id": "1"}, HeapOpts: "-Xmx1g -Xms1g",
		Logging: bounded, LogDir: k.logDir()}, nil); err != nil {
		t.Fatal(err)
	}
	if st := k.Status(); st.GetLogging().GetMaxAgeDays() != 7 || st.GetLogging().GetMaxFiles() != 100 {
		t.Errorf("status reports the limits %v", st.GetLogging())
	}
	tests := []struct {
		version, file, option string
		marker                string
	}{
		{"4.3.1", "log4j2.yaml", "-Dlog4j2.configurationFile=", "IfAccumulatedFileCount"},
		{"3.9.2", "log4j.properties", "-Dlog4j.configuration=file:", "DailyRollingFileAppender"},
		{"4.4.0", "log4j2.yaml", "-Dlog4j2.configurationFile=", "IfAccumulatedFileCount"},
	}
	for _, tt := range tests {
		if err := k.Start(tt.version); err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(k.managedDir(), tt.file)
		env, err := os.ReadFile(k.kafkaEnvPath())
		want := "# Managed by brokerium-agent; changes are overwritten.\nKAFKA_HEAP_OPTS=-Xmx1g -Xms1g\nKAFKA_LOG4J_OPTS=" + tt.option + path +
			"\nLOG_DIR=" + k.logDir() + "\nBROKERIUM_KAFKA_CONFIG=" + k.configPath() + "\n"
		if err != nil || string(env) != want {
			t.Errorf("Kafka %s: kafka.env\n%s\nwant\n%s", tt.version, env, want)
		}
		content, err := os.ReadFile(path)
		if err != nil || !strings.Contains(string(content), tt.marker) {
			t.Errorf("Kafka %s: %s does not hold the configuration of its line (%v)", tt.version, tt.file, err)
		}
		if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o640 {
			t.Errorf("Kafka %s: %s has mode %v (%v)", tt.version, tt.file, info.Mode().Perm(), err)
		}
	}

	// Without limits Kafka goes back to the configuration of its release.
	if err := k.WriteConfig(&agentv1.WriteConfig{Properties: map[string]string{"node.id": "1"}}, nil); err != nil {
		t.Fatal(err)
	}
	if err := k.Start(""); err != nil {
		t.Fatal(err)
	}
	if env, _ := os.ReadFile(k.kafkaEnvPath()); strings.Contains(string(env), "KAFKA_LOG4J_OPTS") {
		t.Errorf("kafka.env keeps the logging configuration without limits:\n%s", env)
	}
}

func TestWriteConfigChecksLoggingAndLogDir(t *testing.T) {
	t.Parallel()
	k := newArtifactKafka(t)
	tests := []struct {
		name string
		c    *agentv1.WriteConfig
		want string
	}{
		{"no files kept", &agentv1.WriteConfig{Logging: &agentv1.KafkaLogging{MaxAgeDays: 7}}, "rolled files"},
		{"no age", &agentv1.WriteConfig{Logging: &agentv1.KafkaLogging{MaxFiles: 10}}, "1 to 3650 days"},
		{"another log directory", &agentv1.WriteConfig{LogDir: "/var/log/kafka"}, "BROKERIUM_AGENT_KAFKA_LOG_DIR=/var/log/kafka"},
	}
	for _, tt := range tests {
		if err := k.WriteConfig(tt.c, nil); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: %v, want %q", tt.name, err, tt.want)
		}
	}
	if _, err := os.Stat(k.configPath()); !os.IsNotExist(err) {
		t.Errorf("a refused configuration was written: %v", err)
	}
}

// TestChildProcessEnvironment starts a release whose start script records its environment, as
// lab nodes run Kafka as a child of the agent.
func TestChildProcessEnvironment(t *testing.T) {
	t.Parallel()
	k := newArtifactKafka(t)
	home := filepath.Join(k.cfg.KafkaDir, "4.4.0")
	record := filepath.Join(t.TempDir(), "env")
	script := "#!/bin/sh\nenv > " + record + ".tmp && mv " + record + ".tmp " + record + "\n"
	if err := os.MkdirAll(filepath.Join(home, "bin"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home, "bin", "kafka-server-start.sh"), []byte(script), 0o755); err != nil { //nolint:gosec // the test release must run
		t.Fatal(err)
	}
	k.state.Installed["4.4.0"], k.state.ActiveVersion = home, "4.4.0"
	if err := k.WriteConfig(&agentv1.WriteConfig{Properties: map[string]string{"node.id": "1"}, HeapOpts: "-Xmx1g", Logging: bounded}, nil); err != nil {
		t.Fatal(err)
	}
	if err := k.Start(""); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k.Stop(time.Second) })
	var env string
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if raw, err := os.ReadFile(record); err == nil {
			env = string(raw)
			break
		}
	}
	for _, want := range []string{"KAFKA_HEAP_OPTS=-Xmx1g", "LOG_DIR=" + k.logDir(),
		"KAFKA_LOG4J_OPTS=-Dlog4j2.configurationFile=" + filepath.Join(k.managedDir(), "log4j2.yaml")} {
		if !strings.Contains(env, "\n"+want+"\n") && !strings.HasPrefix(env, want+"\n") {
			t.Errorf("the start script did not get %s:\n%s", want, env)
		}
	}
}

func TestPruneLogsOfKafka3(t *testing.T) {
	t.Parallel()
	k := newArtifactKafka(t)
	if err := os.MkdirAll(k.logDir(), 0o755); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	files := map[string]time.Duration{"server.log": 0, "server.log.2026-12-01-10": 10 * 24 * time.Hour, "server.log.2026-12-18-10": time.Hour}
	for name, age := range files {
		path := filepath.Join(k.logDir(), name)
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, now.Add(-age), now.Add(-age)); err != nil {
			t.Fatal(err)
		}
	}
	k.state.Logging = &logLimits{MaxAgeDays: 7, MaxFiles: 100}
	k.state.ActiveVersion = "4.4.0"
	k.pruneLogs(now)
	if entries, _ := os.ReadDir(k.logDir()); len(entries) != 3 {
		t.Errorf("log4j2 of Kafka 4 deletes rolled files itself, but the agent left %d of 3", len(entries))
	}
	k.state.ActiveVersion = "3.9.2"
	k.pruneLogs(now)
	if _, err := os.Stat(filepath.Join(k.logDir(), "server.log.2026-12-01-10")); !os.IsNotExist(err) {
		t.Errorf("the rolled file of Kafka 3 older than 7 days stayed: %v", err)
	}
	if entries, _ := os.ReadDir(k.logDir()); len(entries) != 2 {
		t.Errorf("%d files left, want server.log and the recent rolled file", len(entries))
	}
}
