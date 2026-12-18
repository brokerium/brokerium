// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/agentcaps"
	"github.com/brokerium/brokerium/internal/agentseal"
	"github.com/brokerium/brokerium/internal/store"
)

// agentNode is node n1 with an agent from 0.5.0 and its seal key.
func agentNode(t *testing.T) (*store.Node, *agentseal.Key) {
	t.Helper()
	key, err := agentseal.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	return &store.Node{ID: "n1", Name: "kafka-1", AgentVersion: "0.5.0", Capabilities: agentcaps.All(), SealPublicKey: key.PublicKey()}, key
}

func TestRequireCapabilityNamesTheAgentVersion(t *testing.T) {
	t.Parallel()
	old := &store.Node{ID: "n2", Name: "kafka-2", AgentVersion: "0.3.2", Capabilities: []string{}}
	err := RequireCapability(old, agentcaps.SealedFiles)
	var missing *agentcaps.Missing
	if !errors.As(err, &missing) || !strings.Contains(err.Error(), "kafka-2 runs brokerium-agent 0.3.2") ||
		!strings.Contains(err.Error(), "needs brokerium-agent 0.5.0 or later") {
		t.Fatalf("RequireCapability = %v", err)
	}
	n, _ := agentNode(t)
	if err := RequireCapability(n, agentcaps.SealedFiles); err != nil {
		t.Errorf("an agent from 0.5.0: %v", err)
	}
	if _, err := WriteFilesCommand(old, []File{{Name: "a.conf"}}, nil); !errors.As(err, &missing) {
		t.Errorf("WriteFiles for an agent before 0.5.0: %v", err)
	}
	if _, err := InstallArtifactCommand(old, JMXExporter, ""); !errors.As(err, &missing) || missing.Capability != agentcaps.Artifacts {
		t.Errorf("InstallArtifact for an agent before 0.5.0: %v", err)
	}
}

func TestWriteFilesCommandSealsSecrets(t *testing.T) {
	t.Parallel()
	n, key := agentNode(t)
	cmd, err := WriteFilesCommand(n, []File{{Name: "tls/ca.pem", Content: []byte("CA")}, {Name: "tls/node.pem", Content: []byte("KEY"), Secret: true}},
		[]string{"old.pem"})
	if err != nil {
		t.Fatal(err)
	}
	w := cmd.GetWriteFiles()
	if len(w.GetFiles()) != 2 || !slices.Equal(w.GetRemove(), []string{"old.pem"}) || string(w.GetFiles()[0].GetPlain()) != "CA" {
		t.Fatalf("command %v", w)
	}
	secret := w.GetFiles()[1]
	if secret.GetPlain() != nil || len(secret.GetSealed()) == 0 {
		t.Fatalf("the secret file is not sealed: %v", secret)
	}
	if plain, err := key.Open("n1", secret.GetSealed()); err != nil || string(plain) != "KEY" {
		t.Errorf("the agent opens %q, %v", plain, err)
	}
	if _, err := key.Open("n2", secret.GetSealed()); err == nil {
		t.Error("the secret of n1 opens for node n2")
	}

	for name, files := range map[string][]File{"a path out of the directory": {{Name: "../node.json"}}, "a hidden file": {{Name: ".x"}}} {
		if _, err := WriteFilesCommand(n, files, nil); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	if _, err := WriteFilesCommand(n, nil, []string{"/etc/passwd"}); err == nil {
		t.Error("removing a file out of the directory was accepted")
	}
	n.SealPublicKey = nil
	if _, err := WriteFilesCommand(n, []File{{Name: "x.pem", Secret: true}}, nil); err == nil || !strings.Contains(err.Error(), "seal key") {
		t.Errorf("a secret for an agent without a key: %v", err)
	}
}

func TestInstallArtifactCommand(t *testing.T) {
	t.Parallel()
	n, _ := agentNode(t)
	official := "https://github.com/prometheus/jmx_exporter/releases/download/1.7.0/jmx_prometheus_javaagent-1.7.0.jar"
	tests := []struct {
		mirror string
		urls   []string
	}{
		{"", []string{official}},
		{"https://artifacts.example.com/kafka/", []string{"https://artifacts.example.com/kafka/jmx-exporter/1.7.0/jmx_prometheus_javaagent-1.7.0.jar", official}},
	}
	for _, tt := range tests {
		cmd, err := InstallArtifactCommand(n, JMXExporter, tt.mirror)
		if err != nil {
			t.Fatal(err)
		}
		a := cmd.GetInstallArtifact()
		if a.GetKind() != "jmx-exporter" || a.GetVersion() != "1.7.0" || len(a.GetSha256()) != 64 || !slices.Equal(a.GetUrls(), tt.urls) {
			t.Errorf("mirror %q: %v", tt.mirror, a)
		}
	}
	if _, err := InstallArtifactCommand(n, Artifact{Kind: "x"}, ""); err == nil {
		t.Error("an unknown artifact was accepted")
	}
}

func TestLogLimits(t *testing.T) {
	t.Parallel()
	defaults := store.LogLimits{MaxAgeDays: 7, MaxFiles: 100}
	tests := []struct {
		name string
		cfg  *store.KafkaConfiguration
		want store.LogLimits
	}{
		{"no configuration", nil, defaults},
		{"a configuration without limits", &store.KafkaConfiguration{}, defaults},
		{"limits of the configuration", &store.KafkaConfiguration{Logging: &store.LogLimits{MaxAgeDays: 2, MaxFiles: 48}},
			store.LogLimits{MaxAgeDays: 2, MaxFiles: 48}},
	}
	for _, tt := range tests {
		if got := LogLimits(tt.cfg); got != tt.want {
			t.Errorf("%s: %+v, want %+v", tt.name, got, tt.want)
		}
	}
}

func TestLogLimitsNeedRestart(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, settings, status string
		want                   bool
	}{
		{"Kafka 4 runs", "4.3.1", `{"activeVersion":"4.3.1","kafkaProcess":{"version":"4.3.1"}}`, true},
		{"Kafka 3 runs", "3.9.1", `{"activeVersion":"3.9.1","kafkaProcess":{"version":"3.9.1"}}`, false},
		{"the process before the active release", "4.0.0", `{"activeVersion":"4.0.0","kafkaProcess":{"version":"3.9.1"}}`, false},
		{"the active release while Kafka is stopped", "4.0.0", `{"activeVersion":"3.9.2"}`, false},
		{"the settings without a status", "3.9.1", ``, false},
		{"an unknown version", "", `{"activeVersion":"x"}`, true},
	}
	for _, tt := range tests {
		c := &store.Cluster{Provider: store.ProviderAgent, Settings: map[string]any{}}
		if tt.settings != "" {
			c.Settings["kafkaVersion"] = tt.settings
		}
		n := &store.Node{Status: []byte(tt.status)}
		if got := LogLimitsNeedRestart(c, n); got != tt.want {
			t.Errorf("%s: %v, want %v", tt.name, got, tt.want)
		}
	}
}
