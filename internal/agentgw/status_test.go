// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agentgw

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

func TestStatusJSON(t *testing.T) {
	t.Parallel()
	decode := func(raw json.RawMessage) map[string]any {
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	st := decode(StatusJSON(&agentv1.NodeStatus{Running: true, Pid: 4242, KafkaDataDir: "/data/kafka",
		KafkaProcess: &agentv1.KafkaProcess{Pid: 4242, StartTimeMs: 1763625650000, Version: "4.4.0", User: "kafka"},
		ForeignKafka: []*agentv1.KafkaProcess{{Pid: 77, Version: "4.3.1", MixedVersions: true, User: "root"}}}))
	if st["kafkaDataDir"] != "/data/kafka" || st["pid"] != 4242.0 {
		t.Errorf("status %v", st)
	}
	wantProcess := map[string]any{"pid": 4242.0, "startTimeMs": 1763625650000.0, "version": "4.4.0", "mixedVersions": false, "user": "kafka"}
	if !reflect.DeepEqual(st["kafkaProcess"], wantProcess) {
		t.Errorf("kafkaProcess %v, want %v", st["kafkaProcess"], wantProcess)
	}
	wantForeign := []any{map[string]any{"pid": 77.0, "startTimeMs": 0.0, "version": "4.3.1", "mixedVersions": true, "user": "root"}}
	if !reflect.DeepEqual(st["foreignKafka"], wantForeign) {
		t.Errorf("foreignKafka %v, want %v", st["foreignKafka"], wantForeign)
	}

	old := decode(StatusJSON(&agentv1.NodeStatus{Running: true, Pid: 17}))
	if _, ok := old["kafkaProcess"]; ok {
		t.Errorf("an agent before 0.3.2 reports no Kafka process, got %v", old)
	}
	if _, ok := old["foreignKafka"]; ok {
		t.Errorf("an agent before 0.3.2 reports no foreign processes, got %v", old)
	}
	for _, key := range []string{"paths", "directories", "artifacts", "logging"} {
		if _, ok := old[key]; ok {
			t.Errorf("an agent before 0.5.0 reports no %s, got %v", key, old)
		}
	}

	current := decode(StatusJSON(&agentv1.NodeStatus{KafkaDataDir: "/data/1",
		Paths: &agentv1.NodePaths{DataDirs: []string{"/data/1", "/data/2"}, MetadataDir: "/meta", LogDir: "/var/log/kafka",
			KafkaDir: "/opt/brokerium/kafka", ManagedDir: "/var/lib/brokerium-agent/kafka", ArtifactsDir: "/opt/brokerium/artifacts"},
		Directories: []*agentv1.DirectoryUsage{{Path: "/data/1", UsedBytes: 10, FreeBytes: 20, TotalBytes: 40}},
		Artifacts:   []*agentv1.InstalledArtifact{{Kind: "jmx-exporter", Version: "1.7.0", Path: "/opt/x.jar", Sha256: "ab"}},
		Logging:     &agentv1.KafkaLogging{MaxAgeDays: 7, MaxFiles: 100},
		HostFacts:   &agentv1.HostFacts{Os: "Debian"}}))
	want := map[string]any{
		"paths": map[string]any{"dataDirs": []any{"/data/1", "/data/2"}, "metadataDir": "/meta", "logDir": "/var/log/kafka",
			"kafkaDir": "/opt/brokerium/kafka", "managedDir": "/var/lib/brokerium-agent/kafka", "artifactsDir": "/opt/brokerium/artifacts"},
		"directories": []any{map[string]any{"path": "/data/1", "usedBytes": 10.0, "freeBytes": 20.0, "totalBytes": 40.0}},
		"artifacts":   []any{map[string]any{"kind": "jmx-exporter", "version": "1.7.0", "path": "/opt/x.jar", "sha256": "ab"}},
		"logging":     map[string]any{"maxAgeDays": 7.0, "maxFiles": 100.0},
	}
	for key, w := range want {
		if !reflect.DeepEqual(current[key], w) {
			t.Errorf("%s = %v, want %v", key, current[key], w)
		}
	}
	if _, ok := current["hostFacts"]; ok {
		t.Error("the status keeps the host facts, which the node stores apart")
	}
}

func TestHostFactsJSON(t *testing.T) {
	t.Parallel()
	if HostFactsJSON(nil) != nil {
		t.Error("a status without facts has facts")
	}
	var f map[string]any
	if err := json.Unmarshal(HostFactsJSON(&agentv1.HostFacts{CollectedMs: 1797589100295, Os: "Debian GNU/Linux 13 (trixie)",
		MemoryBytes: 16 << 30, VmSwappiness: -1, KafkaUnitEnabled: "enabled", Addresses: []string{"10.0.0.7"}}), &f); err != nil {
		t.Fatal(err)
	}
	if f["collectedMs"] != 1797589100295.0 || f["os"] != "Debian GNU/Linux 13 (trixie)" || f["memoryBytes"] != float64(16<<30) ||
		f["vmSwappiness"] != -1.0 || f["kafkaUnitEnabled"] != "enabled" || !reflect.DeepEqual(f["kafkaJars"], []any{}) ||
		!reflect.DeepEqual(f["addresses"], []any{"10.0.0.7"}) {
		t.Errorf("facts %v", f)
	}
}

func TestHelloRecord(t *testing.T) {
	t.Parallel()
	key := make([]byte, 32)
	key[0] = 7
	tests := []struct {
		name    string
		hello   *agentv1.Hello
		caps    []string
		withKey bool
	}{
		// An agent before 0.5.0 sends only its version and status.
		{"an agent before 0.5.0", &agentv1.Hello{AgentVersion: "0.3.2"}, []string{}, false},
		{"an agent from 0.5.0", &agentv1.Hello{AgentVersion: "0.5.0", Capabilities: []string{"sealed-files", "paths"}, SealPublicKey: key},
			[]string{"sealed-files", "paths"}, true},
		// A later agent may announce capabilities this server does not know yet.
		{"a short key and unknown capabilities", &agentv1.Hello{AgentVersion: "0.9.0",
			Capabilities: []string{"paths", "paths", "", "tls-everywhere", strings.Repeat("x", 65)}, SealPublicKey: key[:16]},
			[]string{"paths"}, false},
	}
	for _, tt := range tests {
		version, caps, got := HelloRecord(tt.hello)
		if version != tt.hello.GetAgentVersion() || !reflect.DeepEqual(caps, tt.caps) || (got != nil) != tt.withKey {
			t.Errorf("%s: %q %q %x", tt.name, version, caps, got)
		}
	}
}
