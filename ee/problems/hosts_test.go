// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package problems

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/store"
)

// healthyFacts are the host facts of a host that every host rule passes.
func healthyFacts() map[string]any {
	return map[string]any{"collectedMs": testNow.Add(-time.Minute).UnixMilli(), "os": "Debian GNU/Linux 13 (trixie)",
		"kernel": "6.12.48+deb13-amd64", "memoryBytes": int64(16) << 30, "swapBytes": 0, "transparentHugepages": "madvise",
		"netCoreRmemMax": 212992, "netCoreWmemMax": 212992, "vmMaxMapCount": 262144, "vmSwappiness": 60,
		"kafkaOpenFilesLimit": 1048576, "kafkaProcessesLimit": 4096, "kafkaUnitEnabled": "enabled",
		"kafkaJars":   []string{"kafka-clients-4.3.1.jar", "kafka-server-common-4.3.1.jar", "kafka_2.13-4.3.1.jar"},
		"logDirBytes": 50 << 20, "logDirFiles": 20}
}

func healthyStatus() map[string]any {
	return map[string]any{"running": true, "activeVersion": "4.3.1", "javaVersion": "21.0.8", "adopted": false,
		"kafkaProcess": map[string]any{"pid": 42, "version": "4.3.1", "mixedVersions": false},
		"paths":        map[string]any{"logDir": "/var/log/kafka"}}
}

// hostNode is broker 101 on node n1 of cluster c1 with the facts and status after the changes.
func hostNode(facts, status map[string]any) *store.Node {
	f, _ := json.Marshal(facts)
	st, _ := json.Marshal(status)
	id := int32(101)
	return &store.Node{ID: "n1", Name: "kafka-1", ClusterID: ptr("c1"), Role: "broker", KafkaNodeID: &id, HostFacts: f, Status: st}
}

func with(m map[string]any, changes map[string]any) map[string]any {
	out := maps.Clone(m)
	maps.Copy(out, changes)
	return out
}

// hostFindings are the findings of the host rules for one node.
func hostFindings(in *Input) []Finding {
	var out []Finding
	for _, f := range Evaluate(in) {
		if strings.HasPrefix(f.Code, "host-") {
			out = append(out, f)
		}
	}
	return out
}

func TestHostRules(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name           string
		facts, status  map[string]any
		code, severity string
		explains       string
	}{
		{"healthy", nil, nil, "", "", ""},
		{"jars of two releases", map[string]any{"kafkaJars": []string{"kafka-clients-3.9.0.jar", "kafka-clients-3.9.1.jar",
			"kafka_2.13-3.9.1.jar", "kafka-tools-3.9.1.jar"}}, nil, "host-kafka-jars-mixed", SeverityWarning,
			"jars of Kafka 3.9.0 and 3.9.1. kafka-clients is there in more than one release"},
		{"jars that name no release", map[string]any{"kafkaJars": []string{"kafka-clients-4.3.1.jar", "kafka-x.jar", "zstd-jni-1.5.7-6.jar"}},
			nil, "", "", ""},
		{"Java 8 under Kafka 3.9", nil, map[string]any{"javaVersion": "1.8.0_402", "activeVersion": "3.9.1",
			"kafkaProcess": map[string]any{"version": "3.9.1"}}, "host-java-old", SeverityWarning, "need Java 11 or later"},
		{"Java 17 under Kafka 4.3", nil, map[string]any{"javaVersion": "17.0.12"}, "", "", ""},
		{"an unknown Java", nil, map[string]any{"javaVersion": ""}, "", "", ""},
		{"kernel 3.10", map[string]any{"kernel": "3.10.0-1160.el7.x86_64", "os": "CentOS Linux 7 (Core)"}, nil,
			"host-kernel-old", SeverityInfo, "Linux 3.10.0-1160.el7.x86_64 (CentOS Linux 7 (Core)), older than 4.18"},
		{"kernel 4.18", map[string]any{"kernel": "4.18.0-553.el8_10.x86_64"}, nil, "", "", ""},
		{"autostart off", map[string]any{"kafkaUnitEnabled": "disabled"}, nil, "host-autostart-off", SeverityWarning,
			"brokerium-kafka.service is disabled"},
		{"autostart off while Kafka is stopped", map[string]any{"kafkaUnitEnabled": "disabled"}, map[string]any{"running": false}, "", "", ""},
		{"Kafka as a child process", map[string]any{"kafkaUnitEnabled": ""}, nil, "", "", ""},
		{"an adopted node", map[string]any{"kafkaUnitEnabled": "disabled"}, map[string]any{"adopted": true}, "", "", ""},
		{"swap with swappiness 60", map[string]any{"swapBytes": int64(4) << 30}, nil, "host-swap", SeverityWarning,
			"4.0 GiB of swap and vm.swappiness 60"},
		{"swap with swappiness 1", map[string]any{"swapBytes": int64(4) << 30, "vmSwappiness": 1}, nil, "", "", ""},
		{"swap with an unknown swappiness", map[string]any{"swapBytes": int64(4) << 30, "vmSwappiness": -1}, nil, "", "", ""},
		{"THP always", map[string]any{"transparentHugepages": "always"}, nil, "host-thp-always", SeverityInfo, "always on"},
		{"facts of two hours ago", map[string]any{"transparentHugepages": "always", "collectedMs": testNow.Add(-2 * time.Hour).UnixMilli()},
			nil, "", "", ""},
	}
	for _, tt := range tests {
		n := hostNode(with(healthyFacts(), tt.facts), with(healthyStatus(), tt.status))
		fs := hostFindings(&Input{View: view(brokers(3)), Nodes: []*store.Node{n}, Now: testNow})
		if tt.code == "" {
			if len(fs) != 0 {
				t.Errorf("%s: findings %+v, want none", tt.name, fs)
			}
			continue
		}
		if len(fs) != 1 || fs[0].Code != tt.code || fs[0].Severity != tt.severity || fs[0].Object != (Object{Kind: ObjectNode, ID: "n1", Name: "kafka-1"}) {
			t.Errorf("%s: findings %+v, want one %s %s", tt.name, fs, tt.severity, tt.code)
			continue
		}
		if !strings.Contains(fs[0].Explanation, tt.explains) || fs[0].Recommendation == "" || len(fs[0].Fixes) != 0 {
			t.Errorf("%s: %q, want it to contain %q", tt.name, fs[0].Explanation, tt.explains)
		}
	}
}

func TestHostRulesWithoutFacts(t *testing.T) {
	t.Parallel()
	unknown := map[string]any{"collectedMs": testNow.Add(-time.Minute).UnixMilli(), "os": "", "kernel": "", "memoryBytes": 0,
		"swapBytes": 0, "transparentHugepages": "", "netCoreRmemMax": -1, "netCoreWmemMax": -1, "vmMaxMapCount": -1,
		"vmSwappiness": -1, "kafkaOpenFilesLimit": 0, "kafkaProcessesLimit": 0, "kafkaUnitEnabled": "", "kafkaJars": []string{},
		"logDirBytes": 0, "logDirFiles": 0}
	old := hostNode(nil, map[string]any{"running": true, "activeVersion": "3.5.2", "javaVersion": "1.8.0_402"})
	old.HostFacts = nil
	nothing := hostNode(unknown, map[string]any{})
	nothing.ID = "n2"
	other := hostNode(with(healthyFacts(), map[string]any{"transparentHugepages": "always"}), healthyStatus())
	other.ID, other.ClusterID = "n3", ptr("c2")
	v := view(brokers(3), topic("orders", 3, 500, "2"))
	in := &Input{View: v, Nodes: []*store.Node{old, nothing, other}, Now: testNow,
		BrokerConfigs: map[int32][]kafka.ConfigEntry{101: {{Name: "socket.send.buffer.bytes", Value: "10485760"}}},
		HostSamples:   map[string][]HostSample{"n1": growing(13, 500<<20), "n2": growing(13, 500<<20)}}
	if fs := hostFindings(in); len(fs) != 0 {
		t.Errorf("nodes without facts, with unknown facts and of another cluster: %+v", fs)
	}
}

func TestHostSocketBuffers(t *testing.T) {
	t.Parallel()
	n := hostNode(healthyFacts(), healthyStatus())
	tests := []struct {
		name    string
		configs []kafka.ConfigEntry
		want    string
	}{
		{"the defaults", []kafka.ConfigEntry{{Name: "socket.send.buffer.bytes", Value: "102400"},
			{Name: "socket.receive.buffer.bytes", Value: "102400"}, {Name: "replica.socket.receive.buffer.bytes", Value: "65536"}}, ""},
		{"the buffers of the operating system", []kafka.ConfigEntry{{Name: "socket.send.buffer.bytes", Value: "-1"}}, ""},
		{"a large send buffer", []kafka.ConfigEntry{{Name: "socket.send.buffer.bytes", Value: "1048576"}},
			"socket.send.buffer.bytes is 1048576 but net.core.wmem_max is 212992"},
		{"large receive buffers", []kafka.ConfigEntry{{Name: "socket.receive.buffer.bytes", Value: "1048576"},
			{Name: "replica.socket.receive.buffer.bytes", Value: "4194304"}},
			"socket.receive.buffer.bytes is 1048576 but net.core.rmem_max is 212992 and replica.socket.receive.buffer.bytes is 4194304"},
	}
	for _, tt := range tests {
		fs := hostFindings(&Input{View: view(brokers(3)), Nodes: []*store.Node{n}, Now: testNow,
			BrokerConfigs: map[int32][]kafka.ConfigEntry{101: tt.configs}})
		switch {
		case tt.want == "" && len(fs) != 0:
			t.Errorf("%s: %+v, want no finding", tt.name, fs)
		case tt.want != "" && (len(fs) != 1 || fs[0].Code != "host-socket-buffers-capped" || !strings.Contains(fs[0].Explanation, tt.want)):
			t.Errorf("%s: %+v, want host-socket-buffers-capped with %q", tt.name, fs, tt.want)
		}
	}
	controller := hostNode(healthyFacts(), healthyStatus())
	controller.Role = "controller"
	if fs := hostFindings(&Input{View: view(brokers(3)), Nodes: []*store.Node{controller}, Now: testNow,
		BrokerConfigs: map[int32][]kafka.ConfigEntry{101: tests[2].configs}}); len(fs) != 0 {
		t.Errorf("a controller with the id of a broker: %+v", fs)
	}
}

// segmentTopic is a topic with partitions on brokers 101 to 103 whose replicas hold size bytes
// each, in segments of segmentBytes.
func segmentTopic(name string, partitions int, size int64, segmentBytes string) kafka.Topic {
	t := topic(name, 3, partitions, "2")
	if segmentBytes != "" {
		t.Configs["segment.bytes"] = segmentBytes
	}
	for i := range t.Partitions {
		t.Partitions[i].ReplicaBytes = map[int32]int64{101: size, 102: size, 103: size}
	}
	return t
}

func TestHostMaxMapCount(t *testing.T) {
	t.Parallel()
	// 100 partitions of 5 GiB in segments of 1 GiB, 100 single-segment partitions of the default
	// size and 100 empty ones: 700 segments, 1400 maps.
	topics := []kafka.Topic{segmentTopic("big", 100, 5<<30, "1073741824"), segmentTopic("small", 100, 1<<20, ""),
		segmentTopic("empty", 100, 0, "16777216")}
	tests := []struct {
		limit    int64
		severity string
	}{
		{262144, ""},
		{1751, ""},
		{1750, SeverityWarning},
		{1400, SeverityCritical},
		{-1, ""},
	}
	for _, tt := range tests {
		n := hostNode(with(healthyFacts(), map[string]any{"vmMaxMapCount": tt.limit}), healthyStatus())
		fs := hostFindings(&Input{View: view(brokers(3), topics...), Nodes: []*store.Node{n}, Now: testNow})
		if tt.severity == "" {
			if len(fs) != 0 {
				t.Errorf("vm.max_map_count %d: %+v, want no finding", tt.limit, fs)
			}
			continue
		}
		if len(fs) != 1 || fs[0].Code != "host-max-map-count-low" || fs[0].Severity != tt.severity ||
			!strings.Contains(fs[0].Explanation, "300 replicas in about 700 log segments, whose offset and time indexes need about 1400") {
			t.Errorf("vm.max_map_count %d: %+v, want %s host-max-map-count-low", tt.limit, fs, tt.severity)
		}
	}
}

// growing returns n host facts five minutes apart, the last at testNow, whose log directory
// gains step bytes each time and loses most of them at every rollover of the hour.
func growing(n int, step int64) []HostSample {
	out := make([]HostSample, n)
	size := int64(1 << 30)
	for i := range out {
		at := testNow.Add(-time.Duration(n-1-i) * 5 * time.Minute)
		if i > 0 && i%12 == 0 {
			size -= 10 * step
		} else if i > 0 {
			size += step
		}
		out[i] = HostSample{At: at, LogDirBytes: size, LogDirFiles: int64(100 + i)}
	}
	return out
}

func TestHostLogDirGrowing(t *testing.T) {
	t.Parallel()
	n := hostNode(healthyFacts(), healthyStatus())
	tests := []struct {
		name    string
		samples []HostSample
		want    string
	}{
		{"100 MiB every five minutes for an hour", growing(13, 100<<20),
			"The log directory of Kafka /var/log/kafka on node kafka-1 (broker 101) gained 1.1 GiB in 60 minutes, 25.8 GiB a day"},
		{"over two hours with a rollover", growing(25, 100<<20), "gained 1.1 GiB in 60 minutes"},
		{"3 MiB every five minutes", growing(13, 3<<20), ""},
		{"a quarter of an hour", growing(4, 500<<20), ""},
		{"facts with gaps", []HostSample{{At: testNow.Add(-55 * time.Minute)}, {At: testNow.Add(-30 * time.Minute), LogDirBytes: 4 << 30},
			{At: testNow, LogDirBytes: 8 << 30}}, ""},
		{"no facts yet", nil, ""},
	}
	for _, tt := range tests {
		fs := hostFindings(&Input{View: view(brokers(3)), Nodes: []*store.Node{n}, Now: testNow, HostSamples: map[string][]HostSample{"n1": tt.samples}})
		switch {
		case tt.want == "" && len(fs) != 0:
			t.Errorf("%s: %+v, want no finding", tt.name, fs)
		case tt.want != "" && (len(fs) != 1 || fs[0].Code != "host-log-dir-growing" || !strings.Contains(fs[0].Explanation, tt.want)):
			t.Errorf("%s: %+v, want host-log-dir-growing with %q", tt.name, fs, tt.want)
		}
	}
}

func TestSampleHosts(t *testing.T) {
	t.Parallel()
	s := newService(nil, nil, slog.New(slog.DiscardHandler))
	report := func(minutes int, size int64) map[string][]HostSample {
		facts := with(healthyFacts(), map[string]any{"collectedMs": testNow.Add(time.Duration(minutes) * time.Minute).UnixMilli(),
			"logDirBytes": size})
		old := hostNode(nil, healthyStatus())
		old.ID, old.HostFacts = "n2", nil
		return s.sampleHosts([]*store.Node{hostNode(facts, healthyStatus()), old})
	}
	for i := 0; i <= 15; i++ {
		report(i*5, int64(i))
		report(i*5, int64(i))
	}
	got := report(75, 15)["n1"]
	if len(got) != 13 || !got[0].At.Equal(testNow.Add(15*time.Minute)) || got[12].LogDirBytes != 15 {
		t.Errorf("samples %s", fmt.Sprint(got))
	}
	if _, ok := report(75, 15)["n2"]; ok {
		t.Error("a node without facts has samples")
	}
}

func ptr[T any](v T) *T { return &v }
