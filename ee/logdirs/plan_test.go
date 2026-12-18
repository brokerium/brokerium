// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package logdirs

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

func plannerFor(provider, version string, dirs ...kafka.LogDir) *ops.Planner {
	c := &store.Cluster{ID: "c1", Provider: provider}
	snap := &kafka.Snapshot{Mode: kafka.ModeKRaft, Features: []kafka.Feature{{Name: "metadata.version", Finalized: 30}},
		Brokers: []kafka.Broker{{ID: 1, Alive: true, Version: version, LogDirs: dirs}, {ID: 2, Alive: true, Version: version}}}
	return &ops.Planner{Cluster: c, View: &cluster.View{Cluster: c, Snapshot: snap, Capabilities: cluster.Capabilities{RestartNodes: true},
		Health: cluster.Health{QuorumLeader: 1}}}
}

func plan(t *testing.T, s *Service, p *ops.Planner, params string) (*ops.Planned, error) {
	t.Helper()
	return s.planMove(context.Background(), p, json.RawMessage(params))
}

func kinds(steps []ops.StepSpec) []string {
	out := make([]string, 0, len(steps))
	for _, s := range steps {
		out = append(out, s.Kind)
	}
	return out
}

func TestPlanMovePhases(t *testing.T) {
	t.Parallel()
	gib := int64(1 << 30)
	data1 := kafka.LogDir{Path: "/data/1", DataBytes: 2 * gib, UsableBytes: 10 * gib, TotalBytes: 20 * gib}
	s := &Service{Nodes: &fakeNodes{nodes: map[string]*store.Node{"n1": brokerNode("n1", 1, status("/data/1"))}},
		ReinstallCommand: func(p agentcfg.HostPaths) string { return "install " + strings.Join(p.Variables(), " ") }}
	planned, err := plan(t, s, plannerFor(store.ProviderAgent, "4.3.1", data1), `{"brokerId": 1, "addDirs": ["/data/2"], "retireDirs": ["/data/1"]}`)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{ops.KindHealthGate,
		KindWaitAgent, KindSave, nodes.KindConfigure, nodes.KindFormat, nodes.KindRestart, ops.KindHealthGate,
		KindThrottle, KindMove, KindWaitMoves, KindClearThrottle, ops.KindHealthGate,
		KindSave, nodes.KindRestart, ops.KindHealthGate,
		ops.KindElectPreferred}
	if got := kinds(planned.Steps); !slices.Equal(got, want) {
		t.Fatalf("steps %q\nwant %q", got, want)
	}
	wait := planned.Steps[1].Args.(waitAgentArgs)
	if wait.Command != "install BROKERIUM_AGENT_KAFKA_DATA_DIRS=/data/1,/data/2" || !slices.Equal(wait.Dirs, []string{"/data/2"}) {
		t.Errorf("waiting for %+v", wait)
	}
	if add := planned.Steps[2].Args.(saveArgs); !slices.Equal(add.Dirs, []string{"/data/1", "/data/2"}) || len(add.Retired) != 0 {
		t.Errorf("adding saves %+v", add)
	}
	if mv := planned.Steps[8].Args.(moveArgs); !slices.Equal(mv.From, []string{"/data/1"}) || !slices.Equal(mv.To, []string{"/data/2"}) ||
		mv.TimeoutSeconds < 1800 {
		t.Errorf("moves %+v", mv)
	}
	if !planned.Steps[10].AlwaysRun || planned.Steps[10].Args.(throttleArgs).RateBytesPerSec != 0 {
		t.Errorf("the throttle is not always removed: %+v", planned.Steps[10])
	}
	if retire := planned.Steps[12].Args.(saveArgs); !slices.Equal(retire.Dirs, []string{"/data/2"}) || !slices.Equal(retire.Retired, []string{"/data/1"}) {
		t.Errorf("retiring saves %+v", retire)
	}
	doc := planned.Doc
	afterwards, _ := doc.Details["afterwards"].(string)
	if doc.DataToMoveBytes != 2*gib || doc.Details["installCommand"] != wait.Command ||
		!strings.Contains(afterwards, "/data/1 hold no data of Kafka and can be removed from the host of kafka-n1: run install BROKERIUM_AGENT_KAFKA_DATA_DIRS=/data/2 there") {
		t.Errorf("plan %+v", doc)
	}
	if !strings.Contains(doc.Summary, "add /data/2, then move 2.0 GiB of replicas off /data/1, then retire /data/1") ||
		!strings.Contains(doc.Summary, "restarts twice") {
		t.Errorf("summary %q", doc.Summary)
	}
}

func TestPlanMoveBetweenExistingDirectories(t *testing.T) {
	t.Parallel()
	s := &Service{Nodes: &fakeNodes{nodes: map[string]*store.Node{"n1": brokerNode("n1", 1, status("/data/1", "/data/2"))}}}
	p := plannerFor(store.ProviderAgent, "3.9.1", kafka.LogDir{Path: "/data/2", DataBytes: 100, UsableBytes: 1000},
		kafka.LogDir{Path: "/data/1", DataBytes: 300, UsableBytes: 50})
	p.View.Capabilities.RestartNodes = false
	planned, err := plan(t, s, p, `{"brokerId": 1, "emptyDirs": ["/data/1"], "throttleBytesPerSec": 1048576}`)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{ops.KindHealthGate, KindThrottle, KindMove, KindWaitMoves, KindClearThrottle, ops.KindHealthGate}
	if got := kinds(planned.Steps); !slices.Equal(got, want) {
		t.Fatalf("steps %q, want %q", got, want)
	}
	if planned.Steps[1].Args.(throttleArgs).RateBytesPerSec != 1<<20 || !strings.Contains(planned.Doc.Summary, "no restart") {
		t.Errorf("plan %+v", planned)
	}
	if _, err := plan(t, s, p, `{"brokerId": 1, "emptyDirs": ["/data/2"]}`); err == nil || !strings.Contains(err.Error(), "more than the 50 B free") {
		t.Errorf("moving more data than fits: %v", err)
	}
	if _, err := plan(t, s, p, `{"brokerId": 1, "retireDirs": ["/data/1"]}`); err == nil || !strings.Contains(err.Error(), "restarts the broker") {
		t.Errorf("retiring without restarts: %v", err)
	}
}

func TestPlanMoveRefusals(t *testing.T) {
	t.Parallel()
	dir := kafka.LogDir{Path: "/var/lib/kafka/data", DataBytes: 1, UsableBytes: 1 << 30}
	docker := &Service{Nodes: &fakeNodes{nodes: map[string]*store.Node{
		"n1": brokerNode("n1", 1, status("/var/lib/kafka/data", "/var/lib/kafka/data-2"))}}}
	oldAgent := brokerNode("n1", 1, status("/data/1"))
	oldAgent.Capabilities = nil
	tests := []struct {
		name    string
		s       *Service
		p       *ops.Planner
		params  string
		want    string
		wantErr string
	}{
		{"the second volume of a Docker node", docker, plannerFor(store.ProviderDocker, "4.3.1", dir),
			`{"brokerId": 1, "addDirs": ["/var/lib/kafka/data-2"], "retireDirs": ["/var/lib/kafka/data"]}`, KindSave, ""},
		{"Kafka 3.7", docker, plannerFor(store.ProviderDocker, "3.7.2", dir), `{"brokerId": 1, "addDirs": ["/var/lib/kafka/data-2"]}`, "",
			"early access in 3.7"},
		{"an unknown broker", docker, plannerFor(store.ProviderDocker, "4.3.1", dir), `{"brokerId": 7, "emptyDirs": ["/x"]}`, "",
			"broker 7 is not in the cluster"},
		{"an external cluster", docker, plannerFor(store.ProviderExternal, "4.3.1", dir), `{"brokerId": 1, "emptyDirs": ["/var/lib/kafka/data"]}`,
			"", "brokers that Brokerium runs"},
		{"an agent before 0.5.0", &Service{Nodes: &fakeNodes{nodes: map[string]*store.Node{"n1": oldAgent}}},
			plannerFor(store.ProviderAgent, "4.3.1", kafka.LogDir{Path: "/data/1"}), `{"brokerId": 1, "addDirs": ["/data/2"]}`, "", "0.5.0"},
		{"a broker without log directories", docker, plannerFor(store.ProviderDocker, "4.3.1"), `{"brokerId": 1, "addDirs": ["/var/lib/kafka/data-2"]}`,
			"", "does not report its log directories"},
		{"an offline directory", docker, plannerFor(store.ProviderDocker, "4.3.1", kafka.LogDir{Path: "/var/lib/kafka/data", Error: "KAFKA_STORAGE_ERROR"}),
			`{"brokerId": 1, "addDirs": ["/var/lib/kafka/data-2"]}`, "", "is offline"},
		{"unknown parameters", docker, plannerFor(store.ProviderDocker, "4.3.1", dir), `{"brokerId": 1, "dirs": []}`, "", "invalid parameters"},
	}
	for _, tt := range tests {
		planned, err := plan(t, tt.s, tt.p, tt.params)
		if tt.wantErr != "" {
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Errorf("%s: %v, want %q", tt.name, err, tt.wantErr)
			}
			continue
		}
		if err != nil || !slices.Contains(kinds(planned.Steps), tt.want) || slices.Contains(kinds(planned.Steps), KindWaitAgent) {
			t.Errorf("%s: %v %v", tt.name, err, planned)
		}
	}
}
