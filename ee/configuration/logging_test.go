// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package configuration

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/agentcaps"
	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

func limits(days, files int32) *store.LogLimits {
	return &store.LogLimits{MaxAgeDays: days, MaxFiles: files}
}

func TestCheckLogLimits(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		static  error
		stored  *store.LogLimits
		in      *store.LogLimits
		want    *store.LogLimits
		problem string
	}{
		{"the defaults", nil, nil, nil, nil, ""},
		{"the defaults spelled out", nil, limits(3, 24), limits(7, 100), nil, ""},
		{"other limits", nil, nil, limits(3, 24), limits(3, 24), ""},
		{"no days", nil, nil, limits(0, 24), nil, "keep rolled files 1 to 3650 days, not 0"},
		{"too many files", nil, nil, limits(7, 20000), nil, "keep 1 to 10000 rolled files of each log, not 20000"},
		{"a change without agents", errNoAgents, nil, limits(3, 24), nil, "the agents of the nodes write them: the brokers of this cluster"},
		{"the stored limits without agents", errNoAgents, limits(3, 24), limits(3, 24), limits(3, 24), ""},
	}
	for _, tt := range tests {
		k := managedChecker(t)
		k.static, k.logging = tt.static, tt.stored
		got, problems := k.check(Desired{Logging: tt.in})
		switch {
		case tt.problem == "" && len(problems) > 0:
			t.Errorf("%s: problems %+v", tt.name, problems)
		case tt.problem != "" && (len(problems) != 1 || problems[0].Key != "logging" || !strings.Contains(problems[0].Message, tt.problem)):
			t.Errorf("%s: problems %+v, want %q", tt.name, problems, tt.problem)
		case tt.problem == "" && !sameLimits(got.Logging, tt.want):
			t.Errorf("%s: limits %+v, want %+v", tt.name, got.Logging, tt.want)
		}
	}
}

func sameLimits(a, b *store.LogLimits) bool {
	return (a == nil && b == nil) || (a != nil && b != nil && *a == *b)
}

func TestLoggingChanges(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		managed bool
		stored  *store.LogLimits
		desired *store.LogLimits
		changes []string
	}{
		{"unchanged defaults", true, nil, nil, nil},
		{"fewer days", true, nil, limits(3, 100), []string{"logging.maxAgeDays 7 -> 3"}},
		{"both limits", true, limits(3, 24), limits(14, 500), []string{"logging.maxAgeDays 3 -> 14", "logging.maxFiles 24 -> 500"}},
		{"back to the defaults", true, limits(3, 24), nil, []string{"logging.maxAgeDays 3 -> 7", "logging.maxFiles 24 -> 100"}},
		{"a cluster without agents", false, nil, limits(3, 24), nil},
	}
	for _, tt := range tests {
		var d diff
		d.loggingChanges(input{managed: tt.managed, stored: &store.KafkaConfiguration{Logging: tt.stored}, desired: Desired{Logging: tt.desired}})
		var got []string
		for _, c := range d.changes {
			got = append(got, c.Key+" "+c.From+" -> "+c.To)
			if c.Kind != KindLogging || !strings.Contains(c.Note, "log4j2 reads the limits when Kafka starts") {
				t.Errorf("%s: change %+v", tt.name, c)
			}
		}
		if !slices.Equal(got, tt.changes) || d.logging != (len(tt.changes) > 0) {
			t.Errorf("%s: changes %v, logging %v; want %v", tt.name, got, d.logging, tt.changes)
		}
	}
}

func TestSplitLogging(t *testing.T) {
	t.Parallel()
	c := &store.Cluster{ID: "c1", Provider: store.ProviderAgent, Settings: map[string]any{"kafkaVersion": "4.3.1"}}
	list := agentNodes()
	status := map[string]string{"ctl-1": `{"activeVersion":"4.3.1"}`, "kafka-1": `{"activeVersion":"3.9.1","kafkaProcess":{"version":"3.9.1"}}`,
		"kafka-2": `{"activeVersion":"4.3.1","kafkaProcess":{"version":"4.3.1"}}`, "kafka-3": `{}`}
	for _, n := range list {
		n.Status, n.Capabilities = json.RawMessage(status[n.Name]), agentcaps.All()
	}
	list[3].Capabilities = []string{}
	d := diff{logging: true}
	d.splitLogging(c, list)
	var write []string
	for _, n := range d.logWrite {
		write = append(write, n.Name)
	}
	if !slices.Equal(d.logRestart, []int32{1, 102}) || !slices.Equal(write, []string{"kafka-1"}) || len(d.warnings) != 1 ||
		!strings.Contains(d.warnings[0], "kafka-3 runs an agent before 0.5.0") {
		t.Errorf("restart %v, write %v, warnings %q", d.logRestart, write, d.warnings)
	}
	unchanged := diff{}
	if unchanged.splitLogging(c, list); len(unchanged.logRestart)+len(unchanged.logWrite)+len(unchanged.warnings) != 0 {
		t.Errorf("limits that do not change split the nodes: %+v", unchanged)
	}
}

func TestLoggingSteps(t *testing.T) {
	t.Parallel()
	c := &store.Cluster{ID: "c1", Name: "prod", Provider: store.ProviderAgent}
	p := &ops.Planner{Cluster: c, View: &cluster.View{Cluster: c, Health: cluster.Health{QuorumLeader: 1},
		Snapshot: &kafka.Snapshot{Brokers: []kafka.Broker{{ID: 101, Alive: true}, {ID: 102, Alive: true}, {ID: 103, Alive: true}}}}}
	list := agentNodes()
	tests := []struct {
		name     string
		diff     diff
		restarts []string
		writes   []string
		summary  string
	}{
		{"every node on Kafka 4", diff{save: true, logging: true, logRestart: []int32{1, 101, 102, 103}},
			[]string{"Restart ctl-1", "Restart kafka-1", "Restart kafka-2", "Restart kafka-3"}, nil, "1 change(s) of the log limits with a rolling restart of 4 node(s)"},
		{"every node on Kafka 3", diff{save: true, logging: true, logWrite: list}, nil,
			[]string{"Write the configuration of ctl-1", "Write the configuration of kafka-1", "Write the configuration of kafka-2",
				"Write the configuration of kafka-3"}, "1 change(s) of the log limits, which the agents apply without a restart"},
		{"a node on Kafka 4 during an upgrade", diff{save: true, logging: true, logRestart: []int32{101}, logWrite: []*store.Node{list[0], list[2], list[3]}},
			[]string{"Restart kafka-1"}, []string{"Write the configuration of ctl-1", "Write the configuration of kafka-2", "Write the configuration of kafka-3"},
			"1 change(s) of the log limits with a rolling restart of 1 node(s)"},
		{"the heap of the brokers and the logs of the controller", diff{save: true, logging: true, restartBrokers: true, logRestart: []int32{1}},
			[]string{"Restart ctl-1", "Restart kafka-1", "Restart kafka-2", "Restart kafka-3"}, nil, ""},
	}
	for _, tt := range tests {
		tt.diff.brokers = map[int32]*alteration{}
		tt.diff.changes = []Change{{Key: "logging.maxAgeDays", Kind: KindLogging}}
		steps, restarted, err := tt.diff.steps(p, &store.KafkaConfiguration{}, Desired{}, list)
		if err != nil {
			t.Fatalf("%s: %v", tt.name, err)
		}
		var restarts, writes []string
		for _, s := range steps {
			switch s.Kind {
			case nodes.KindRestart:
				restarts = append(restarts, s.Name)
			case nodes.KindConfigure:
				writes = append(writes, s.Name)
			}
		}
		if !slices.Equal(restarts, tt.restarts) || !slices.Equal(writes, tt.writes) || len(restarted) != len(tt.restarts) {
			t.Errorf("%s: restarts %v, writes %v; want %v and %v", tt.name, restarts, writes, tt.restarts, tt.writes)
		}
		if summary := tt.diff.summary(restarted); tt.summary != "" && !strings.Contains(summary, tt.summary) {
			t.Errorf("%s: summary %q, want %q", tt.name, summary, tt.summary)
		}
	}
}

func TestChangeDetailOfLogLimits(t *testing.T) {
	t.Parallel()
	detail := changeDetail("op-1", Desired{}, Desired{Logging: limits(3, 24)}, 2)
	if got, ok := detail["logging"].(store.LogLimits); !ok || got != *limits(3, 24) {
		t.Errorf("detail %+v", detail)
	}
	if _, ok := changeDetail("op-1", Desired{Logging: limits(7, 100)}, Desired{}, 2)["logging"]; ok {
		t.Error("the defaults spelled out count as a change")
	}
}
