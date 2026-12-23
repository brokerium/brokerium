// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package security

import (
	"slices"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

func node(name, role string, id int32) *store.Node {
	clusterID := "c1"
	return &store.Node{ID: name, Name: name, ClusterID: &clusterID, Role: role, KafkaNodeID: &id}
}

func kindsOf(steps []ops.StepSpec) []string {
	var out []string
	for _, s := range steps {
		out = append(out, s.Kind)
	}
	return out
}

// TestChangeSteps checks the steps of the phases: the listeners are saved before the nodes restart
// and marked applied after them, the voters announce a new controller listener before the nodes
// switch to it, and Docker brokers restart right after Brokerium moved its connection, which they
// publish.
func TestChangeSteps(t *testing.T) {
	t.Parallel()
	ctl, b1 := node("c1", nodes.RoleController, 1), node("b1", nodes.RoleBroker, 101)
	change := &nodes.ListenerChange{Registration: "CLIENT on port 9094 (SASL_SSL SCRAM-SHA-512)", Controller: "CONTROLLER_TLS",
		Leaving: []string{"INTERNAL"}, Phases: []nodes.ListenerPhase{
			{Phase: nodes.PhaseAdd, Restart: []*store.Node{ctl, b1}},
			{Phase: nodes.PhaseSwitch, Restart: []*store.Node{ctl, b1}},
			{Phase: nodes.PhaseRegister, Restart: []*store.Node{b1}},
			{Phase: nodes.PhaseRemove, Restart: []*store.Node{b1}},
		}}
	for _, provider := range []string{store.ProviderAgent, store.ProviderDocker} {
		c := &store.Cluster{ID: "c1", Name: "orders", Provider: provider, Settings: map[string]any{}}
		p := &ops.Planner{Cluster: c, View: &cluster.View{Cluster: c, Snapshot: &kafka.Snapshot{}, Health: cluster.Health{QuorumLeader: 1}}}
		steps, docs, restarts := changeSteps(p, change)
		if restarts != 6 || len(docs) != 4 || docs[3].Title != "remove INTERNAL" {
			t.Fatalf("%s: %d restarts, phases %+v", provider, restarts, docs)
		}
		kinds := kindsOf(steps)
		wait := slices.Index(kinds, nodes.KindWaitVoters)
		if wait < 0 || !strings.HasPrefix(steps[wait].Name, "Phase 2 (switch)") || kinds[wait+1] != nodes.KindSaveListeners {
			t.Errorf("%s: the voters are checked right before the switch: %v", provider, kinds)
		}
		var register []string
		for _, s := range steps {
			if strings.HasPrefix(s.Name, "Phase 3 (register)") {
				register = append(register, s.Kind)
			}
		}
		want := []string{nodes.KindSaveListeners, ops.KindHealthGate, nodes.KindRestart, ops.KindHealthGate, ops.KindElectPreferred}
		if provider == store.ProviderDocker {
			want = slices.Delete(want, 1, 2)
		}
		if provider == store.ProviderAgent {
			want = append(want, nodes.KindSyncBootstrap)
		}
		want = append(want, nodes.KindSaveListeners)
		if !slices.Equal(register, want) {
			t.Errorf("%s: register phase %v, want %v", provider, register, want)
		}
		if last := steps[len(steps)-1]; last.Kind != nodes.KindSaveListeners || !last.Args.(nodes.ListenerArgs).Applied {
			t.Errorf("%s: the change ends with %+v", provider, last)
		}
	}
}
