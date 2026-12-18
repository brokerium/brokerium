// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package configuration

import (
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

func ptr(v string) *string { return &v }

// fromFile is a value a broker read from server.properties.
func fromFile(v string) reported {
	return reported{Value: ptr(v), Source: kmsg.ConfigSourceStaticBrokerConfig, Static: ptr(v)}
}

// byDefault is the default of Kafka; v is empty for keys without a default.
func byDefault(v string) reported {
	r := reported{Source: kmsg.ConfigSourceDefaultConfig}
	if v != "" {
		r.Value, r.Default = ptr(v), ptr(v)
	}
	return r
}

// forCluster is a dynamic value for the whole cluster over a value of server.properties.
func forCluster(v, static string) reported {
	r := reported{Value: ptr(v), Source: kmsg.ConfigSourceDynamicDefaultBrokerConfig, Cluster: ptr(v)}
	if static != "" {
		r.Static = ptr(static)
	}
	return r
}

// forBroker is a dynamic value of the broker over the default of Kafka.
func forBroker(v, def string) reported {
	return reported{Value: ptr(v), Source: kmsg.ConfigSourceDynamicBrokerConfig, Broker: ptr(v), Default: ptr(def)}
}

// everywhere is the state where brokers 101 to 103 report the same values.
func everywhere(cluster map[string]string, keys map[string]reported) *state {
	st := &state{brokers: map[int32]map[string]reported{}, cluster: cluster}
	if st.cluster == nil {
		st.cluster = map[string]string{}
	}
	for _, id := range []int32{101, 102, 103} {
		st.brokers[id] = maps.Clone(keys)
	}
	return st
}

func TestCompute(t *testing.T) {
	t.Parallel()
	cat := catalog(t, "4.4")
	agent := &store.Cluster{Provider: store.ProviderAgent, Settings: map[string]any{"replicationFactor": 3, "minIsr": 2}}
	legacy := map[string]string{"num.partitions": "6", "group.initial.rebalance.delay.ms": "0", "log.segment.bytes": "16777216"}
	kafkaHeaps := [2]string{"-Xmx1g -Xms1g", "-Xmx1g -Xms1g"}
	tests := []struct {
		name    string
		managed bool
		stored  store.KafkaConfiguration
		desired Desired
		state   *state
		// cluster and brokers are the dynamic changes: "key=value" sets, "-key" removes.
		cluster  []string
		brokers  map[int32][]string
		restart  string
		write    bool
		save     bool
		changes  []string
		warnings []string
		offline  []int32
	}{
		{name: "a dynamic key of a cluster without agents",
			desired: Desired{Cluster: map[string]string{"log.retention.ms": "86400000"}},
			state:   everywhere(nil, map[string]reported{"log.retention.ms": byDefault("")}),
			cluster: []string{"log.retention.ms=86400000"}, save: true,
			changes: []string{"dynamic log.retention.ms: none (default) -> 86400000"}},
		{name: "values a takeover kept in the files of the nodes", managed: true,
			stored: store.KafkaConfiguration{Brokers: map[int32]map[string]string{101: {"num.partitions": "3", "confluent.custom": "x"},
				1: {"log.segment.bytes": "536870912"}}},
			desired: Desired{Brokers: map[int32]map[string]string{101: {"num.partitions": "3", "confluent.custom": "x"},
				1: {"log.segment.bytes": "536870912"}}},
			state: everywhere(nil, map[string]reported{})},
		{name: "a dynamic value the cluster has",
			stored:  store.KafkaConfiguration{Cluster: map[string]string{"log.retention.ms": "86400000"}},
			desired: Desired{Cluster: map[string]string{"log.retention.ms": "86400000"}},
			state:   everywhere(map[string]string{"log.retention.ms": "86400000"}, map[string]reported{"log.retention.ms": forCluster("86400000", "")})},
		{name: "a removed dynamic key of a cluster without agents",
			stored:  store.KafkaConfiguration{Cluster: map[string]string{"log.retention.ms": "86400000"}},
			state:   everywhere(map[string]string{"log.retention.ms": "86400000"}, map[string]reported{"log.retention.ms": forCluster("86400000", "")}),
			cluster: []string{"-log.retention.ms"}, save: true,
			changes: []string{"dynamic log.retention.ms: 86400000 -> the configuration of the brokers"}},
		{name: "the values of the lab of an agent cluster created before 0.5.0", managed: true,
			stored:  store.KafkaConfiguration{Cluster: legacy},
			desired: Desired{Cluster: legacy},
			state: everywhere(nil, map[string]reported{"num.partitions": fromFile("6"), "group.initial.rebalance.delay.ms": fromFile("0"),
				"log.segment.bytes": fromFile("16777216")})},
		{name: "a static key", managed: true,
			stored:  store.KafkaConfiguration{Cluster: legacy},
			desired: Desired{Cluster: with(legacy, map[string]string{"num.partitions": "3"})},
			state: everywhere(nil, map[string]reported{"num.partitions": fromFile("6"), "group.initial.rebalance.delay.ms": fromFile("0"),
				"log.segment.bytes": fromFile("16777216")}),
			restart: "all", write: true, save: true, changes: []string{"static num.partitions: 6 -> 3"}},
		{name: "a static value the brokers run", managed: true,
			desired: Desired{Cluster: map[string]string{"num.partitions": "1"}},
			state:   everywhere(nil, map[string]reported{"num.partitions": byDefault("1")}),
			write:   true, save: true, changes: []string{"static num.partitions: 1 (default) -> 1 (" + alreadyRuns + ")"}},
		{name: "a static key back to its default", managed: true,
			stored:  store.KafkaConfiguration{Cluster: map[string]string{"log.retention.hours": "72"}},
			state:   everywhere(nil, map[string]reported{"log.retention.hours": fromFile("72")}),
			restart: "all", write: true, save: true, changes: []string{"static log.retention.hours: 72 -> 168 (default)"}},
		{name: "a dynamic key back to the default of Brokerium", managed: true,
			stored:  store.KafkaConfiguration{Cluster: map[string]string{"min.insync.replicas": "3"}},
			state:   everywhere(map[string]string{"min.insync.replicas": "3"}, map[string]reported{"min.insync.replicas": forCluster("3", "2")}),
			cluster: []string{"-min.insync.replicas"}, write: true, save: true,
			changes: []string{"dynamic min.insync.replicas: 3 -> 2 (default of Brokerium)"}},
		{name: "a dynamic key whose old value the brokers started with", managed: true,
			stored:  store.KafkaConfiguration{Cluster: map[string]string{"log.cleaner.threads": "2"}},
			state:   everywhere(nil, map[string]reported{"log.cleaner.threads": fromFile("2")}),
			cluster: []string{"log.cleaner.threads=1"}, write: true, save: true,
			changes: []string{"dynamic log.cleaner.threads: 2 -> 1 (default) (set rather than removed: the brokers started with another value in server.properties)"}},
		{name: "a dynamic key without a default", managed: true,
			stored:  store.KafkaConfiguration{Cluster: map[string]string{"log.retention.ms": "3600000"}},
			state:   everywhere(map[string]string{"log.retention.ms": "3600000"}, map[string]reported{"log.retention.ms": forCluster("3600000", "3600000")}),
			cluster: []string{"-log.retention.ms"}, write: true, save: true,
			changes:  []string{"dynamic log.retention.ms: 3600000 -> the default"},
			warnings: []string{"log.retention.ms keeps its value from server.properties on broker(s) 101, 102, 103 until they restart"}},
		{name: "values of single brokers", managed: true,
			stored:  store.KafkaConfiguration{Brokers: map[int32]map[string]string{102: {"num.io.threads": "4"}}},
			desired: Desired{Brokers: map[int32]map[string]string{101: {"num.io.threads": "16"}}},
			state: &state{cluster: map[string]string{}, brokers: map[int32]map[string]reported{
				101: {"num.io.threads": byDefault("8")}, 102: {"num.io.threads": forBroker("4", "8")}, 103: {"num.io.threads": byDefault("8")}}},
			brokers: map[int32][]string{101: {"num.io.threads=16"}, 102: {"-num.io.threads"}}, write: true, save: true,
			changes: []string{"dynamic num.io.threads of 101: the value of the cluster -> 16", "dynamic num.io.threads of 102: 4 -> the value of the cluster"}},
		{name: "a value of a broker that does not serve",
			desired: Desired{Brokers: map[int32]map[string]string{104: {"num.io.threads": "16"}}},
			state:   everywhere(nil, nil), save: true, offline: []int32{104}},
		{name: "the heap of the brokers", managed: true,
			desired: Desired{BrokerHeap: "-Xms2g -Xmx2g", ControllerHeap: "-Xmx1g -Xms1g"},
			state:   everywhere(nil, nil), restart: "brokers", save: true,
			changes: []string{"heap brokerHeap: -Xmx1g -Xms1g -> -Xms2g -Xmx2g"}},
		{name: "the heap of the settings in another order", managed: true,
			desired: Desired{BrokerHeap: "-Xms1g -Xmx1g", ControllerHeap: "-Xms1g -Xmx1g"},
			state:   everywhere(nil, nil)},
		{name: "the default heap instead of the same heap in the settings", managed: true,
			desired: Desired{BrokerHeap: "", ControllerHeap: "-Xmx1g -Xms1g"},
			state:   everywhere(nil, nil), save: true},
		{name: "a value of one broker outside the configuration",
			desired: Desired{Cluster: map[string]string{"num.io.threads": "16"}},
			state: &state{cluster: map[string]string{}, brokers: map[int32]map[string]reported{
				101: {"num.io.threads": byDefault("8")}, 102: {"num.io.threads": forBroker("4", "8")}, 103: {"num.io.threads": byDefault("8")}}},
			cluster: []string{"num.io.threads=16"}, save: true,
			changes:  []string{"dynamic num.io.threads: 8 (default) on 101, 103; 4 on 102 -> 16"},
			warnings: []string{"broker 102 has its own value 4 of num.io.threads, set outside the configuration"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			stored := tt.stored
			stored.Cluster, stored.Brokers = orEmpty(stored.Cluster), orEmptyBrokers(stored.Brokers)
			desired := tt.desired
			desired.Cluster, desired.Brokers = orEmpty(desired.Cluster), orEmptyBrokers(desired.Brokers)
			in := input{provider: store.ProviderAgent, catalog: cat, managed: tt.managed, stored: &stored, desired: desired,
				heaps: kafkaHeaps, state: tt.state, alive: []int32{101, 102, 103}}
			if tt.managed {
				in.defaults = nodes.Defaults(agent)
				in.settingsHeaps = [2]string{"-Xmx1g -Xms1g", "-Xmx1g -Xms1g"}
				if desired.BrokerHeap == "" && desired.ControllerHeap == "" {
					in.desired.BrokerHeap, in.desired.ControllerHeap = in.settingsHeaps[0], in.settingsHeaps[1]
				}
			}
			d := compute(in)
			if got := alterations(d.cluster); !slices.Equal(got, tt.cluster) {
				t.Errorf("changes for the cluster %v, want %v", got, tt.cluster)
			}
			for _, id := range unionInt32(d.brokers, tt.brokers) {
				var got []string
				if a := d.brokers[id]; a != nil {
					got = alterations(*a)
				}
				if !slices.Equal(got, tt.brokers[id]) {
					t.Errorf("changes of broker %d %v, want %v", id, got, tt.brokers[id])
				}
			}
			restart := ""
			switch {
			case d.restart:
				restart = "all"
			case d.restartBrokers && d.restartControllers:
				restart = "brokers and controllers"
			case d.restartBrokers:
				restart = "brokers"
			case d.restartControllers:
				restart = "controllers"
			}
			if restart != tt.restart || d.write != tt.write || d.save != tt.save {
				t.Errorf("restart %q, write %t, save %t; want %q, %t, %t", restart, d.write, d.save, tt.restart, tt.write, tt.save)
			}
			var changes []string
			for _, c := range d.changes {
				s := c.Kind + " " + c.Key
				if c.Broker != nil {
					s += " of " + strconv.Itoa(int(*c.Broker))
				}
				s += ": " + c.From + " -> " + c.To
				if c.Note != "" {
					s += " (" + c.Note + ")"
				}
				changes = append(changes, s)
			}
			if !slices.Equal(changes, tt.changes) {
				t.Errorf("changes\n%q\nwant\n%q", changes, tt.changes)
			}
			if len(d.warnings) != len(tt.warnings) {
				t.Errorf("warnings %q, want %q", d.warnings, tt.warnings)
			}
			for i, w := range tt.warnings {
				if i < len(d.warnings) && !strings.Contains(d.warnings[i], w) {
					t.Errorf("warning %q, want %q", d.warnings[i], w)
				}
			}
			if !slices.Equal(d.offline, tt.offline) {
				t.Errorf("offline brokers %v, want %v", d.offline, tt.offline)
			}
		})
	}
}

func with(a, b map[string]string) map[string]string {
	out := maps.Clone(a)
	maps.Copy(out, b)
	return out
}

func orEmpty(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

func orEmptyBrokers(m map[int32]map[string]string) map[int32]map[string]string {
	if m == nil {
		return map[int32]map[string]string{}
	}
	return m
}

func alterations(a alteration) []string {
	var out []string
	for _, k := range slices.Sorted(maps.Keys(a.Set)) {
		out = append(out, k+"="+a.Set[k])
	}
	for _, k := range a.Delete {
		out = append(out, "-"+k)
	}
	return out
}

func unionInt32(a map[int32]*alteration, b map[int32][]string) []int32 {
	ids := slices.Collect(maps.Keys(a))
	for id := range b {
		if !slices.Contains(ids, id) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// agentNodes are the nodes of an agent cluster: controller 1 and brokers 101 to 103.
func agentNodes() []*store.Node {
	cluster := "c1"
	node := func(name, role string, id int32) *store.Node {
		return &store.Node{ID: name, Name: name, ClusterID: &cluster, Role: role, KafkaNodeID: &id, AdvertisedHost: name}
	}
	return []*store.Node{node("ctl-1", nodes.RoleController, 1), node("kafka-1", nodes.RoleBroker, 101),
		node("kafka-2", nodes.RoleBroker, 102), node("kafka-3", nodes.RoleBroker, 103)}
}

func TestSteps(t *testing.T) {
	t.Parallel()
	c := &store.Cluster{ID: "c1", Name: "prod", Provider: store.ProviderAgent}
	p := &ops.Planner{Cluster: c, View: &cluster.View{Cluster: c, Health: cluster.Health{QuorumLeader: 1},
		Snapshot: &kafka.Snapshot{Brokers: []kafka.Broker{{ID: 101, Alive: true}, {ID: 102, Alive: true}, {ID: 103, Alive: true}}}}}
	stored := &store.KafkaConfiguration{Revision: 4}
	broker := int32(101)
	tests := []struct {
		name  string
		diff  diff
		kinds []string
		names []string
	}{
		{name: "nothing to change", diff: diff{}},
		{name: "a dynamic key", diff: diff{save: true, cluster: alteration{Set: map[string]string{"log.retention.ms": "1"}}},
			kinds: []string{ops.KindHealthGate, KindSave, KindAlter, KindRefresh},
			names: []string{"Save the configuration (revision 5)", "Change log.retention.ms for the whole cluster"}},
		{name: "a value of a broker and the files", diff: diff{save: true, write: true,
			brokers: map[int32]*alteration{101: {Broker: &broker, Delete: []string{"num.io.threads"}}}},
			kinds: []string{ops.KindHealthGate, KindSave, KindAlter, nodes.KindConfigure, nodes.KindConfigure, nodes.KindConfigure,
				nodes.KindConfigure, KindRefresh},
			names: []string{"Change num.io.threads on broker 101", "Write the configuration of ctl-1", "Write the configuration of kafka-3"}},
		{name: "a static key", diff: diff{save: true, restart: true, write: true},
			kinds: []string{ops.KindHealthGate, KindSave, ops.KindHealthGate, nodes.KindRestart, ops.KindHealthGate, nodes.KindRestart,
				ops.KindHealthGate, nodes.KindRestart, ops.KindHealthGate, nodes.KindRestart, ops.KindHealthGate, ops.KindElectPreferred,
				nodes.KindSyncBootstrap, KindRefresh},
			names: []string{"Restart ctl-1", "Restart kafka-1", "Restart kafka-3"}},
		{name: "the heap of the controllers", diff: diff{save: true, restartControllers: true},
			kinds: []string{ops.KindHealthGate, KindSave, ops.KindHealthGate, nodes.KindRestart, ops.KindHealthGate,
				ops.KindElectPreferred, nodes.KindSyncBootstrap, KindRefresh},
			names: []string{"Restart ctl-1"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if tt.diff.brokers == nil {
				tt.diff.brokers = map[int32]*alteration{}
			}
			steps, restarted, err := tt.diff.steps(p, stored, Desired{}, agentNodes())
			if err != nil {
				t.Fatal(err)
			}
			var kinds, names []string
			for _, s := range steps {
				kinds, names = append(kinds, s.Kind), append(names, s.Name)
			}
			if !slices.Equal(kinds, tt.kinds) {
				t.Errorf("kinds %v, want %v", kinds, tt.kinds)
			}
			for _, n := range tt.names {
				if !slices.Contains(names, n) {
					t.Errorf("no step %q in %v", n, names)
				}
			}
			if want := len(stepsOf(nodes.KindRestart, steps)); len(restarted) != want {
				t.Errorf("%d restarted nodes for %d restarts", len(restarted), want)
			}
		})
	}
}

func stepsOf(kind string, steps []ops.StepSpec) []ops.StepSpec {
	var out []ops.StepSpec
	for _, s := range steps {
		if s.Kind == kind {
			out = append(out, s)
		}
	}
	return out
}
