// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// savedSettings returns the settings that bootstrap-cluster saves for a new cluster of the provider
// with one controller and the given number of brokers.
func savedSettings(t *testing.T, provider string, brokers int) map[string]any {
	t.Helper()
	c := &store.Cluster{ID: "c1", Name: "prod", Provider: provider}
	params := bootstrapParams{Controllers: 1, Brokers: brokers}
	f := fleet{}
	if provider == store.ProviderAgent {
		params = bootstrapParams{Nodes: []hostChoice{{Node: "ctl", Role: RoleController}}}
		nodes := []*store.Node{host("ctl", "kafka-c1")}
		for i := range brokers {
			id := fmt.Sprintf("b%d", i+1)
			nodes = append(nodes, host(id, "kafka-"+id))
			params.Nodes = append(params.Nodes, hostChoice{Node: id, Role: RoleBroker})
		}
		f = fleetOf(nodes...)
	}
	planned, err := (&Manager{}).bootstrapPlan(t.Context(), plannerFor(c, nil), f, params, nil)
	if err != nil {
		t.Fatal(err)
	}
	save := stepsOf(KindSetSettings, planned.Steps)[0].Args.(NodeArgs)
	return save.Settings.toMap()
}

// renderNode renders a broker 101 and a controller 1 of a cluster the way the configure step does.
func renderNode(c *store.Cluster, cfg *store.KafkaConfiguration, role string) (map[string]string, string) {
	s := settingsOf(c)
	docker := c.Provider == store.ProviderDocker
	host, id, rack, heap := "kafka-1.example.net", int32(101), "r1", s.BrokerHeap
	if role == RoleController {
		host, id, rack, heap = "kafka-c1.example.net", 1, "", s.ControllerHeap
	}
	if docker {
		host = NodeName(c.Name, role, id)
	}
	p := renderProperties(s, docker, role, host, defaultDirs, id, rack, "dynamic", "kafka-c1.example.net:9093")
	configure(p, valuesFor(cfg, id))
	return p, heap
}

func with(base map[string]string, extra map[string]string) map[string]string {
	out := maps.Clone(base)
	maps.Copy(out, extra)
	return out
}

// TestRenderDefaults checks what nodes of the three kinds of clusters render without a
// configuration of their own (ADR 0025): Docker clusters keep the lab values, agent clusters
// created from 0.5.0 render the defaults of Kafka except the reliability values and agent clusters
// created before keep what they rendered, from the configuration the migration gave them.
func TestRenderDefaults(t *testing.T) {
	t.Parallel()
	owned := map[string]string{
		"controller.listener.names":           "CONTROLLER",
		"log.dirs":                            defaultDataDir,
		"authorizer.class.name":               "org.apache.kafka.metadata.authorizer.StandardAuthorizer",
		"allow.everyone.if.no.acl.found":      "true",
		"super.users":                         "User:ANONYMOUS",
		"controller.quorum.bootstrap.servers": "kafka-c1.example.net:9093",
	}
	reliability := map[string]string{"default.replication.factor": "3", "min.insync.replicas": "2", "auto.create.topics.enable": "false"}
	internalTopics := map[string]string{"offsets.topic.replication.factor": "3", "transaction.state.log.replication.factor": "3",
		"transaction.state.log.min.isr": "2", "share.coordinator.state.topic.replication.factor": "3", "share.coordinator.state.topic.min.isr": "2"}
	agentBroker := with(with(owned, reliability), with(internalTopics, map[string]string{
		"node.id": "101", "process.roles": "broker", "broker.rack": "r1",
		"listeners": "PLAINTEXT://0.0.0.0:9092", "advertised.listeners": "PLAINTEXT://kafka-1.example.net:9092",
		"inter.broker.listener.name": "PLAINTEXT", "listener.security.protocol.map": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT"}))
	agentController := with(with(owned, reliability), map[string]string{
		"node.id": "1", "process.roles": "controller", "listeners": "CONTROLLER://0.0.0.0:9093",
		"advertised.listeners": "CONTROLLER://kafka-c1.example.net:9093", "listener.security.protocol.map": "CONTROLLER:PLAINTEXT"})
	lab := map[string]string{"num.partitions": "6", "group.initial.rebalance.delay.ms": "0"}
	labSegments := map[string]string{"log.segment.bytes": "16777216"}
	legacy := &store.KafkaConfiguration{Cluster: with(lab, labSegments)}
	none := &store.KafkaConfiguration{}

	dockerSettings := savedSettings(t, store.ProviderDocker, 3)
	newAgent := savedSettings(t, store.ProviderAgent, 3)
	// Agent clusters created before 0.5.0 saved the heap of the lab, or the migration gave it to them.
	oldAgent := withSettings(savedSettings(t, store.ProviderAgent, 3), map[string]any{"brokerHeap": labBrokerHeap, "controllerHeap": labControllerHeap})

	tests := []struct {
		name     string
		cluster  *store.Cluster
		cfg      *store.KafkaConfiguration
		broker   map[string]string
		ctrl     map[string]string
		heaps    [2]string
		excluded []string
	}{
		{name: "Docker cluster", cluster: &store.Cluster{Name: "lab", Provider: store.ProviderDocker, Settings: dockerSettings}, cfg: none,
			heaps: [2]string{labBrokerHeap, labControllerHeap}},
		{name: "agent cluster created from 0.5.0", cluster: &store.Cluster{Provider: store.ProviderAgent, Settings: newAgent}, cfg: none,
			broker: agentBroker, ctrl: agentController, heaps: [2]string{kafkaHeap, kafkaHeap},
			excluded: []string{"num.partitions", "group.initial.rebalance.delay.ms", "log.segment.bytes"}},
		{name: "agent cluster created before 0.5.0", cluster: &store.Cluster{Provider: store.ProviderAgent, Settings: oldAgent}, cfg: legacy,
			// Controllers get the segment size as well, which they do not use.
			broker: with(agentBroker, with(lab, labSegments)), ctrl: with(agentController, with(lab, labSegments)),
			heaps: [2]string{labBrokerHeap, labControllerHeap}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			broker, brokerHeap := renderNode(tt.cluster, tt.cfg, RoleBroker)
			ctrl, controllerHeap := renderNode(tt.cluster, tt.cfg, RoleController)
			if tt.broker != nil && !maps.Equal(broker, tt.broker) {
				t.Errorf("broker renders\n%v\nwant\n%v", broker, tt.broker)
			}
			if tt.ctrl != nil && !maps.Equal(ctrl, tt.ctrl) {
				t.Errorf("controller renders\n%v\nwant\n%v", ctrl, tt.ctrl)
			}
			if got := [2]string{brokerHeap, controllerHeap}; got != tt.heaps {
				t.Errorf("heaps %v, want %v", got, tt.heaps)
			}
			for _, k := range tt.excluded {
				if v, ok := broker[k]; ok {
					t.Errorf("the broker renders %s=%s, want the default of Kafka", k, v)
				}
			}
		})
	}

	// Docker clusters render what they rendered before 0.5.0.
	docker := &store.Cluster{Name: "lab", Provider: store.ProviderDocker, Settings: dockerSettings}
	broker, _ := renderNode(docker, none, RoleBroker)
	ctrl, _ := renderNode(docker, none, RoleController)
	for k, v := range with(with(reliability, internalTopics), with(lab, labSegments)) {
		if broker[k] != v {
			t.Errorf("Docker broker: %s = %q, want %q", k, broker[k], v)
		}
	}
	for k, v := range with(reliability, lab) {
		if ctrl[k] != v {
			t.Errorf("Docker controller: %s = %q, want %q", k, ctrl[k], v)
		}
	}
	if _, ok := ctrl["log.segment.bytes"]; ok {
		t.Error("Docker controllers render log.segment.bytes, which they did not before")
	}

	// One broker: replication factors of 1 and a minimum of 1 in-sync replica.
	single, _ := renderNode(&store.Cluster{Provider: store.ProviderAgent, Settings: savedSettings(t, store.ProviderAgent, 1)}, none, RoleBroker)
	for _, k := range []string{"default.replication.factor", "min.insync.replicas", "offsets.topic.replication.factor",
		"transaction.state.log.min.isr", "transaction.state.log.replication.factor"} {
		if single[k] != "1" {
			t.Errorf("one broker: %s = %q, want 1", k, single[k])
		}
	}
}

func withSettings(a, b map[string]any) map[string]any {
	out := maps.Clone(a)
	maps.Copy(out, b)
	return out
}

func TestRenderConfiguration(t *testing.T) {
	t.Parallel()
	c := &store.Cluster{Provider: store.ProviderAgent, Settings: map[string]any{"replicationFactor": 3, "minIsr": 2}}
	cfg := &store.KafkaConfiguration{
		Cluster: map[string]string{"log.retention.ms": "86400000", "min.insync.replicas": "1", "listeners": "PLAINTEXT://0.0.0.0:1",
			"node.id": "7", "listener.name.internal.ssl.client.auth": "required"},
		Brokers: map[int32]map[string]string{101: {"num.io.threads": "16", "log.retention.ms": "3600000"}, 1: {"num.io.threads": "4"}},
	}
	broker, _ := renderNode(c, cfg, RoleBroker)
	ctrl, _ := renderNode(c, cfg, RoleController)
	for k, v := range map[string]string{"log.retention.ms": "3600000", "min.insync.replicas": "1", "num.io.threads": "16",
		"listeners": "PLAINTEXT://0.0.0.0:9092", "node.id": "101"} {
		if broker[k] != v {
			t.Errorf("broker: %s = %q, want %q", k, broker[k], v)
		}
	}
	if _, ok := broker["listener.name.internal.ssl.client.auth"]; ok {
		t.Error("the broker renders a key of the listeners from the configuration")
	}
	if ctrl["log.retention.ms"] != "86400000" || ctrl["node.id"] != "1" {
		t.Errorf("controller: log.retention.ms %q, node.id %q", ctrl["log.retention.ms"], ctrl["node.id"])
	}
	if ctrl["num.io.threads"] != "4" {
		t.Errorf("controller 1 renders num.io.threads=%q, not its own value 4", ctrl["num.io.threads"])
	}
}

func TestOwned(t *testing.T) {
	t.Parallel()
	for _, k := range []string{"node.id", "broker.id", "process.roles", "controller.quorum.voters", "controller.quorum.bootstrap.servers",
		"listeners", "advertised.listeners", "listener.security.protocol.map", "controller.listener.names", "inter.broker.listener.name",
		"log.dirs", "log.dir", "metadata.log.dir", "zookeeper.connect", "broker.rack", "cordoned.log.dirs", "super.users",
		"listener.name.external.ssl.keystore.location", "ssl.client.auth", "sasl.enabled.mechanisms", "principal.builder.class"} {
		if from, ok := Owned(k); !ok || from == "" {
			t.Errorf("Owned(%s) = %q, %v; want owned", k, from, ok)
		}
	}
	for _, k := range []string{"num.partitions", "log.retention.ms", "controller.quorum.election.timeout.ms", "default.replication.factor",
		"metadata.log.segment.bytes", "listener.names"} {
		if from, ok := Owned(k); ok {
			t.Errorf("Owned(%s) = %q; the configuration may set it", k, from)
		}
	}
}

func TestDefaults(t *testing.T) {
	t.Parallel()
	agent := Defaults(&store.Cluster{Provider: store.ProviderAgent, Settings: map[string]any{"replicationFactor": 1, "minIsr": 1}})
	if d := agent["default.replication.factor"]; d.Value != "1" || d.Source != SourceReliability {
		t.Errorf("agent default.replication.factor = %+v", d)
	}
	if _, ok := agent["num.partitions"]; ok {
		t.Error("agent clusters have a default of their own for num.partitions")
	}
	docker := Defaults(&store.Cluster{Provider: store.ProviderDocker})
	if d := docker["log.segment.bytes"]; d.Value != "16777216" || d.Source != SourceLab {
		t.Errorf("Docker log.segment.bytes = %+v", d)
	}
	for _, provider := range []string{store.ProviderExternal, store.ProviderStrimzi} {
		if d := Defaults(&store.Cluster{Provider: provider}); d != nil {
			t.Errorf("%s clusters get defaults of Brokerium: %v", provider, d)
		}
	}
	if b, c := Heaps(&store.Cluster{Provider: store.ProviderAgent, Settings: map[string]any{"brokerHeap": "-Xmx2g -Xms2g"}}); b != "-Xmx2g -Xms2g" ||
		c != kafkaHeap {
		t.Errorf("heaps of an agent cluster = %q, %q", b, c)
	}
}

func TestRendered(t *testing.T) {
	t.Parallel()
	nodes := []*store.Node{
		host("c-1", "ctl-1", runs("c1", RoleController, 1)),
		host("b-101", "kafka-1", runs("c1", RoleBroker, 101)),
		host("b-102", "kafka-2", runs("c1", RoleBroker, 102)),
		host("f-1", "free-1", joined("c1")),
	}
	brokers := []kafka.Broker{{ID: 101}, {ID: 102}}
	tests := []struct {
		name     string
		provider string
		nodes    []*store.Node
		brokers  []kafka.Broker
		want     []string
		err      string
	}{
		{"agent cluster", store.ProviderAgent, nodes, brokers, []string{"ctl-1", "kafka-1", "kafka-2"}, ""},
		{"Docker cluster", store.ProviderDocker, nodes, brokers, []string{"ctl-1", "kafka-1", "kafka-2"}, ""},
		{"external cluster", store.ProviderExternal, nil, brokers, nil, "do not run brokerium-agent"},
		{"Strimzi cluster", store.ProviderStrimzi, nil, brokers, nil, "spec.kafka"},
		{"adopted node", store.ProviderAgent, append(slices.Clone(nodes), host("b-103", "kafka-3", runs("c1", RoleBroker, 103),
			status(`{"adopted":true}`))), brokers, nil, "kafka-3 keeps the server.properties of its operator"},
		{"broker without a node", store.ProviderAgent, nodes, append(slices.Clone(brokers), kafka.Broker{ID: 104}), nil,
			"broker 104 does not run on a node of Brokerium"},
		{"no nodes", store.ProviderAgent, nil, nil, nil, "no nodes yet"},
	}
	for _, tt := range tests {
		got, err := Rendered(&store.Cluster{Provider: tt.provider}, tt.nodes, tt.brokers)
		if tt.err != "" {
			if err == nil || !strings.Contains(err.Error(), tt.err) {
				t.Errorf("%s: %v, want %q", tt.name, err, tt.err)
			}
			continue
		}
		var names []string
		for _, n := range got {
			names = append(names, n.Name)
		}
		slices.Sort(names)
		if err != nil || !slices.Equal(names, tt.want) {
			t.Errorf("%s: %v, %v; want %v", tt.name, names, err, tt.want)
		}
	}
}

func TestRestartAndWriteSteps(t *testing.T) {
	t.Parallel()
	c := agentCluster()
	nodes := runningFleet().managed(c.ID).nodes
	p := plannerFor(c, runningSnapshot())
	steps, restarted, err := RollingRestart(p, nodes, []int32{101, 102})
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, s := range stepsOf(KindRestart, steps) {
		names = append(names, s.Name)
	}
	if !slices.Equal(names, []string{"Restart kafka-1", "Restart kafka-2"}) || len(restarted) != 2 {
		t.Errorf("restarts %v of %d nodes", names, len(restarted))
	}
	if steps[0].Kind != ops.KindHealthGate || steps[2].Kind != ops.KindHealthGate || len(stepsOf(ops.KindElectPreferred, steps)) != 1 {
		t.Errorf("the restarts are not behind health gates: %v", steps)
	}
	writes := WriteConfiguration(p, nodes)
	names = nil
	for _, s := range writes {
		a := s.Args.(NodeArgs)
		if s.Kind != KindConfigure || a.Node == "" {
			t.Errorf("%s: %s %+v", s.Name, s.Kind, a)
		}
		names = append(names, s.Name)
	}
	want := []string{"Write the configuration of ctl-2", "Write the configuration of ctl-3", "Write the configuration of ctl-1",
		"Write the configuration of kafka-1", "Write the configuration of kafka-2", "Write the configuration of kafka-3"}
	if !slices.Equal(names, want) {
		t.Errorf("writes %v, want %v", names, want)
	}
}

func TestManagedBroker(t *testing.T) {
	t.Parallel()
	nodes := []*store.Node{
		host("c-1", "ctl-1", runs("c1", RoleController, 1)),
		host("b-101", "kafka-1", runs("c1", RoleBroker, 101)),
		host("x-102", "kafka-2", runs("c1", RoleCombined, 102)),
		host("b-103", "kafka-3", runs("c1", RoleBroker, 103), status(`{"adopted":true}`)),
	}
	tests := []struct {
		name     string
		provider string
		id       int32
		want     string
		err      string
	}{
		{"a broker", store.ProviderAgent, 101, "kafka-1", ""},
		{"a combined node", store.ProviderDocker, 102, "kafka-2", ""},
		{"a controller", store.ProviderAgent, 1, "", "broker 1 does not run on a node of Brokerium"},
		{"an adopted node", store.ProviderAgent, 103, "", "kafka-3 keeps the server.properties of its operator"},
		{"an external cluster", store.ProviderExternal, 101, "", "do not run on nodes of Brokerium"},
	}
	for _, tt := range tests {
		n, err := ManagedBroker(&store.Cluster{Provider: tt.provider}, nodes, tt.id)
		switch {
		case tt.err != "" && (err == nil || !strings.Contains(err.Error(), tt.err)):
			t.Errorf("%s: %v, want %q", tt.name, err, tt.err)
		case tt.err == "" && (err != nil || n.Name != tt.want):
			t.Errorf("%s: %v %v, want %s", tt.name, n, err, tt.want)
		}
	}
}

func TestLogDirSteps(t *testing.T) {
	t.Parallel()
	c := agentCluster()
	nodes := runningFleet().managed(c.ID).nodes
	p := plannerFor(c, runningSnapshot())
	var broker *store.Node
	for _, n := range nodes {
		if n.Name == "kafka-1" {
			broker = n
		}
	}
	kinds := func(steps []ops.StepSpec) []string {
		var out []string
		for _, s := range steps {
			out = append(out, s.Kind)
		}
		return out
	}
	steps := LogDirSteps(p, broker, true)
	if got, want := kinds(steps), []string{KindConfigure, KindFormat, KindRestart, ops.KindHealthGate}; !slices.Equal(got, want) {
		t.Fatalf("steps %v, want %v", got, want)
	}
	if a := steps[1].Args.(NodeArgs); a.Mode != "join" || a.Node == "" || a.NodeID != 101 {
		t.Errorf("format arguments %+v", a)
	}
	if got, want := kinds(LogDirSteps(p, broker, false)), []string{KindRestart, ops.KindHealthGate}; !slices.Equal(got, want) {
		t.Errorf("steps without new directories %v, want %v", got, want)
	}
}
