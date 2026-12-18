// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package takeover

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/brokerium/brokerium/internal/agentseal"
	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

func planner(c *store.Cluster) *ops.Planner {
	snap := &kafka.Snapshot{Mode: kafka.ModeKRaft, Brokers: []kafka.Broker{{ID: 101, Rack: "r1", Alive: true}, {ID: 102, Rack: "r1", Alive: true}}}
	return &ops.Planner{Cluster: c, View: &cluster.View{Cluster: c, Snapshot: snap, Health: cluster.Health{QuorumLeader: 1}}}
}

func TestPlanFrom(t *testing.T) {
	t.Parallel()
	in := labCluster()
	planned, err := planFrom(planner(in.cluster), in)
	if err != nil {
		t.Fatal(err)
	}
	var kinds, names []string
	for _, s := range planned.Steps {
		kinds, names = append(kinds, s.Kind), append(names, s.Name)
	}
	want := []string{ops.KindHealthGate, KindImport, KindNode, ops.KindHealthGate, KindNode, ops.KindHealthGate, KindNode, ops.KindHealthGate}
	if !slices.Equal(kinds, want) || names[2] != "Take over kafka-c1" || names[4] != "Take over kafka-b1" {
		t.Fatalf("steps %q %q", kinds, names)
	}
	if !planned.Doc.Irreversible || !strings.Contains(planned.Doc.Warnings[0], "stop changing them with other tools") {
		t.Errorf("irreversible %v, warnings %q", planned.Doc.Irreversible, planned.Doc.Warnings)
	}
	b2 := planned.Steps[6].Args.(nodeArgs)
	if b2.Unit != "kafka.service" || b2.Version != "3.9.1" || b2.Host != "kafka-b2.example.com" || b2.Rack != "r1" || b2.ConfigSHA256 == "" {
		t.Errorf("arguments of kafka-b2 %+v", b2)
	}
	imp := planned.Steps[1].Args.(importArgs)
	if imp.Configuration == nil || imp.Settings["quorum"] != "static" || imp.Exporter == nil || imp.Hosts["n3"] != "kafka-b2.example.com" {
		t.Errorf("import %+v", imp)
	}
	diffs := planned.Doc.Details["nodes"].([]NodeDiff)
	d := diffs[2]
	rows := map[string]Row{}
	for _, r := range d.Properties {
		rows[r.Key] = r
	}
	checks := []struct {
		key, change, to string
	}{
		{"num.io.threads", ChangeKept, "16"},
		{"log.retention.hours", ChangeKept, "72"},
		{"advertised.listeners", ChangeKept, "PLAINTEXT://kafka-b2.example.com:9092"},
		{"listeners", ChangeChanged, "PLAINTEXT://0.0.0.0:9092"},
		{"listener.security.protocol.map", ChangeKept, "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT"},
		{"controller.quorum.voters", ChangeKept, "1@kafka-c1:9093"},
		{"auto.create.topics.enable", ChangeAdded, "true"},
		{"authorizer.class.name", ChangeAdded, "org.apache.kafka.metadata.authorizer.StandardAuthorizer"},
		{"password.encoder.secret", ChangeKept, secretShown},
		{"listener.name.sasl_ssl.scram-sha-512.sasl.jaas.config", ChangeRemoved, ""},
	}
	for _, c := range checks {
		if r := rows[c.key]; r.Change != c.change || r.To != c.to {
			t.Errorf("%s: %+v, want %s to %q", c.key, r, c.change, c.to)
		}
	}
	if !rows["password.encoder.secret"].Secret {
		t.Error("the secret is not marked")
	}
	process := map[string]Row{}
	for _, r := range d.Process {
		process[r.Key] = r
	}
	if process["unit"].From != "kafka.service" || process["unit"].To != "brokerium-kafka.service" ||
		process["installation"].To != "/opt/brokerium/kafka/3.9.1" ||
		process["server.properties"].To != "/var/lib/brokerium-agent/server.properties" ||
		!strings.HasPrefix(process["KAFKA_OPTS"].To, "-javaagent:/opt/brokerium/artifacts/jmx-exporter/"+nodes.JMXExporter.Version+"/") ||
		process["KAFKA_HEAP_OPTS"].To != "-Xmx2G -Xms2G" {
		t.Errorf("process %+v", d.Process)
	}
}

func TestChooseNodes(t *testing.T) {
	t.Parallel()
	in := labCluster()
	managed := adoptedNode("n4", "kafka-b4", nodes.RoleBroker, 104)
	managed.Status = []byte(`{}`)
	list := append(in.list, managed)
	if got, err := chooseNodes(list, nil); err != nil || len(got) != 3 {
		t.Errorf("all adopted nodes: %d, %v", len(got), err)
	}
	if got, err := chooseNodes(list, []int32{102}); err != nil || len(got) != 1 || got[0].Name != "kafka-b2" {
		t.Errorf("node 102: %v, %v", got, err)
	}
	if _, err := chooseNodes(list, []int32{104}); err == nil {
		t.Error("a managed node is chosen")
	}
}

// fakeAgents records the node steps of a takeover; fail names the step that fails.
type fakeAgents struct {
	in    *agentv1.KafkaInspection
	calls []string
	fail  string
	saved map[string]string
}

func (f *fakeAgents) step(name string) error {
	f.calls = append(f.calls, name)
	if name == f.fail {
		return errors.New(name + " failed")
	}
	return nil
}

func (f *fakeAgents) Inspect(_ context.Context, n *store.Node, key []byte) (*agentv1.KafkaInspection, error) {
	in := proto.Clone(f.in).(*agentv1.KafkaInspection)
	plain, _ := proto.Marshal(&agentv1.SecretProperties{Properties: map[string]string{"password.encoder.secret": "s3cret",
		"sasl.jaas.config": "x required;"}})
	var err error
	if in.SealedSecretProperties, err = agentseal.Seal(key, n.ID, plain); err != nil {
		return nil, err
	}
	return in, f.step("inspect")
}

func (f *fakeAgents) SaveImportedSecrets(_ context.Context, _, _ string, props map[string]string, _ string) error {
	f.saved = props
	return f.step("secrets")
}

func (f *fakeAgents) InstallOwn(context.Context, nodes.NodeArgs, string) (string, error) {
	return "installed", f.step("install")
}

func (f *fakeAgents) ConfigureTakeover(context.Context, *ops.Exec, nodes.NodeArgs) (any, error) {
	return nil, f.step("configure")
}

func (f *fakeAgents) SwitchUnit(_ context.Context, _ nodes.NodeArgs, unit, _ string, rollback bool) (*agentv1.NodeStatus, error) {
	if rollback {
		return nil, f.step("rollback " + unit)
	}
	return nil, f.step("switch " + unit)
}

func (f *fakeAgents) WaitNewKafka(context.Context, *ops.Exec, nodes.NodeArgs, *agentv1.KafkaProcess, string) (any, error) {
	return nil, f.step("process")
}

func (f *fakeAgents) WaitReady(context.Context, *ops.Exec, nodes.NodeArgs) (any, error) {
	return nil, f.step("ready")
}

func (f *fakeAgents) WaitOperatorKafka(context.Context, *ops.Exec, nodes.NodeArgs) (any, error) {
	return nil, f.step("back")
}

func TestTakeOverAndRollback(t *testing.T) {
	t.Parallel()
	in := labCluster()
	n := in.list[2]
	ins := in.taking[2].in
	ins.SecretKeys = []string{"password.encoder.secret", "sasl.jaas.config"}
	a := nodeArgs{NodeArgs: nodes.ArgsOf(in.cluster, n), Unit: "kafka.service", ConfigPath: ins.GetConfigPath(), ConfigSHA256: ins.GetConfigSha256()}
	a.Version = "3.9.1"
	x := &ops.Exec{Cluster: in.cluster, Op: &store.Operation{CreatedBy: "admin"}}
	tests := []struct {
		name, fail string
		change     func(*agentv1.KafkaInspection)
		calls      []string
		want       string
	}{
		{"switched", "", nil, []string{"inspect", "secrets", "install", "configure", "switch kafka.service", "process", "ready"}, ""},
		{"new unit does not come up", "process", nil, []string{"inspect", "secrets", "install", "configure", "switch kafka.service", "process",
			"rollback kafka.service", "back"}, "so it runs on kafka.service again: process failed"},
		{"broker not back", "ready", nil, []string{"inspect", "secrets", "install", "configure", "switch kafka.service", "process", "ready",
			"rollback kafka.service", "back"}, "runs on kafka.service again: ready failed"},
		{"switch fails", "switch kafka.service", nil, []string{"inspect", "secrets", "install", "configure", "switch kafka.service",
			"rollback kafka.service", "back"}, "runs on kafka.service again"},
		{"file changed", "", func(in *agentv1.KafkaInspection) { in.ConfigSha256 = strings.Repeat("b", 64) }, []string{"inspect"},
			"changed after this plan was made"},
		{"install fails", "install", nil, []string{"inspect", "secrets", "install"}, "installing Kafka 3.9.1"},
	}
	for _, tt := range tests {
		f := &fakeAgents{in: proto.Clone(ins).(*agentv1.KafkaInspection), fail: tt.fail}
		if tt.change != nil {
			tt.change(f.in)
		}
		_, err := (&Service{Nodes: f}).takeOver(t.Context(), x, a, n)
		switch {
		case !slices.Equal(f.calls, tt.calls):
			t.Errorf("%s: steps %q, want %q", tt.name, f.calls, tt.calls)
		case tt.want == "" && err != nil, tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)):
			t.Errorf("%s: %v, want %q", tt.name, err, tt.want)
		}
		if tt.name == "switched" && (len(f.saved) != 1 || f.saved["password.encoder.secret"] != "s3cret") {
			t.Errorf("kept secrets %v", f.saved)
		}
	}
	twice := &twiceFailing{fakeAgents: &fakeAgents{in: ins, fail: "process"}}
	if _, err := (&Service{Nodes: twice}).takeOver(t.Context(), x, a, n); err == nil || !strings.Contains(err.Error(), "starting kafka.service again failed too") {
		t.Errorf("a failed rollback: %v", err)
	}
}

// twiceFailing fails the rollback after the step it fails.
type twiceFailing struct{ *fakeAgents }

func (f *twiceFailing) SwitchUnit(ctx context.Context, a nodes.NodeArgs, unit, version string, rollback bool) (*agentv1.NodeStatus, error) {
	if rollback {
		return nil, errors.New("sudo refused")
	}
	return f.fakeAgents.SwitchUnit(ctx, a, unit, version, rollback)
}
