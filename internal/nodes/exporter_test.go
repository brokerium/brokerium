// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/brokerium/brokerium/internal/agentcaps"
	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/jmxexporter"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/store"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

const (
	testManagedDir   = "/var/lib/brokerium-agent/kafka"
	testArtifactsDir = "/opt/brokerium/artifacts"
)

var testJar = testArtifactsDir + "/jmx-exporter/1.7.0/jmx_prometheus_javaagent-1.7.0.jar"

// fakeAgent answers the commands of the exporter like an agent from 0.5.0.
type fakeAgent struct {
	cmds      []*agentv1.Command
	artifacts []*agentv1.InstalledArtifact
	fail      map[string]error
}

func (f *fakeAgent) send(_ context.Context, _ NodeArgs, cmd *agentv1.Command, _ time.Duration) (*agentv1.CommandResult, error) {
	f.cmds = append(f.cmds, cmd)
	kind := fmt.Sprintf("%T", cmd.GetAction())
	if err := f.fail[kind]; err != nil {
		return &agentv1.CommandResult{Error: err.Error()}, err
	}
	switch act := cmd.GetAction().(type) {
	case *agentv1.Command_InstallArtifact:
		a := act.InstallArtifact
		path := fmt.Sprintf("%s/%s/%s/jmx_prometheus_javaagent-%s.jar", testArtifactsDir, a.GetKind(), a.GetVersion(), a.GetVersion())
		f.artifacts = append(f.artifacts, &agentv1.InstalledArtifact{Kind: a.GetKind(), Version: a.GetVersion(), Path: path})
	case *agentv1.Command_RemoveArtifacts:
		f.artifacts = slices.DeleteFunc(f.artifacts, func(a *agentv1.InstalledArtifact) bool {
			return !slices.Contains(act.RemoveArtifacts.GetKeepVersions(), a.GetVersion())
		})
	}
	return &agentv1.CommandResult{Ok: true, Status: &agentv1.NodeStatus{Artifacts: f.artifacts,
		Paths: &agentv1.NodePaths{ManagedDir: testManagedDir, ArtifactsDir: testArtifactsDir}}}, nil
}

// commands names the commands the agent got.
func (f *fakeAgent) commands() []string {
	var out []string
	for _, c := range f.cmds {
		out = append(out, strings.TrimPrefix(fmt.Sprintf("%T", c.GetAction()), "*agentv1.Command_"))
	}
	return out
}

func exporterNode(t *testing.T, name, role string, id int32, status string) *store.Node {
	t.Helper()
	n, _ := agentNode(t)
	n.ID, n.Name, n.Role, n.KafkaNodeID, n.ClusterID, n.AdvertisedHost = "id-"+name, name, role, &id, ptr("c1"), name+".example.com"
	n.Status = json.RawMessage(status)
	return n
}

func ptr[T any](v T) *T { return &v }

func TestExporterNodes(t *testing.T) {
	t.Parallel()
	c1 := exporterNode(t, "c1", RoleController, 1, `{}`)
	b1 := exporterNode(t, "b1", RoleBroker, 101, `{}`)
	adoptedBroker := exporterNode(t, "b2", RoleBroker, 102, `{"adopted":true}`)
	free := exporterNode(t, "spare", "", 0, `{}`)
	free.KafkaNodeID = nil
	brokers := []kafka.Broker{{ID: 101}, {ID: 102}, {ID: 103}}
	tests := []struct {
		name     string
		provider string
		list     []*store.Node
		want     []string
		warnings []string
		err      string
	}{
		{"an agent cluster", store.ProviderAgent, []*store.Node{c1, b1, adoptedBroker, free}, []string{"c1", "b1"},
			[]string{"b2 keeps the configuration of its operator", "broker 103 does not run on a node of Brokerium"}, ""},
		{"a Docker cluster", store.ProviderDocker, []*store.Node{c1, b1}, []string{"c1", "b1"}, []string{"broker 102", "broker 103"}, ""},
		{"a cluster without agents", store.ProviderExternal, []*store.Node{b1}, nil, nil, "do not run brokerium-agent"},
		{"a Strimzi cluster", store.ProviderStrimzi, nil, nil, nil, "spec.kafka.metricsConfig"},
		{"only adopted nodes", store.ProviderAgent, []*store.Node{adoptedBroker}, nil, nil, "has no nodes that Brokerium runs"},
	}
	for _, tt := range tests {
		got, warnings, err := ExporterNodes(&store.Cluster{ID: "c1", Provider: tt.provider}, tt.list, brokers)
		if tt.err != "" {
			if err == nil || !strings.Contains(err.Error(), tt.err) {
				t.Errorf("%s: error %v, want %q", tt.name, err, tt.err)
			}
			continue
		}
		var names []string
		for _, n := range got {
			names = append(names, n.Name)
		}
		if err != nil || !slices.Equal(names, tt.want) || len(warnings) != len(tt.warnings) {
			t.Errorf("%s: nodes %v, warnings %q, %v; want %v with %q", tt.name, names, warnings, err, tt.want, tt.warnings)
			continue
		}
		for i, w := range tt.warnings {
			if !strings.Contains(warnings[i], w) {
				t.Errorf("%s: warning %q, want %q", tt.name, warnings[i], w)
			}
		}
	}
}

func TestCheckExporterPort(t *testing.T) {
	t.Parallel()
	docker := &store.Cluster{Provider: store.ProviderDocker, Settings: map[string]any{"portBase": 19500}}
	agent := &store.Cluster{Provider: store.ProviderAgent}
	list := []*store.Node{exporterNode(t, "b1", RoleBroker, 101, `{}`), exporterNode(t, "c1", RoleController, 1, `{}`)}
	tests := []struct {
		c    *store.Cluster
		port int
		err  string
	}{
		{agent, 9141, ""},
		{agent, 7071, ""},
		{agent, 0, "1 to 65535"},
		{agent, 70000, "1 to 65535"},
		{agent, 9092, "Kafka listeners"},
		{agent, 9093, "Kafka listeners"},
		{docker, 19601, "client listener of b1"},
		{docker, 19501, ""},
		{agent, 19601, ""},
	}
	for _, tt := range tests {
		err := CheckExporterPort(tt.c, list, tt.port)
		if (tt.err == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tt.err)) {
			t.Errorf("%s port %d: %v, want %q", tt.c.Provider, tt.port, err, tt.err)
		}
	}
}

func TestExporterTargets(t *testing.T) {
	t.Parallel()
	installed := func(versions ...string) string {
		var parts []string
		for _, v := range versions {
			parts = append(parts, fmt.Sprintf(`{"kind":"jmx-exporter","version":%q,"path":"/x/%s.jar"}`, v, v))
		}
		return `{"artifacts":[` + strings.Join(parts, ",") + `]}`
	}
	list := []*store.Node{
		exporterNode(t, "b1", RoleBroker, 101, installed("1.7.0")),
		exporterNode(t, "c1", RoleController, 1, installed("1.6.0", "1.7.0")),
		exporterNode(t, "b2", RoleBroker, 102, installed("1.6.0")),
		exporterNode(t, "b3", RoleBroker, 103, `{"artifacts":[]}`),
		exporterNode(t, "b4", RoleBroker, 104, `{"adopted":true,"artifacts":[{"kind":"jmx-exporter","version":"1.7.0"}]}`),
	}
	other := exporterNode(t, "x1", RoleBroker, 101, installed("1.7.0"))
	other.ClusterID = ptr("c2")
	list = append(list, other)
	e := &store.JMXExporter{ClusterID: "c1", Version: "1.7.0", Port: 9141, Bind: store.ExporterBindAll}

	got := ExporterTargets(&store.Cluster{ID: "c1", Provider: store.ProviderAgent}, list, e)
	want := []ExporterTarget{
		{Address: "b1.example.com:9141", Node: "b1", NodeID: "id-b1", Role: RoleBroker, KafkaNodeID: 101, Version: "1.7.0"},
		{Address: "b2.example.com:9141", Node: "b2", NodeID: "id-b2", Role: RoleBroker, KafkaNodeID: 102, Version: "1.6.0"},
		{Address: "c1.example.com:9141", Node: "c1", NodeID: "id-c1", Role: RoleController, KafkaNodeID: 1, Version: "1.7.0"},
	}
	if !slices.Equal(got, want) {
		t.Errorf("targets of an agent cluster:\n%+v\nwant\n%+v", got, want)
	}
	docker := ExporterTargets(&store.Cluster{ID: "c1", Provider: store.ProviderDocker}, list[:1], &store.JMXExporter{Version: "1.7.0", Port: 7071})
	if len(docker) != 1 || docker[0].Address != "b1:7071" {
		t.Errorf("targets of a Docker cluster: %+v, want the container b1:7071", docker)
	}
}

func TestInstallExporter(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	a := NodeArgs{Node: "id-b1", Name: "b1", Role: RoleBroker, NodeID: 101}

	fresh := &fakeAgent{}
	n := exporterNode(t, "b1", RoleBroker, 101, `{"artifacts":[]}`)
	jar, config, err := installExporter(ctx, fresh.send, "http://mirror:8090/kafka", a, n, "1.7.0", false)
	if err != nil || jar != testJar || config != testManagedDir+"/"+jmxexporter.File {
		t.Fatalf("installing on a node without the exporter: %q %q %v", jar, config, err)
	}
	if got := fresh.commands(); !slices.Equal(got, []string{"InstallArtifact", "WriteFiles"}) {
		t.Fatalf("commands %v", got)
	}
	install := fresh.cmds[0].GetInstallArtifact()
	if install.GetSha256() != JMXExporter.SHA256 || install.GetUrls()[0] != "http://mirror:8090/kafka/jmx-exporter/1.7.0/jmx_prometheus_javaagent-1.7.0.jar" {
		t.Errorf("InstallArtifact %v", install)
	}
	files := fresh.cmds[1].GetWriteFiles().GetFiles()
	if len(files) != 1 || files[0].GetName() != jmxexporter.File || string(files[0].GetPlain()) != string(jmxexporter.KRaft.Config()) {
		t.Errorf("WriteFiles %v", fresh.cmds[1].GetWriteFiles())
	}

	kept := &fakeAgent{}
	n.Status = json.RawMessage(`{"artifacts":[{"kind":"jmx-exporter","version":"1.6.0","path":"/opt/brokerium/artifacts/jmx-exporter/1.6.0/j.jar"}]}`)
	jar, _, err = installExporter(ctx, kept.send, "", a, n, "1.6.0", false)
	if err != nil || jar != "/opt/brokerium/artifacts/jmx-exporter/1.6.0/j.jar" || !slices.Equal(kept.commands(), []string{"WriteFiles"}) {
		t.Errorf("a node with the version of the cluster: %q %v, commands %v", jar, err, kept.commands())
	}
	again := &fakeAgent{}
	if _, _, err := installExporter(ctx, again.send, "", a, n, "1.6.0", true); err != nil ||
		!slices.Equal(again.commands(), []string{"InstallArtifact", "WriteFiles"}) {
		t.Errorf("installing again: %v, commands %v", err, again.commands())
	}

	down := &fakeAgent{fail: map[string]error{"*agentv1.Command_InstallArtifact": errors.New("agent: downloading jmx-exporter 1.7.0: checksum mismatch")}}
	if _, _, err := installExporter(ctx, down.send, "", a, n, "1.7.0", true); err == nil || !strings.Contains(err.Error(), "checksum mismatch") {
		t.Errorf("a failed download: %v", err)
	}
	old := exporterNode(t, "b1", RoleBroker, 101, `{}`)
	old.Capabilities = []string{}
	if _, _, err := installExporter(ctx, (&fakeAgent{}).send, "", a, old, "1.7.0", false); err == nil {
		t.Error("installing on an agent before 0.5.0 was accepted")
	}
}

func TestExporterOpts(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	a := NodeArgs{Node: "id-c1", Name: "c1", Role: RoleController, NodeID: 1}
	n := exporterNode(t, "c1", RoleController, 1, `{}`)
	if opts, detail, err := exporterOpts(ctx, (&fakeAgent{}).send, "", nil, a, n, "c1.example.com"); opts != "" || detail != nil || err != nil {
		t.Errorf("a cluster without an exporter: %q %v %v", opts, detail, err)
	}
	tests := []struct {
		bind, want string
	}{
		{store.ExporterBindAll, "-javaagent:" + testJar + "=0.0.0.0:9141:" + testManagedDir + "/jmx-exporter.yaml"},
		{store.ExporterBindNode, "-javaagent:" + testJar + "=c1.example.com:9141:" + testManagedDir + "/jmx-exporter.yaml"},
	}
	for _, tt := range tests {
		e := &store.JMXExporter{Version: "1.7.0", Port: 9141, Bind: tt.bind}
		opts, _, err := exporterOpts(ctx, (&fakeAgent{}).send, "", e, a, n, "c1.example.com")
		if err != nil || opts != tt.want {
			t.Errorf("bind %s: %q, %v; want %q", tt.bind, opts, err, tt.want)
		}
		if err := agentcfg.ValidateKafkaOpts(opts, testArtifactsDir, testManagedDir); err != nil {
			t.Errorf("bind %s: the agent refuses %q: %v", tt.bind, opts, err)
		}
	}
	old := exporterNode(t, "c1", RoleController, 1, `{}`)
	old.Capabilities = []string{agentcaps.Logging}
	opts, detail, err := exporterOpts(ctx, (&fakeAgent{}).send, "", &store.JMXExporter{Version: "1.7.0", Port: 9141}, a, old, "c1")
	if opts != "" || err != nil || !strings.Contains(fmt.Sprint(detail), "not installed") {
		t.Errorf("an agent before 0.5.0: %q %v %v, want no exporter and a note", opts, detail, err)
	}
	failing := &fakeAgent{fail: map[string]error{"*agentv1.Command_WriteFiles": errors.New("agent: disk full")}}
	if _, _, err := exporterOpts(ctx, failing.send, "", &store.JMXExporter{Version: "1.7.0", Port: 9141}, a, n, "c1"); err == nil ||
		!strings.Contains(err.Error(), "disk full") {
		t.Errorf("a failing agent: %v", err)
	}
}

func TestCleanExporter(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	a := NodeArgs{Node: "id-b1", Name: "b1"}
	n := exporterNode(t, "b1", RoleBroker, 101, `{}`)
	tests := []struct {
		keep     string
		commands []string
		left     []string
	}{
		{"", []string{"WriteFiles", "RemoveArtifacts"}, nil},
		{"1.7.0", []string{"RemoveArtifacts"}, []string{"1.7.0"}},
	}
	for _, tt := range tests {
		agent := &fakeAgent{artifacts: []*agentv1.InstalledArtifact{{Kind: "jmx-exporter", Version: "1.6.0"}, {Kind: "jmx-exporter", Version: "1.7.0"}}}
		if _, err := cleanExporter(ctx, agent.send, a, n, tt.keep); err != nil || !slices.Equal(agent.commands(), tt.commands) {
			t.Errorf("keep %q: %v, commands %v, want %v", tt.keep, err, agent.commands(), tt.commands)
		}
		var left []string
		for _, art := range agent.artifacts {
			left = append(left, art.GetVersion())
		}
		if !slices.Equal(left, tt.left) {
			t.Errorf("keep %q: versions left %v, want %v", tt.keep, left, tt.left)
		}
		if tt.keep == "" && !slices.Equal(agent.cmds[0].GetWriteFiles().GetRemove(), []string{jmxexporter.File}) {
			t.Errorf("keep %q: WriteFiles %v, want the configuration removed", tt.keep, agent.cmds[0].GetWriteFiles())
		}
	}
	old := exporterNode(t, "b1", RoleBroker, 101, `{}`)
	old.Capabilities = []string{}
	agent := &fakeAgent{}
	if out, err := cleanExporter(ctx, agent.send, a, old, ""); err != nil || !strings.HasPrefix(out, "skipped") || len(agent.cmds) != 0 {
		t.Errorf("an agent before 0.5.0: %q %v, commands %v", out, err, agent.commands())
	}
}

func TestExporterSteps(t *testing.T) {
	t.Parallel()
	c := &store.Cluster{ID: "c1", Provider: store.ProviderAgent}
	list := []*store.Node{exporterNode(t, "c1", RoleController, 1, `{}`), exporterNode(t, "b1", RoleBroker, 101, `{}`)}
	steps := InstallExporterSteps(c, list, "1.7.0")
	if len(steps) != 2 || steps[0].Kind != KindInstallExporter || steps[1].Name != "Install the JMX exporter 1.7.0 on b1" {
		t.Fatalf("install steps %+v", steps)
	}
	raw, _ := json.Marshal(steps[1].Args)
	var args installExporterArgs
	if err := json.Unmarshal(raw, &args); err != nil || args.Node != "id-b1" || args.Role != RoleBroker || args.NodeID != 101 || args.Exporter != "1.7.0" {
		t.Errorf("install args %s", raw)
	}
	for keep, name := range map[string]string{"": "Remove the JMX exporter and its configuration from the nodes",
		"1.7.0": "Remove other versions of the JMX exporter from the nodes"} {
		step := CleanExporterStep(c, list, keep)
		raw, _ := json.Marshal(step.Args)
		var clean cleanExporterArgs
		if err := json.Unmarshal(raw, &clean); err != nil || step.Kind != KindCleanExporter || step.Name != name || len(clean.Nodes) != 2 ||
			clean.Keep != keep {
			t.Errorf("clean step keeping %q: %+v %s", keep, step, raw)
		}
	}
}
