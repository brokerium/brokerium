// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package monitoring

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/brokerium/brokerium/internal/agentcaps"
	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/config"
	"github.com/brokerium/brokerium/internal/edition"
	"github.com/brokerium/brokerium/internal/kafka"
	kafkanodes "github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// exporterStatus is the status of an agent with the exporter installed.
const exporterStatus = `{"artifacts":[{"kind":"jmx-exporter","version":"1.7.0","path":"/opt/brokerium/artifacts/jmx-exporter/1.7.0/x.jar"}]}`

// agentCluster is a cluster of brokerium-agent with a controller and two brokers.
func agentCluster(status string) (*cluster.View, []*store.Node) {
	c := &store.Cluster{ID: "c-agent", Name: "payments", Provider: store.ProviderAgent, Settings: map[string]any{}}
	node := func(name, role string, id int32) *store.Node {
		return &store.Node{ID: "n-" + name, Name: name, ClusterID: &c.ID, Role: role, KafkaNodeID: &id, AdvertisedHost: name + ".example.com",
			AgentVersion: "0.5.0", Capabilities: agentcaps.All(), Status: json.RawMessage(status)}
	}
	list := []*store.Node{node("kafka-b101", "broker", 101), node("kafka-b102", "broker", 102), node("kafka-c1", "controller", 1)}
	v := &cluster.View{Cluster: c, UpdatedAt: time.Date(2026, 11, 20, 12, 0, 0, 0, time.UTC),
		Snapshot: &kafka.Snapshot{Brokers: []kafka.Broker{{ID: 101, Host: "kafka-b101.example.com", Alive: true},
			{ID: 102, Host: "kafka-b102.example.com", Alive: true}}},
		Health:       cluster.Health{Status: cluster.HealthOK, QuorumLeader: 1},
		Capabilities: cluster.Capabilities{RestartNodes: true}}
	return v, list
}

func kinds(steps []ops.StepSpec) []string {
	out := make([]string, 0, len(steps))
	for _, s := range steps {
		out = append(out, s.Kind)
	}
	return out
}

func newExporterService(t *testing.T, cfg config.Server, status string) (*Service, *fakeStore, *cluster.View) {
	t.Helper()
	v, list := agentCluster(status)
	alpha := alphaView()
	st := newFakeStore(v.Cluster, alpha.Cluster)
	st.nodes = list
	svc := newTestService(t, cfg, st, &fakeClusters{views: map[string]*cluster.View{v.Cluster.ID: v, alpha.Cluster.ID: alpha}})
	return svc, st, v
}

func TestPlanInstallExporter(t *testing.T) {
	t.Parallel()
	svc, st, v := newExporterService(t, config.Server{}, `{}`)
	ctx := context.Background()
	p := &ops.Planner{Cluster: v.Cluster, View: v}
	planned, err := svc.planInstall(ctx, p, json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	restart := []string{ops.KindHealthGate, kafkanodes.KindRestart, ops.KindHealthGate, kafkanodes.KindRestart, ops.KindHealthGate,
		kafkanodes.KindRestart, ops.KindHealthGate, ops.KindElectPreferred, kafkanodes.KindSyncBootstrap}
	want := append([]string{kafkanodes.KindInstallExporter, kafkanodes.KindInstallExporter, kafkanodes.KindInstallExporter, KindSaveExporter},
		restart...)
	want = append(want, kafkanodes.KindCleanExporter)
	if got := kinds(planned.Steps); !slices.Equal(got, want) {
		t.Fatalf("steps %v\nwant %v", got, want)
	}
	if planned.Steps[4].Name != "Restart kafka-c1" && planned.Steps[5].Name != "Restart kafka-c1" {
		t.Errorf("the controller does not restart first: %q, %q", planned.Steps[4].Name, planned.Steps[5].Name)
	}
	save, _ := json.Marshal(planned.Steps[3].Args)
	if string(save) != `{"version":"1.7.0","port":9141,"bind":"all"}` {
		t.Errorf("save step %s", save)
	}
	targets, _ := planned.Doc.Details["targets"].([]string)
	if !slices.Equal(targets, []string{"kafka-b101.example.com:9141", "kafka-b102.example.com:9141", "kafka-c1.example.com:9141"}) ||
		!strings.Contains(planned.Doc.Summary, "on 3 node(s), listening on port 9141") {
		t.Errorf("plan %q, targets %v", planned.Doc.Summary, targets)
	}

	st.exporters[v.Cluster.ID] = &store.JMXExporter{ClusterID: v.Cluster.ID, Version: "1.7.0", Port: 9141, Bind: "all"}
	again, err := svc.planInstall(ctx, p, json.RawMessage(`{"port":7071,"bind":"node"}`))
	if err != nil {
		t.Fatal(err)
	}
	warnings := strings.Join(again.Doc.Warnings, "\n")
	if !strings.Contains(again.Doc.Summary, "again") || !strings.Contains(warnings, "from port 9141 to port 7071") ||
		!strings.Contains(warnings, "only on the address each node advertises") {
		t.Errorf("installing again: %q, warnings %q", again.Doc.Summary, again.Doc.Warnings)
	}

	refusals := []struct {
		name, params string
		edit         func(*store.Cluster, []*store.Node)
		want         string
	}{
		{"an unknown bind", `{"bind":"public"}`, nil, "bind must be all or node"},
		{"an unknown parameter", `{"ports":9141}`, nil, "invalid parameters"},
		{"the client port", `{"port":9092}`, nil, "Kafka listeners"},
		{"an agent before 0.5.0", `{}`, func(_ *store.Cluster, list []*store.Node) {
			list[1].Capabilities, list[1].AgentVersion = []string{}, "0.4.0"
		}, "kafka-b102 runs brokerium-agent 0.4.0"},
		{"a cluster without agents", `{}`, func(c *store.Cluster, _ []*store.Node) { c.Provider = store.ProviderExternal }, "do not run brokerium-agent"},
	}
	for _, tt := range refusals {
		svc, _, v := newExporterService(t, config.Server{}, `{}`)
		if tt.edit != nil {
			list, _ := svc.store.ListNodes(ctx, v.Cluster.ID)
			tt.edit(v.Cluster, list)
		}
		_, err := svc.planInstall(ctx, &ops.Planner{Cluster: v.Cluster, View: v}, json.RawMessage(tt.params))
		if err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: %v, want %q", tt.name, err, tt.want)
		}
	}
}

func TestPlanRemoveExporter(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	svc, st, v := newExporterService(t, config.Server{}, `{}`)
	p := &ops.Planner{Cluster: v.Cluster, View: v}
	if _, err := svc.planRemove(ctx, p, nil); err == nil || !strings.Contains(err.Error(), "no JMX exporter that Brokerium installed") {
		t.Errorf("removing from a cluster without an exporter: %v", err)
	}
	for name, setup := range map[string]func(){
		"a stored exporter":                        func() { st.exporters[v.Cluster.ID] = &store.JMXExporter{ClusterID: v.Cluster.ID, Port: 9141} },
		"artifacts left by an interrupted removal": func() { delete(st.exporters, v.Cluster.ID); st.nodes[0].Status = []byte(exporterStatus) },
	} {
		setup()
		planned, err := svc.planRemove(ctx, p, json.RawMessage(`{}`))
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		got := kinds(planned.Steps)
		if got[0] != KindSaveExporter || got[len(got)-1] != kafkanodes.KindCleanExporter || slices.Index(got, kafkanodes.KindRestart) < 0 {
			t.Errorf("%s: steps %v", name, got)
		}
		if raw, _ := json.Marshal(planned.Steps[0].Args); string(raw) != `{"remove":true}` {
			t.Errorf("%s: the first step saves %s", name, raw)
		}
		if raw, _ := json.Marshal(planned.Steps[len(planned.Steps)-1].Args); strings.Contains(string(raw), `"keep"`) {
			t.Errorf("%s: the cleaning keeps a version: %s", name, raw)
		}
	}
}

func TestSaveExporterStep(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	svc, st, v := newExporterService(t, config.Server{}, `{}`)
	x := &ops.Exec{Op: &store.Operation{ID: "op-1", CreatedBy: "alice"}, Cluster: v.Cluster}
	if _, err := svc.stepSave(ctx, x, json.RawMessage(`{"version":"1.7.0","port":7071,"bind":"node"}`)); err != nil {
		t.Fatal(err)
	}
	e := st.exporters[v.Cluster.ID]
	if e == nil || e.Port != 7071 || e.Bind != "node" || e.Version != "1.7.0" || e.UpdatedBy != "alice" {
		t.Fatalf("stored exporter %+v", e)
	}
	if _, err := svc.stepSave(ctx, x, json.RawMessage(`{"remove":true}`)); err != nil {
		t.Fatal(err)
	}
	if _, ok := st.exporters[v.Cluster.ID]; ok {
		t.Error("the exporter is still stored after the removal")
	}
	if len(st.audits) != 2 || st.audits[0].Action != "cluster.jmx-exporter.install" || st.audits[1].Action != "cluster.jmx-exporter.remove" ||
		st.audits[0].Actor != "alice" || !strings.Contains(string(st.audits[0].Detail), `"port":7071`) {
		t.Errorf("audit %+v", st.audits)
	}
}

func TestServiceDiscovery(t *testing.T) {
	t.Cleanup(func() { edition.SetManager(nil) })
	edition.SetManager(fakeManager{allowed: true})
	svc, st, v := newExporterService(t, config.Server{MetricsToken: "secret"}, exporterStatus)
	get := func(auth string) (int, []TargetGroup) {
		req := httptest.NewRequest(http.MethodGet, "/metrics/targets", nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		rec := httptest.NewRecorder()
		svc.serveTargets(rec, req)
		var groups []TargetGroup
		if rec.Code == http.StatusOK {
			if err := json.Unmarshal(rec.Body.Bytes(), &groups); err != nil {
				t.Fatalf("decoding %s: %v", rec.Body, err)
			}
		}
		return rec.Code, groups
	}
	if code, _ := get("Bearer wrong"); code != http.StatusUnauthorized {
		t.Errorf("a wrong token: %d", code)
	}
	if code, groups := get("Bearer secret"); code != http.StatusOK || groups == nil || len(groups) != 0 {
		t.Errorf("without exporters: %d %v, want an empty list", code, groups)
	}
	st.exporters[v.Cluster.ID] = &store.JMXExporter{ClusterID: v.Cluster.ID, Version: "1.7.0", Port: 9141, Bind: "all"}
	st.nodes[1].Status = []byte(`{"artifacts":[]}`)
	other := &store.Node{ID: "n-x", Name: "x", ClusterID: ptr("c-alpha"), Role: "broker", KafkaNodeID: ptr(int32(101)),
		Status: []byte(exporterStatus)}
	st.nodes = append(st.nodes, other)
	code, groups := get("Bearer secret")
	if code != http.StatusOK || len(groups) != 2 {
		t.Fatalf("targets %d %+v", code, groups)
	}
	want := TargetGroup{Targets: []string{"kafka-b101.example.com:9141"}, Labels: map[string]string{LabelClusterID: "c-agent",
		LabelCluster: "payments", LabelNode: "kafka-b101", LabelRole: "broker", LabelKafkaNodeID: "101"}}
	if fmt.Sprint(groups[0]) != fmt.Sprint(want) || groups[1].Targets[0] != "kafka-c1.example.com:9141" || groups[1].Labels[LabelRole] != "controller" {
		t.Errorf("targets %+v, want %+v and the controller; kafka-b102 has no exporter and alpha none of Brokerium", groups, want)
	}
	edition.SetManager(fakeManager{allowed: false})
	if code, _ := get("Bearer secret"); code != http.StatusForbidden {
		t.Errorf("without a license: %d", code)
	}
}

func TestSelectorFollowsTheExporter(t *testing.T) {
	t.Parallel()
	svc, st, v := newExporterService(t, config.Server{}, exporterStatus)
	h := &handlers{svc: svc, audit: func(*http.Request, string, string, string, any, error) {}}
	get := func() ClusterMonitoring {
		t.Helper()
		m, err := h.clusterMonitoring(context.Background(), v.Cluster.ID)
		if err != nil {
			t.Fatal(err)
		}
		return *m
	}
	m := get()
	if m.Selector.Installed || m.Exporter == nil || m.Exporter.Installed || m.Exporter.Latest != "1.7.0" || m.Exporter.Unavailable != "" ||
		!strings.Contains(m.Selector.Default, `kafka-b101\\.example\\.com:9141`) {
		t.Errorf("without an exporter of Brokerium: selector %+v, exporter %+v", m.Selector, m.Exporter)
	}
	st.exporters[v.Cluster.ID] = &store.JMXExporter{ClusterID: v.Cluster.ID, Version: "1.7.0", Port: 7071, Bind: "all", UpdatedBy: "alice"}
	st.monitoring[v.Cluster.ID] = &store.ClusterMonitoring{ClusterID: v.Cluster.ID, ExporterPort: 8080}
	m = get()
	wantDefault := `instance=~"kafka-b101\\.example\\.com:7071|kafka-b102\\.example\\.com:7071|kafka-c1\\.example\\.com:7071"`
	if !m.Selector.Installed || m.Selector.ExporterPort != 7071 || m.Selector.Default != wantDefault || m.Selector.Effective != wantDefault {
		t.Errorf("selector %+v, want %s", m.Selector, wantDefault)
	}
	if !m.Exporter.Installed || m.Exporter.Port != 7071 || len(m.Exporter.Targets) != 3 || m.Exporter.UpdatedBy != "alice" {
		t.Errorf("exporter %+v", m.Exporter)
	}
	tg, _, err := svc.targetOf(context.Background(), v.Cluster.ID)
	if err != nil || tg.nodes.instanceName("kafka-c1.example.com:7071") != "controller 1" {
		t.Errorf("the controller is named %q, %v", tg.nodes.instanceName("kafka-c1.example.com:7071"), err)
	}
	alpha, err := h.clusterMonitoring(context.Background(), "c-alpha")
	if err != nil || alpha.Exporter == nil || !strings.Contains(alpha.Exporter.Unavailable, "do not run brokerium-agent") {
		t.Errorf("a cluster without agents: %+v, %v", alpha.Exporter, err)
	}
}

func ptr[T any](v T) *T { return &v }
