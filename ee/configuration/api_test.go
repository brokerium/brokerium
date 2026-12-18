// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package configuration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/brokerium/brokerium/internal/api"
	"github.com/brokerium/brokerium/internal/auth"
	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/edition"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/secrets"
	"github.com/brokerium/brokerium/internal/store"
)

type allowAll struct{}

func (allowAll) Allows(string) bool                  { return true }
func (allowAll) Info() *edition.LicenseInfo          { return nil }
func (allowAll) Clear(context.Context, string) error { return errors.New("not implemented") }
func (allowAll) Set(context.Context, string, string) (*edition.LicenseInfo, error) {
	return nil, errors.New("not implemented")
}

// routes registers the routes of the configuration without the license check of ee, which the
// operations engine repeats for apply-configuration.
type routes struct{ svc *Service }

func (r routes) Register(s *api.Server) {
	for _, route := range r.svc.Routes(s) {
		s.Route(route.Pattern, route.Role, route.Handler)
	}
}

// testAPI serves the configuration API for a kfake cluster, registered as an agent cluster of Kafka
// 4.3.1 without nodes, since kfake does not answer like a release of Kafka. It needs PostgreSQL in
// BROKERIUM_TEST_DATABASE_URL.
type testAPI struct {
	t       *testing.T
	handler http.Handler
	token   string
	base    string
	store   *store.Store
	engine  *ops.Engine
	cluster *store.Cluster
	adm     *kadm.Client
}

func newTestAPI(t *testing.T) *testAPI {
	t.Helper()
	url := os.Getenv("BROKERIUM_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set BROKERIUM_TEST_DATABASE_URL to a PostgreSQL database to run the API tests")
	}
	ctx := context.Background()
	st, err := store.Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	if err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	fake, err := kfake.NewCluster(kfake.NumBrokers(3))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(fake.Close)
	kc, err := kgo.NewClient(kgo.SeedBrokers(fake.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(kc.Close)

	key := make([]byte, 32)
	_, _ = rand.Read(key)
	box, err := secrets.New(key)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.DiscardHandler)
	clusters := cluster.New(st, box, log)
	engine := ops.New(st, clusters, nil, log)
	svc := &Service{Store: st, Clusters: clusters, Engine: engine}
	engine.Register(svc.OperationTypes(), svc.StepKinds())
	runCtx, stop := context.WithCancel(ctx)
	t.Cleanup(stop)
	go engine.Run(runCtx, 200*time.Millisecond)

	c := &store.Cluster{Name: "config-api-" + store.NewID(), Provider: store.ProviderAgent, BootstrapServers: fake.ListenAddrs(),
		Security: store.Security{Protocol: "PLAINTEXT"}, Settings: map[string]any{"kafkaVersion": "4.3.1"}}
	if err := st.CreateCluster(ctx, c); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.DeleteCluster(context.Background(), c.ID) })
	u := &store.User{Username: "config-api-" + store.NewID(), PasswordHash: "-", Role: store.RoleOperator}
	if err := st.CreateUser(ctx, u); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.DeleteUser(context.Background(), u.ID) })
	token, hash := auth.NewToken()
	if err := st.CreateSession(ctx, hash, u.ID, time.Now().Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	srv := &api.Server{Store: st, Clusters: clusters, Box: box, Log: log}
	return &testAPI{t: t, handler: srv.Handler(routes{svc: svc}), token: token, base: "/api/v1/clusters/" + c.ID + "/configuration",
		store: st, engine: engine, cluster: c, adm: kadm.NewClient(kc)}
}

func (a *testAPI) do(method, path string, body any, out any) (int, []byte) {
	a.t.Helper()
	var rd io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			a.t.Fatal(err)
		}
		rd = bytes.NewReader(raw)
	}
	req := httptest.NewRequest(method, path, rd)
	req.Header.Set("Authorization", "Bearer "+a.token)
	req.Header.Set(api.CSRFHeader, "1")
	rec := httptest.NewRecorder()
	a.handler.ServeHTTP(rec, req)
	if out != nil && rec.Code < 300 {
		if err := json.Unmarshal(rec.Body.Bytes(), out); err != nil {
			a.t.Fatalf("%s %s: %v: %s", method, path, err, rec.Body)
		}
	}
	return rec.Code, rec.Body.Bytes()
}

type errorBody struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
	Problems []Problem `json:"problems"`
}

func decodeError(t *testing.T, raw []byte) errorBody {
	t.Helper()
	var e errorBody
	if err := json.Unmarshal(raw, &e); err != nil {
		t.Fatalf("error body %s: %v", raw, err)
	}
	return e
}

// The tests replace the process-wide license manager and therefore do not run in parallel.

func TestConfigurationAPI(t *testing.T) {
	a := newTestAPI(t)
	edition.SetManager(allowAll{})
	t.Cleanup(func() { edition.SetManager(nil) })

	var view View
	if status, raw := a.do(http.MethodGet, a.base+"?fresh=1", nil, &view); status != http.StatusOK {
		t.Fatalf("GET: %d %s", status, raw)
	}
	if view.Release.Line != "4.3" || view.Static.Allowed || !strings.Contains(view.Static.Reason, "no nodes yet") || len(view.Brokers) != 3 {
		t.Errorf("release %+v, static %+v, %d brokers", view.Release, view.Static, len(view.Brokers))
	}
	var retention *KeyView
	for i := range view.Keys {
		if view.Keys[i].Name == "log.retention.ms" {
			retention = &view.Keys[i]
		}
	}
	if retention == nil || retention.Section != "storage" || retention.UpdateMode == "" || retention.Desired != nil {
		t.Fatalf("log.retention.ms = %+v", retention)
	}
	if view.DefaultLogging != (store.LogLimits{MaxAgeDays: 7, MaxFiles: 100}) || view.Desired.Logging != nil {
		t.Errorf("log limits: default %+v, desired %+v", view.DefaultLogging, view.Desired.Logging)
	}
	if status, raw := a.do(http.MethodPatch, a.base, map[string]any{"logging": map[string]int{"maxAgeDays": 3, "maxFiles": 24}}, nil); status != http.StatusBadRequest ||
		!hasProblem(decodeError(t, raw).Problems, "logging", "the agents of the nodes write them") {
		t.Errorf("log limits of a cluster without nodes: %d %s", status, raw)
	}
	if status, raw := a.do(http.MethodPatch, a.base, map[string]any{"logging": "a week", "dryRun": true}, nil); status != http.StatusBadRequest ||
		!strings.Contains(string(raw), "maxAgeDays") {
		t.Errorf("log limits that are not an object: %d %s", status, raw)
	}
	if status, raw := a.do(http.MethodPatch, a.base, map[string]any{"logging": map[string]int{"maxAgeDays": 7, "maxFiles": 100}, "dryRun": true},
		nil); status != http.StatusOK {
		t.Errorf("the default log limits: %d %s", status, raw)
	}

	refusals := []struct {
		name    string
		cluster map[string]string
		key     string
		message string
	}{
		{"a key Brokerium owns", map[string]string{"node.id": "1"}, "node.id", "is set by Brokerium"},
		{"an unknown key", map[string]string{"no.such.key": "1"}, "no.such.key", "is not a broker key of Kafka"},
		{"a static key without nodes", map[string]string{"num.partitions": "3"}, "num.partitions", "static, so it changes only in server.properties"},
		{"a value of the wrong type", map[string]string{"log.retention.ms": "a day"}, "log.retention.ms", "must be a whole number"},
	}
	for _, r := range refusals {
		status, raw := a.do(http.MethodPut, a.base, map[string]any{"cluster": r.cluster}, nil)
		e := decodeError(t, raw)
		if status != http.StatusBadRequest || e.Error.Code != "invalid_configuration" || !hasProblem(e.Problems, r.key, r.message) {
			t.Errorf("%s: %d %s, want 400 invalid_configuration with %q", r.name, status, raw, r.message)
		}
	}

	change := map[string]any{"cluster": map[string]string{"log.retention.ms": "86400000"}, "revision": 0}
	var preview PlanResponse
	if status, raw := a.do(http.MethodPut, a.base, withField(change, "dryRun", true), &preview); status != http.StatusOK {
		t.Fatalf("dry run: %d %s", status, raw)
	}
	if !preview.DryRun || preview.Operation != nil || !strings.Contains(preview.Plan.Summary, "1 dynamic change(s) without a restart") ||
		!kinds(preview.Steps, ops.KindHealthGate, KindSave, KindAlter, KindRefresh) {
		t.Errorf("dry run: %+v", preview)
	}
	if stored, err := a.store.GetKafkaConfiguration(context.Background(), a.cluster.ID); err != nil || stored.Revision != 0 {
		t.Errorf("the dry run saved the configuration: %+v, %v", stored, err)
	}

	var planned PlanResponse
	if status, raw := a.do(http.MethodPut, a.base, change, &planned); status != http.StatusCreated {
		t.Fatalf("PUT: %d %s", status, raw)
	}
	if planned.Operation == nil || planned.Operation.Type != TypeApply || planned.Operation.Status != store.OpPlanned {
		t.Fatalf("PUT planned %+v", planned.Operation)
	}
	a.confirm(planned.Operation.ID)
	if got := a.brokerValue("log.retention.ms"); got != "86400000" {
		t.Errorf("the brokers report log.retention.ms=%q after the change", got)
	}
	stored, err := a.store.GetKafkaConfiguration(context.Background(), a.cluster.ID)
	if err != nil || stored.Revision != 1 || stored.Cluster["log.retention.ms"] != "86400000" {
		t.Errorf("stored configuration %+v, %v", stored, err)
	}
	entries, err := a.store.ListAudit(context.Background(), a.cluster.ID, 20)
	if err != nil {
		t.Fatal(err)
	}
	actions := map[string]bool{}
	for _, e := range entries {
		actions[e.Action] = true
	}
	for _, action := range []string{"cluster.configuration.plan", "cluster.configuration", "broker.configs"} {
		if !actions[action] {
			t.Errorf("no audit entry %s in %v", action, actions)
		}
	}

	status, raw := a.do(http.MethodPut, a.base, change, nil)
	if e := decodeError(t, raw); status != http.StatusConflict || e.Error.Code != "configuration_changed" {
		t.Errorf("a change made from revision 0 over revision 1: %d %s", status, raw)
	}

	var removal PlanResponse
	patch := map[string]any{"cluster": map[string]any{"log.retention.ms": nil}, "dryRun": true}
	if status, raw := a.do(http.MethodPatch, a.base, patch, &removal); status != http.StatusOK {
		t.Fatalf("PATCH: %d %s", status, raw)
	}
	if !kinds(removal.Steps, ops.KindHealthGate, KindSave, KindAlter, KindRefresh) {
		t.Errorf("removal: %+v", removal)
	}

	var catalogView struct {
		Release Release           `json:"release"`
		Broker  []json.RawMessage `json:"broker"`
		Topic   []json.RawMessage `json:"topic"`
	}
	if status, raw := a.do(http.MethodGet, a.base+"/catalog", nil, &catalogView); status != http.StatusOK || len(catalogView.Broker) < 200 ||
		len(catalogView.Topic) < 20 {
		t.Errorf("catalog: %d, %d broker and %d topic keys: %s", status, len(catalogView.Broker), len(catalogView.Topic), raw[:min(len(raw), 200)])
	}

	edition.SetManager(nil)
	status, raw = a.do(http.MethodPut, a.base, withField(change, "dryRun", true), nil)
	if e := decodeError(t, raw); status != http.StatusForbidden || e.Error.Code != "license_required" {
		t.Errorf("without a license: %d %s", status, raw)
	}
}

func withField(m map[string]any, key string, value any) map[string]any {
	out := map[string]any{key: value}
	for k, v := range m {
		out[k] = v
	}
	return out
}

func kinds(steps []PlannedStep, want ...string) bool {
	if len(steps) != len(want) {
		return false
	}
	for i, s := range steps {
		if s.Kind != want[i] {
			return false
		}
	}
	return true
}

// confirm starts a planned operation and waits until it succeeds.
func (a *testAPI) confirm(id string) {
	a.t.Helper()
	ctx := context.Background()
	if _, err := a.engine.Confirm(ctx, id, ""); err != nil {
		a.t.Fatal(err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		op, err := a.store.GetOperation(ctx, id)
		if err != nil {
			a.t.Fatal(err)
		}
		switch op.Status {
		case store.OpSucceeded:
			return
		case store.OpFailed, store.OpCancelled:
			for _, s := range op.Steps {
				if s.Error != "" {
					a.t.Logf("step %s: %s", s.Name, s.Error)
				}
			}
			a.t.Fatalf("apply-configuration %s: %s", op.Status, op.Error)
		}
		if time.Now().After(deadline) {
			a.t.Fatalf("apply-configuration is still %s", op.Status)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// brokerValue is the value the first broker reports for a key.
func (a *testAPI) brokerValue(key string) string {
	a.t.Helper()
	rcs, err := a.adm.DescribeBrokerConfigs(context.Background(), 0)
	if err != nil {
		a.t.Fatal(err)
	}
	for _, rc := range rcs {
		for _, c := range rc.Configs {
			if c.Key == key {
				return c.MaybeValue()
			}
		}
	}
	return ""
}
