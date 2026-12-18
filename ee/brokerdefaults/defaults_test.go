// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package brokerdefaults

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/kafka"
)

func config(name, value string, source kmsg.ConfigSource, synonyms ...kmsg.DescribeConfigsResponseResourceConfigConfigSynonym) kmsg.DescribeConfigsResponseResourceConfig {
	c := kmsg.NewDescribeConfigsResponseResourceConfig()
	c.Name, c.Value, c.Source, c.ConfigSynonyms = name, &value, source, synonyms
	return c
}

func synonym(name, value string, source kmsg.ConfigSource) kmsg.DescribeConfigsResponseResourceConfigConfigSynonym {
	s := kmsg.NewDescribeConfigsResponseResourceConfigConfigSynonym()
	s.Name, s.Value, s.Source = name, &value, source
	return s
}

// TestEntries uses what Kafka answers: the default resource holds only the cluster-wide values,
// a broker lists every key with its synonyms.
func TestEntries(t *testing.T) {
	t.Parallel()
	password := config("sasl.jaas.config", "", kmsg.ConfigSourceDynamicDefaultBrokerConfig)
	password.IsSensitive, password.Value = true, nil
	d := &described{
		defaults: []kmsg.DescribeConfigsResponseResourceConfig{
			config("log.cleaner.backoff.ms", "20000", kmsg.ConfigSourceDynamicDefaultBrokerConfig),
			config("custom.plugin.key", "on", kmsg.ConfigSourceDynamicDefaultBrokerConfig),
			password,
		},
		broker: []kmsg.DescribeConfigsResponseResourceConfig{
			func() kmsg.DescribeConfigsResponseResourceConfig {
				c := config("log.dirs", "/var/lib/kafka", kmsg.ConfigSourceStaticBrokerConfig)
				c.ReadOnly = true
				return c
			}(),
			config("log.cleaner.backoff.ms", "20000", kmsg.ConfigSourceDynamicDefaultBrokerConfig,
				synonym("log.cleaner.backoff.ms", "20000", kmsg.ConfigSourceDynamicDefaultBrokerConfig),
				synonym("log.cleaner.backoff.ms", "15000", kmsg.ConfigSourceDefaultConfig)),
			config("num.io.threads", "16", kmsg.ConfigSourceDynamicBrokerConfig,
				synonym("num.io.threads", "16", kmsg.ConfigSourceDynamicBrokerConfig),
				synonym("num.io.threads", "12", kmsg.ConfigSourceStaticBrokerConfig),
				synonym("num.io.threads", "8", kmsg.ConfigSourceDefaultConfig)),
			config("message.max.bytes", "1048588", kmsg.ConfigSourceDefaultConfig),
			config("max.connections", "100", kmsg.ConfigSourceDynamicBrokerConfig,
				synonym("max.connections", "100", kmsg.ConfigSourceDynamicBrokerConfig)),
		},
	}
	want := []Entry{
		{Name: "custom.plugin.key", Value: "on", Source: "DYNAMIC_DEFAULT_BROKER_CONFIG"},
		{Name: "log.cleaner.backoff.ms", Value: "20000", Source: "DYNAMIC_DEFAULT_BROKER_CONFIG"},
		{Name: "max.connections", Source: "DEFAULT_CONFIG"},
		{Name: "message.max.bytes", Value: "1048588", Source: "DEFAULT_CONFIG"},
		{Name: "num.io.threads", Value: "12", Source: "STATIC_BROKER_CONFIG"},
		{Name: "sasl.jaas.config", Source: "DYNAMIC_DEFAULT_BROKER_CONFIG", Sensitive: true},
	}
	if got := d.entries(); !slices.Equal(got, want) {
		t.Fatalf("entries =\n%+v\nwant\n%+v", got, want)
	}
}

func TestCheckChange(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		change  Change
		wantErr string
	}{
		{"set", Change{Set: map[string]string{"log.cleaner.backoff.ms": "20000"}}, ""},
		{"delete", Change{Delete: []string{"log.cleaner.backoff.ms"}}, ""},
		{"set an empty value", Change{Set: map[string]string{"log.cleaner.backoff.ms": ""}}, ""},
		{"nothing", Change{}, "set or delete at least one key"},
		{"empty key", Change{Set: map[string]string{"": "1"}}, "is empty or has spaces"},
		{"spaces", Change{Delete: []string{" num.io.threads"}}, "is empty or has spaces"},
		{"set and deleted", Change{Set: map[string]string{"a": "1"}, Delete: []string{"a"}}, "a is both set and deleted"},
		{"deleted twice", Change{Delete: []string{"a", "a"}}, "a is deleted twice"},
	}
	for _, tt := range tests {
		err := tt.change.check()
		if tt.wantErr == "" {
			if err != nil {
				t.Errorf("%s: %v", tt.name, err)
			}
			continue
		}
		if !errors.Is(err, ErrBadChange) || !strings.Contains(err.Error(), tt.wantErr) {
			t.Errorf("%s: check = %v, want %q", tt.name, err, tt.wantErr)
		}
	}
}

type auditEntry struct {
	action string
	detail map[string]any
	err    error
}

type testAPI struct {
	t      *testing.T
	cl     *kafka.Client
	mux    *http.ServeMux
	audits []auditEntry
}

// newTestAPI serves the routes on an in-memory Kafka cluster, whose broker 0 lists broker.rack
// as read-only.
func newTestAPI(t *testing.T, brokers ...kafka.Broker) *testAPI {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	cl, err := kafka.NewClient(kafka.Profile{BootstrapServers: c.ListenAddrs()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	a := &testAPI{t: t, cl: cl, mux: http.NewServeMux()}
	view := &cluster.View{Snapshot: &kafka.Snapshot{Brokers: brokers}}
	h := &handlers{
		capable: func(http.ResponseWriter, *http.Request, string) (*kafka.Client, *cluster.View, bool) {
			return cl, view, true
		},
		audit: func(_ *http.Request, action, _, _ string, detail any, result error) {
			d, _ := detail.(map[string]any)
			a.audits = append(a.audits, auditEntry{action: action, detail: d, err: result})
		},
	}
	a.mux.HandleFunc("GET /api/v1/clusters/{id}/brokers/default/configs", h.get)
	a.mux.HandleFunc("PATCH /api/v1/clusters/{id}/brokers/default/configs", h.patch)
	return a
}

const path = "/api/v1/clusters/c1/brokers/default/configs"

func (a *testAPI) call(method string, body, out any) int {
	a.t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		a.t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	a.mux.ServeHTTP(rec, httptest.NewRequest(method, path, bytes.NewReader(raw)))
	if out != nil {
		if err := json.Unmarshal(rec.Body.Bytes(), out); err != nil {
			a.t.Fatalf("%s: decoding %s: %v", method, rec.Body, err)
		}
	}
	return rec.Code
}

// clusterValue returns the value of a key in the default broker resource.
func (a *testAPI) clusterValue(name string) (string, bool) {
	a.t.Helper()
	rcs, err := a.cl.Adm.DescribeBrokerConfigs(context.Background())
	if err != nil || len(rcs) != 1 {
		a.t.Fatalf("describing the default broker resource: %v", err)
	}
	for _, c := range rcs[0].Configs {
		if c.Key == name && c.Source != kmsg.ConfigSourceDefaultConfig && c.Value != nil {
			return *c.Value, true
		}
	}
	return "", false
}

type apiError struct {
	Error struct{ Code, Message string } `json:"error"`
}

func TestDefaultsAPI(t *testing.T) {
	t.Parallel()
	a := newTestAPI(t, kafka.Broker{ID: 3, Alive: true, Fenced: true}, kafka.Broker{ID: 0, Alive: true})

	var d Defaults
	if code := a.call("GET", nil, &d); code != http.StatusOK || d.Broker != 0 {
		t.Fatalf("GET = %d, broker %d", code, d.Broker)
	}
	names := map[string]Entry{}
	for _, e := range d.Configs {
		names[e.Name] = e
	}
	if _, listed := names["broker.rack"]; listed {
		t.Error("the read-only broker.rack is listed")
	}
	if e := names["log.cleaner.backoff.ms"]; e.Value != "3600000" || e.Source != "DEFAULT_CONFIG" {
		t.Errorf("log.cleaner.backoff.ms = %+v", e)
	}

	var res ChangeResult
	set := Change{Set: map[string]string{"log.cleaner.backoff.ms": "20000"}, DryRun: true}
	if code := a.call("PATCH", set, &res); code != http.StatusOK || !res.DryRun || len(res.Changes) != 1 ||
		res.Changes[0].From != nil || *res.Changes[0].To != "20000" || res.Changes[0].Unknown {
		t.Fatalf("dry run = %d %+v", code, res)
	}
	if _, set := a.clusterValue("log.cleaner.backoff.ms"); set || len(a.audits) != 0 {
		t.Fatalf("the dry run changed the cluster or was audited (%d entries)", len(a.audits))
	}
	set.DryRun = false
	if code := a.call("PATCH", set, &res); code != http.StatusOK || res.DryRun {
		t.Fatalf("PATCH = %d %+v", code, res)
	}
	if v, ok := a.clusterValue("log.cleaner.backoff.ms"); !ok || v != "20000" {
		t.Errorf("cluster-wide log.cleaner.backoff.ms = %q, %v", v, ok)
	}
	if len(a.audits) != 1 || a.audits[0].action != "broker.default-configs" || a.audits[0].err != nil {
		t.Errorf("audit entries = %+v", a.audits)
	}

	if code := a.call("PATCH", Change{Delete: []string{"log.cleaner.backoff.ms"}}, &res); code != http.StatusOK ||
		res.Changes[0].To != nil {
		t.Fatalf("deleting = %d %+v", code, res)
	}
	if _, set := a.clusterValue("log.cleaner.backoff.ms"); set {
		t.Error("log.cleaner.backoff.ms is still set")
	}

	secret := Change{Set: map[string]string{"custom.plugin.password": "s3cret"}}
	if code := a.call("PATCH", secret, &res); code != http.StatusOK || !res.Changes[0].Unknown || !res.Changes[0].Sensitive ||
		*res.Changes[0].To != "" {
		t.Errorf("a key the broker does not list = %d %+v", code, res)
	}
	if raw, _ := json.Marshal(a.audits[len(a.audits)-1].detail); strings.Contains(string(raw), "s3cret") {
		t.Errorf("the audit entry holds a secret: %s", raw)
	}

	var e apiError
	if code := a.call("PATCH", Change{Set: map[string]string{"broker.rack": "r2", "log.retention.ms": "1"}}, &e); code != http.StatusBadRequest ||
		e.Error.Code != "read_only_config" || !strings.Contains(e.Error.Message, "read-only keys: broker.rack;") {
		t.Errorf("a read-only key = %d %+v", code, e)
	}
	if _, set := a.clusterValue("log.retention.ms"); set {
		t.Error("a refused change set log.retention.ms")
	}
	if code := a.call("PATCH", Change{Set: map[string]string{"log.cleaner.backoff.ms": "soon"}, DryRun: true}, &e); code != http.StatusBadRequest ||
		e.Error.Code != "kafka_invalid" {
		t.Errorf("an invalid value = %d %+v", code, e)
	}
	if code := a.call("PATCH", Change{}, &e); code != http.StatusBadRequest || e.Error.Code != "bad_request" {
		t.Errorf("an empty change = %d %+v", code, e)
	}
}

func TestDefaultsWithoutLiveBroker(t *testing.T) {
	t.Parallel()
	a := newTestAPI(t, kafka.Broker{ID: 0, Alive: false})
	var e apiError
	for _, method := range []string{"GET", "PATCH"} {
		if code := a.call(method, Change{Delete: []string{"x"}}, &e); code != http.StatusConflict || e.Error.Code != "broker_offline" {
			t.Errorf("%s without a live broker = %d %+v", method, code, e)
		}
	}
}
