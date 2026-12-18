// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

//go:build e2e && enterprise

package e2e

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/brokerium/brokerium/internal/edition"
)

type configurationKey struct {
	Name         string            `json:"name"`
	Default      *string           `json:"default"`
	ReadOnly     bool              `json:"readOnly"`
	UpdateMode   string            `json:"updateMode"`
	Desired      *string           `json:"desired"`
	BrokerValues map[string]string `json:"brokerValues"`
	Brokerium    *struct {
		Value  string `json:"value"`
		Source string `json:"source"`
	} `json:"brokerium"`
}

type configurationView struct {
	Release struct {
		Version string `json:"version"`
		Line    string `json:"line"`
	} `json:"release"`
	Static struct {
		Allowed bool   `json:"allowed"`
		Reason  string `json:"reason"`
	} `json:"static"`
	Desired struct {
		Cluster map[string]string            `json:"cluster"`
		Brokers map[string]map[string]string `json:"brokers"`
	} `json:"desired"`
	Revision int64              `json:"revision"`
	Keys     []configurationKey `json:"keys"`
	Brokers  []struct {
		ID    int32 `json:"id"`
		Alive bool  `json:"alive"`
	} `json:"brokers"`
}

func (v configurationView) key(name string) configurationKey {
	for _, k := range v.Keys {
		if k.Name == name {
			return k
		}
	}
	return configurationKey{}
}

type configurationPlan struct {
	DryRun bool `json:"dryRun"`
	Plan   struct {
		Summary string `json:"summary"`
		Details struct {
			Changes []struct {
				Key    string `json:"key"`
				Broker *int32 `json:"broker"`
				To     string `json:"to"`
				Kind   string `json:"kind"`
			} `json:"changes"`
		} `json:"details"`
	} `json:"plan"`
	Steps []struct {
		Name string `json:"name"`
		Kind string `json:"kind"`
	} `json:"steps"`
	Operation *operation `json:"operation"`
}

func (p configurationPlan) kinds() []string {
	out := make([]string, 0, len(p.Steps))
	for _, s := range p.Steps {
		out = append(out, s.Kind)
	}
	return out
}

// hasConfigurationProblem reports whether an answer 400 invalid_configuration names a problem of
// key with text in its message.
func hasConfigurationProblem(raw []byte, key, text string) bool {
	var body struct {
		Problems []struct {
			Key     string `json:"key"`
			Message string `json:"message"`
		} `json:"problems"`
	}
	_ = json.Unmarshal(raw, &body)
	for _, p := range body.Problems {
		if p.Key == key && strings.Contains(p.Message, text) {
			return true
		}
	}
	return false
}

// applyConfiguration changes the configuration of a cluster, confirms the planned
// apply-configuration and waits until it succeeds.
func applyConfiguration(c *client, method, path string, body map[string]any, timeout time.Duration) configurationPlan {
	c.t.Helper()
	var planned configurationPlan
	c.must(http.StatusCreated, method, path, body, &planned)
	if planned.Operation == nil || planned.Operation.Type != "apply-configuration" || planned.Operation.Status != "planned" {
		c.t.Fatalf("%s %s planned %+v", method, path, planned.Operation)
	}
	c.t.Logf("apply-configuration: %s", planned.Plan.Summary)
	c.must(http.StatusOK, "POST", "/api/v1/operations/"+planned.Operation.ID+"/confirm", map[string]string{}, nil)
	c.wait(planned.Operation.ID, timeout)
	return planned
}

// brokerConfig returns the value and the source that a broker reports for a key.
func brokerConfig(c *client, clusterID string, broker int32, key string) (value, source string) {
	c.t.Helper()
	var configs clusterDefaults
	c.must(http.StatusOK, "GET", fmt.Sprintf("/api/v1/clusters/%s/brokers/%d/configs", clusterID, broker), nil, &configs)
	return configs.lookup(key)
}

// TestEnterpriseConfiguration covers the Kafka configuration of Brokerium Enterprise (ADR 0025)
// on the lab cluster alpha, whose brokers do not run brokerium-agent: the server refuses it
// without a license; with a key that covers configuration it shows every broker key of the release
// of alpha, refuses keys Brokerium owns, unknown keys, static keys and the heap, and values that
// Kafka refuses while the change is planned, and applies a dynamic key for the whole cluster and
// for one broker, which the brokers then report. With BROKERIUM_E2E_HEAVY=1 it also changes a
// static key and the heap of the brokers of a Docker cluster, which restarts its nodes one at a
// time. Run it against a server built with -tags enterprise,licensetest:
//
//	go test -tags e2e,enterprise -run TestEnterpriseConfiguration ./test/e2e
func TestEnterpriseConfiguration(t *testing.T) {
	c := newClient(t)
	withoutLicense(t, c)
	alpha := c.clusterID("alpha")
	path := "/api/v1/clusters/" + alpha + "/configuration"
	const key = "log.cleaner.backoff.ms"

	tools := []struct {
		method, path string
		body         any
	}{
		{"GET", path, nil},
		{"GET", path + "/catalog", nil},
		{"PATCH", path, map[string]any{"cluster": map[string]string{key: "16000"}, "dryRun": true}},
	}
	refused := func(when string) {
		t.Helper()
		for _, tool := range tools {
			if status, raw := c.send(tool.method, tool.path, tool.body); status != http.StatusForbidden || errorCode(raw) != "license_required" {
				t.Errorf("%s: %s %s = %d %s, want 403 license_required", when, tool.method, tool.path, status, raw)
			}
		}
	}
	refused("without a license")
	if status, raw := c.send("PUT", "/api/v1/license", map[string]string{"key": signLicense(t, testSigningKey(t), edition.Configuration)}); status != http.StatusOK {
		t.Fatalf("adding a key of the test key: %d %s; is the server built with -tags enterprise,licensetest?", status, raw)
	}
	t.Cleanup(func() { c.do("DELETE", "/api/v1/license", nil, nil) })

	load := func() configurationView {
		t.Helper()
		var v configurationView
		c.must(http.StatusOK, "GET", path+"?fresh=1", nil, &v)
		return v
	}
	// unset applies an empty configuration, which removes the dynamic values the scenario set.
	unset := func() {
		t.Helper()
		v := load()
		if len(v.Desired.Cluster) == 0 && len(v.Desired.Brokers) == 0 {
			return
		}
		applyConfiguration(c, "PUT", path, map[string]any{"cluster": map[string]string{}, "brokers": map[string]any{},
			"revision": v.Revision}, 2*time.Minute)
	}
	unset()
	restored := false
	t.Cleanup(func() {
		if !restored {
			unset()
		}
	})

	view := load()
	if view.Release.Line == "" || view.Static.Allowed || !strings.Contains(view.Static.Reason, "brokerium-agent") || len(view.Brokers) != 3 {
		t.Fatalf("configuration of alpha: release %+v, static %+v, %d brokers", view.Release, view.Static, len(view.Brokers))
	}
	backoff := view.key(key)
	if backoff.Default == nil || *backoff.Default != "15000" || backoff.UpdateMode != "cluster-wide" || backoff.ReadOnly || backoff.Desired != nil {
		t.Errorf("%s = %+v", key, backoff)
	}
	if k := view.key("auto.create.topics.enable"); !k.ReadOnly || k.UpdateMode != "read-only" {
		t.Errorf("auto.create.topics.enable = %+v, want a static key", k)
	}
	var catalog struct {
		Broker []json.RawMessage `json:"broker"`
		Topic  []json.RawMessage `json:"topic"`
	}
	c.must(http.StatusOK, "GET", path+"/catalog", nil, &catalog)
	if len(catalog.Broker) != len(view.Keys) || len(catalog.Topic) == 0 {
		t.Errorf("the catalog has %d broker and %d topic keys; the configuration %d keys", len(catalog.Broker), len(catalog.Topic), len(view.Keys))
	}

	refusals := []struct {
		name string
		body map[string]any
		key  string
		text string
	}{
		{"a key Brokerium owns", map[string]any{"cluster": map[string]string{"log.dirs": "/tmp/kafka"}}, "log.dirs", "is set by Brokerium"},
		{"an unknown key", map[string]any{"cluster": map[string]string{"no.such.key": "1"}}, "no.such.key", "is not a broker key of Kafka"},
		{"a static key without agents", map[string]any{"cluster": map[string]string{"auto.create.topics.enable": "true"}},
			"auto.create.topics.enable", "do not run brokerium-agent"},
		{"the heap without agents", map[string]any{"brokerHeap": "-Xms1g -Xmx1g"}, "brokerHeap", "do not run brokerium-agent"},
	}
	for _, r := range refusals {
		r.body["dryRun"] = true
		if status, raw := c.send("PATCH", path, r.body); status != http.StatusBadRequest || errorCode(raw) != "invalid_configuration" ||
			!hasConfigurationProblem(raw, r.key, r.text) {
			t.Errorf("%s: %d %s, want 400 invalid_configuration with %q", r.name, status, raw, r.text)
		}
	}
	// The catalog has no list of the values of compression.type; Kafka checks it while planning.
	if status, raw := c.send("PATCH", path, map[string]any{"cluster": map[string]string{"compression.type": "fast"}, "dryRun": true}); status != http.StatusBadRequest ||
		errorCode(raw) != "plan_failed" || !strings.Contains(string(raw), "the brokers refuse the change") {
		t.Errorf("a value Kafka refuses: %d %s, want 400 plan_failed", status, raw)
	}

	// The broker with the highest id gets a value of its own, the others the value of the cluster.
	ids := make([]int32, 0, len(view.Brokers))
	for _, b := range view.Brokers {
		ids = append(ids, b.ID)
	}
	slices.Sort(ids)
	own := ids[len(ids)-1]
	change := map[string]any{"cluster": map[string]string{key: "16000"},
		"brokers": map[string]any{strconv.Itoa(int(own)): map[string]string{key: "17000"}}, "revision": view.Revision}
	var preview configurationPlan
	dryRun := map[string]any{"dryRun": true}
	for k, v := range change {
		dryRun[k] = v
	}
	c.must(http.StatusOK, "PATCH", path, dryRun, &preview)
	wantKinds := []string{"health-gate", "configuration-save", "configuration-alter", "configuration-alter", "configuration-refresh"}
	if !preview.DryRun || preview.Operation != nil || !slices.Equal(preview.kinds(), wantKinds) || len(preview.Plan.Details.Changes) != 2 {
		t.Fatalf("dry run: %+v", preview)
	}
	for _, ch := range preview.Plan.Details.Changes {
		if ch.Key != key || ch.Kind != "dynamic" || (ch.Broker == nil) != (ch.To == "16000") {
			t.Errorf("planned change %+v", ch)
		}
	}
	if _, source := brokerConfig(c, alpha, own, key); strings.HasPrefix(source, "DYNAMIC") {
		t.Errorf("the dry run set %s: broker %d reports the source %s", key, own, source)
	}

	planned := applyConfiguration(c, "PATCH", path, change, 2*time.Minute)
	if !slices.Equal(planned.kinds(), wantKinds) {
		t.Errorf("steps %v, want %v", planned.kinds(), wantKinds)
	}
	for _, id := range ids {
		want, wantSource := "16000", "DYNAMIC_DEFAULT_BROKER_CONFIG"
		if id == own {
			want, wantSource = "17000", "DYNAMIC_BROKER_CONFIG"
		}
		if value, source := brokerConfig(c, alpha, id, key); value != want || source != wantSource {
			t.Errorf("broker %d reports %s = %q from %s, want %q from %s", id, key, value, source, want, wantSource)
		}
	}
	applied := load()
	if k := applied.key(key); k.Desired == nil || *k.Desired != "16000" || k.BrokerValues[strconv.Itoa(int(own))] != "17000" ||
		applied.Revision != view.Revision+1 {
		t.Errorf("configuration after the change: revision %d, %s = %+v", applied.Revision, key, k)
	}
	if status, raw := c.send("PATCH", path, dryRun); status != http.StatusConflict || errorCode(raw) != "configuration_changed" {
		t.Errorf("a change made from revision %d over revision %d: %d %s, want 409 configuration_changed", view.Revision,
			applied.Revision, status, raw)
	}

	// Without the values the brokers use the default of Kafka again.
	applyConfiguration(c, "PUT", path, map[string]any{"cluster": map[string]string{}, "brokers": map[string]any{},
		"revision": applied.Revision}, 2*time.Minute)
	restored = true
	for _, id := range ids {
		if value, source := brokerConfig(c, alpha, id, key); value != "15000" || source != "DEFAULT_CONFIG" {
			t.Errorf("broker %d reports %s = %q from %s after the removal, want the default 15000", id, key, value, source)
		}
	}

	var audit struct {
		Entries []struct {
			Action string `json:"action"`
			Result string `json:"result"`
		} `json:"entries"`
	}
	c.must(http.StatusOK, "GET", "/api/v1/audit?clusterId="+alpha+"&limit=100", nil, &audit)
	seen := map[string]int{}
	for _, e := range audit.Entries {
		if e.Result == "ok" {
			seen[e.Action]++
		}
	}
	if seen["cluster.configuration.plan"] < 2 || seen["cluster.configuration"] < 2 || seen["broker.configs"] < 4 {
		t.Errorf("audit entries %v", seen)
	}

	t.Run("a static key and the heap of a Docker cluster", func(t *testing.T) {
		heavy(t)
		c := newClient(t)
		name := uniqueName("e2e-config-")
		id := dockerCluster(t, c, name, map[string]any{"controllers": 1, "brokers": 2, "version": labKafkaVersion,
			"racks": []string{"r1", "r2"}})
		waitView(t, c, id, 2*time.Minute, "a healthy cluster", healthy)
		path := "/api/v1/clusters/" + id + "/configuration"
		var view configurationView
		c.must(http.StatusOK, "GET", path+"?fresh=1", nil, &view)
		if !view.Static.Allowed {
			t.Fatalf("static keys cannot change on a Docker cluster: %s", view.Static.Reason)
		}
		partitions := view.key("num.partitions")
		if !partitions.ReadOnly || partitions.Brokerium == nil || partitions.Brokerium.Value != "6" || partitions.Brokerium.Source != "lab" {
			t.Errorf("num.partitions = %+v, want the static value 6 of the lab", partitions)
		}
		if rf := view.key("default.replication.factor"); rf.Brokerium == nil || rf.Brokerium.Value != "2" || rf.Brokerium.Source != "reliability" {
			t.Errorf("default.replication.factor = %+v, want 2 of the reliability defaults for two brokers", rf)
		}

		planned := applyConfiguration(c, "PATCH", path, map[string]any{"cluster": map[string]string{"num.partitions": "3"},
			"brokerHeap": "-Xms640m -Xmx640m", "revision": view.Revision}, 6*time.Minute)
		var changes []string
		for _, ch := range planned.Plan.Details.Changes {
			changes = append(changes, ch.Kind+" "+ch.Key)
		}
		if !slices.Equal(changes, []string{"static num.partitions", "heap brokerHeap"}) {
			t.Errorf("planned changes %v", changes)
		}
		var restarted []string
		for i, s := range planned.Steps {
			if s.Kind != "node-restart" {
				continue
			}
			restarted = append(restarted, s.Name)
			if i == 0 || planned.Steps[i-1].Kind != "health-gate" {
				t.Errorf("step %q does not follow a health gate", s.Name)
			}
		}
		if len(restarted) != 3 || !strings.Contains(restarted[0], name+"-c") {
			t.Errorf("restarts %v, want the controller and then each broker once", restarted)
		}
		for _, b := range view.Brokers {
			if value, source := brokerConfig(c, id, b.ID, "num.partitions"); value != "3" || source != "STATIC_BROKER_CONFIG" {
				t.Errorf("broker %d reports num.partitions = %q from %s, want 3 from server.properties", b.ID, value, source)
			}
		}
		for node, heap := range map[string]string{name + "-b101": "-Xmx640m", name + "-b102": "-Xmx640m", name + "-c1": "-Xmx384m"} {
			if out, err := exec.Command("docker", "exec", node, "ps", "-ef").Output(); err != nil || !strings.Contains(string(out), heap) {
				t.Errorf("%s does not run Kafka with %s: %v\n%s", node, heap, err, out)
			}
		}
	})

	c.must(http.StatusNoContent, "DELETE", "/api/v1/license", nil, nil)
	refused("after removing the license")
}
