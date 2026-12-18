// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

//go:build e2e && enterprise

package e2e

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/brokerium/brokerium/internal/edition"
)

type offsetReset struct {
	Offsets []struct {
		Topic     string `json:"topic"`
		Partition int32  `json:"partition"`
		From      int64  `json:"from"`
		To        int64  `json:"to"`
		LagAfter  int64  `json:"lagAfter"`
	} `json:"offsets"`
	LagBefore int64 `json:"lagBefore"`
	LagAfter  int64 `json:"lagAfter"`
	Failed    int   `json:"failed"`
	DryRun    bool  `json:"dryRun"`
}

type groupState struct {
	State      string `json:"state"`
	TotalLag   int64  `json:"totalLag"`
	Partitions []struct {
		Topic     string `json:"topic"`
		Partition int32  `json:"partition"`
		Committed int64  `json:"committed"`
	} `json:"partitions"`
}

type clusterDefaults struct {
	Broker  int32 `json:"broker"`
	Configs []struct {
		Name   string `json:"name"`
		Value  string `json:"value"`
		Source string `json:"source"`
	} `json:"configs"`
}

func (d clusterDefaults) lookup(name string) (value, source string) {
	for _, e := range d.Configs {
		if e.Name == name {
			return e.Value, e.Source
		}
	}
	return "", ""
}

// TestEnterpriseGroupTools covers the consumer group tools and the cluster-wide broker
// configuration of Brokerium Enterprise on the lab cluster beta: the server refuses them without
// a license; with a key that covers configuration it resets two topics by a shift after a dry
// run, deletes committed offsets, which Kafka refuses while a member consumes the topic, and sets
// and removes a cluster-wide default. Run it against a server built with
// -tags enterprise,licensetest:
//
//	go test -tags e2e,enterprise -run TestEnterpriseGroupTools ./test/e2e
func TestEnterpriseGroupTools(t *testing.T) {
	c := newClient(t)
	withoutLicense(t, c)
	beta := c.clusterID("beta")
	base := "/api/v1/clusters/" + beta
	topics := []string{uniqueName("e2e-groups-a-"), uniqueName("e2e-groups-b-")}
	for _, name := range topics {
		c.must(http.StatusCreated, "POST", base+"/topics", map[string]any{"name": name, "partitions": 2, "replicationFactor": 1}, nil)
		t.Cleanup(func() { c.do("DELETE", base+"/topics/"+name+"?confirm="+name, nil, nil) })
	}
	group := uniqueName("e2e-groups-")
	groupPath := base + "/groups/" + group
	resetPath := groupPath + "/offsets/reset"
	deletePath := groupPath + "/offsets?confirm=" + group
	defaultsPath := base + "/brokers/default/configs"
	const key = "log.cleaner.backoff.ms"

	tools := []struct {
		method, path string
		body         any
	}{
		{"GET", defaultsPath, nil},
		{"PATCH", defaultsPath, map[string]any{"delete": []string{key}, "dryRun": true}},
		{"POST", resetPath, map[string]any{"allTopics": true, "to": "earliest", "dryRun": true}},
		{"DELETE", deletePath, map[string]any{"topics": []map[string]any{{"topic": topics[0]}}}},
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

	// Ten records in each partition, all read and committed by the group.
	var cluster struct {
		Cluster struct {
			BootstrapServers []string `json:"bootstrapServers"`
		} `json:"cluster"`
	}
	c.must(http.StatusOK, "GET", base, nil, &cluster)
	bootstrap := cluster.Cluster.BootstrapServers
	kc, err := kgo.NewClient(kgo.SeedBrokers(bootstrap...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer kc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var records []*kgo.Record
	for _, topic := range topics {
		for i := range 20 {
			records = append(records, &kgo.Record{Topic: topic, Partition: int32(i % 2), Value: fmt.Appendf(nil, "record-%d", i)})
		}
	}
	if err := kc.ProduceSync(ctx, records...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	for _, topic := range topics {
		consume(t, bootstrap[0], topic, group, 20)
	}
	state := func() groupState {
		t.Helper()
		var g groupState
		c.must(http.StatusOK, "GET", groupPath, nil, &g)
		return g
	}
	if g := state(); g.TotalLag != 0 || len(g.Partitions) != 4 {
		t.Fatalf("group after consuming: %+v", g)
	}

	// Three records back in both topics: the dry run changes nothing.
	shift := map[string]any{"topics": []map[string]any{{"topic": topics[0]}, {"topic": topics[1]}}, "to": "shift", "shift": -3,
		"dryRun": true}
	var reset offsetReset
	c.must(http.StatusOK, "POST", resetPath, shift, &reset)
	if !reset.DryRun || len(reset.Offsets) != 4 || reset.LagBefore != 0 || reset.LagAfter != 12 {
		t.Fatalf("dry run of the shift: %+v", reset)
	}
	for _, o := range reset.Offsets {
		if o.From != 10 || o.To != 7 || o.LagAfter != 3 {
			t.Errorf("dry run of %s %d: %+v", o.Topic, o.Partition, o)
		}
	}
	if g := state(); g.TotalLag != 0 {
		t.Errorf("lag after the dry run = %d, want 0", g.TotalLag)
	}
	shift["dryRun"] = false
	c.must(http.StatusOK, "POST", resetPath, shift, &reset)
	if reset.DryRun || reset.Failed != 0 {
		t.Fatalf("shift: %+v", reset)
	}
	if g := state(); g.TotalLag != 12 {
		t.Errorf("lag after the shift = %d, want 12", g.TotalLag)
	}

	// Kafka keeps the offsets of a topic while a member of the group consumes it.
	member, err := kgo.NewClient(kgo.SeedBrokers(bootstrap...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topics[0]),
		kgo.DisableAutoCommit())
	if err != nil {
		t.Fatal(err)
	}
	polling, stopPolling := context.WithCancel(ctx)
	polled := make(chan struct{})
	go func() {
		defer close(polled)
		for polling.Err() == nil {
			member.PollFetches(polling)
		}
	}()
	waitGroup := func(want string) {
		t.Helper()
		deadline := time.Now().Add(time.Minute)
		for g := state(); g.State != want; g = state() {
			if time.Now().After(deadline) {
				t.Fatalf("group state %s, want %s", g.State, want)
			}
			time.Sleep(time.Second)
		}
	}
	waitGroup("Stable")
	if status, raw := c.send("DELETE", deletePath, map[string]any{"topics": []map[string]any{{"topic": topics[0]}}}); status != http.StatusConflict ||
		errorCode(raw) != "group_subscribed" {
		t.Errorf("deleting the offsets of the consumed topic = %d %s, want 409 group_subscribed", status, raw)
	}
	if status, raw := c.send("POST", resetPath, shift); status != http.StatusConflict || errorCode(raw) != "group_active" {
		t.Errorf("resetting an active group = %d %s, want 409 group_active", status, raw)
	}
	stopPolling()
	<-polled
	member.Close()
	waitGroup("Empty")

	// Deleting committed offsets needs the group id as confirmation.
	other := map[string]any{"topics": []map[string]any{{"topic": topics[1]}}}
	if status, raw := c.send("DELETE", groupPath+"/offsets", other); status != http.StatusBadRequest || errorCode(raw) != "confirmation_required" {
		t.Errorf("deleting offsets without confirmation = %d %s, want 400 confirmation_required", status, raw)
	}
	var deleted struct {
		Deleted int `json:"deleted"`
		Failed  int `json:"failed"`
	}
	c.must(http.StatusOK, "DELETE", deletePath, other, &deleted)
	if deleted.Deleted != 2 || deleted.Failed != 0 {
		t.Errorf("deleting the offsets of %s: %+v", topics[1], deleted)
	}
	for _, p := range state().Partitions {
		if p.Topic == topics[1] && p.Committed >= 0 {
			t.Errorf("%s %d still has the committed offset %d", p.Topic, p.Partition, p.Committed)
		}
	}

	// A cluster-wide default: validated first, then set, seen by the broker and removed again.
	var defaults clusterDefaults
	c.must(http.StatusOK, "GET", defaultsPath, nil, &defaults)
	if _, source := defaults.lookup(key); source == "" || source == "DYNAMIC_DEFAULT_BROKER_CONFIG" {
		t.Fatalf("%s has the source %q before the change", key, source)
	}
	if _, source := defaults.lookup("log.dirs"); source != "" {
		t.Errorf("the read-only log.dirs is listed with the source %s", source)
	}
	removed := false
	t.Cleanup(func() {
		if !removed {
			c.do("PATCH", defaultsPath, map[string]any{"delete": []string{key}}, nil)
		}
	})
	type keyChange struct {
		Name string  `json:"name"`
		From *string `json:"from"`
		To   *string `json:"to"`
	}
	var change struct {
		Changes []keyChange `json:"changes"`
		DryRun  bool        `json:"dryRun"`
	}
	set := map[string]any{"set": map[string]string{key: "16000"}, "dryRun": true}
	c.must(http.StatusOK, "PATCH", defaultsPath, set, &change)
	if !change.DryRun || len(change.Changes) != 1 || change.Changes[0].From != nil || change.Changes[0].To == nil ||
		*change.Changes[0].To != "16000" {
		t.Errorf("dry run of setting %s: %+v", key, change)
	}
	c.must(http.StatusOK, "GET", defaultsPath, nil, &defaults)
	if _, source := defaults.lookup(key); source == "DYNAMIC_DEFAULT_BROKER_CONFIG" {
		t.Errorf("the dry run set %s", key)
	}
	// The broker applies a change a moment after the controller confirmed it, and may report the
	// source of a new default before its value.
	describeUntil := func(done func(clusterDefaults) bool) clusterDefaults {
		t.Helper()
		var d clusterDefaults
		deadline := time.Now().Add(30 * time.Second)
		for {
			c.must(http.StatusOK, "GET", defaultsPath, nil, &d)
			if done(d) || time.Now().After(deadline) {
				return d
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	set["dryRun"] = false
	c.must(http.StatusOK, "PATCH", defaultsPath, set, &change)
	defaults = describeUntil(func(d clusterDefaults) bool {
		value, source := d.lookup(key)
		return value == "16000" && source == "DYNAMIC_DEFAULT_BROKER_CONFIG"
	})
	if value, source := defaults.lookup(key); value != "16000" || source != "DYNAMIC_DEFAULT_BROKER_CONFIG" {
		t.Errorf("%s after setting it = %q from %s", key, value, source)
	}
	var brokerConfigs clusterDefaults
	c.must(http.StatusOK, "GET", base+"/brokers/"+strconv.Itoa(int(defaults.Broker))+"/configs", nil, &brokerConfigs)
	if value, source := brokerConfigs.lookup(key); value != "16000" || source != "DYNAMIC_DEFAULT_BROKER_CONFIG" {
		t.Errorf("broker %d uses %s = %q from %s", defaults.Broker, key, value, source)
	}
	for name, want := range map[string]string{"log.dirs": "read_only_config", "listeners": "kafka_invalid"} {
		body := map[string]any{"set": map[string]string{name: "x"}, "dryRun": true}
		if status, raw := c.send("PATCH", defaultsPath, body); status != http.StatusBadRequest || errorCode(raw) != want {
			t.Errorf("setting %s for the cluster = %d %s, want 400 %s", name, status, raw, want)
		}
	}
	c.must(http.StatusOK, "PATCH", defaultsPath, map[string]any{"delete": []string{key}}, &change)
	removed = true
	defaults = describeUntil(func(d clusterDefaults) bool {
		_, source := d.lookup(key)
		return source != "DYNAMIC_DEFAULT_BROKER_CONFIG"
	})
	if _, source := defaults.lookup(key); source == "DYNAMIC_DEFAULT_BROKER_CONFIG" {
		t.Errorf("%s is still set for the cluster", key)
	}

	var audit struct {
		Entries []struct {
			Action string `json:"action"`
			Target string `json:"target"`
		} `json:"entries"`
	}
	c.must(http.StatusOK, "GET", "/api/v1/audit?limit=50", nil, &audit)
	seen := map[string]int{}
	for _, e := range audit.Entries {
		if e.Target == group || e.Action == "broker.default-configs" {
			seen[e.Action]++
		}
	}
	if seen["group.reset-offsets"] < 2 || seen["group.delete-offsets"] < 2 || seen["broker.default-configs"] < 2 {
		t.Errorf("audit entries %v", seen)
	}

	c.must(http.StatusNoContent, "DELETE", "/api/v1/license", nil, nil)
	refused("after removing the license")
}
