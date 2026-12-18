// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package grouptools

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/kafka"
)

type auditEntry struct {
	action, target string
	detail         map[string]any
	err            error
}

// testAPI serves the routes of the group tools on an in-memory Kafka cluster with the topics
// orders and payments of two partitions each, and records the audit entries.
type testAPI struct {
	t      *testing.T
	addrs  []string
	cl     *kafka.Client
	mux    *http.ServeMux
	now    time.Time
	audits []auditEntry
}

func newTestAPI(t *testing.T) *testAPI {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, "orders", "payments"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	cl, err := kafka.NewClient(kafka.Profile{BootstrapServers: c.ListenAddrs()})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	a := &testAPI{t: t, addrs: c.ListenAddrs(), cl: cl, mux: http.NewServeMux(), now: time.Now()}
	view := &cluster.View{Snapshot: &kafka.Snapshot{Brokers: []kafka.Broker{{ID: 0, Alive: true}}}}
	h := &handlers{
		capable: func(http.ResponseWriter, *http.Request, string) (*kafka.Client, *cluster.View, bool) {
			return cl, view, true
		},
		audit: func(_ *http.Request, action, _, target string, detail any, result error) {
			d, _ := detail.(map[string]any)
			a.audits = append(a.audits, auditEntry{action: action, target: target, detail: d, err: result})
		},
		now: func() time.Time { return a.now },
	}
	a.mux.HandleFunc("DELETE /api/v1/clusters/{id}/groups/{group}/offsets", h.deleteOffsets)
	a.mux.HandleFunc("POST /api/v1/clusters/{id}/groups/{group}/offsets/reset", h.reset)
	return a
}

// call sends a request and decodes the JSON answer into out unless it is nil.
func (a *testAPI) call(method, path string, body, out any) int {
	a.t.Helper()
	raw, err := json.Marshal(body)
	if err != nil {
		a.t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	a.mux.ServeHTTP(rec, httptest.NewRequest(method, path, bytes.NewReader(raw)))
	if out != nil {
		if err := json.Unmarshal(rec.Body.Bytes(), out); err != nil {
			a.t.Fatalf("%s %s: decoding %s: %v", method, path, rec.Body, err)
		}
	}
	return rec.Code
}

type apiError struct {
	Error struct{ Code, Message string } `json:"error"`
}

// produce writes n records to a partition, one second apart from base.
func (a *testAPI) produce(topic string, partition int32, n int, base time.Time) {
	a.t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(a.addrs...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		a.t.Fatal(err)
	}
	defer cl.Close()
	for i := range n {
		rec := &kgo.Record{Topic: topic, Partition: partition, Value: []byte("v"), Timestamp: base.Add(time.Duration(i) * time.Second)}
		if err := cl.ProduceSync(context.Background(), rec).FirstErr(); err != nil {
			a.t.Fatal(err)
		}
	}
}

// commit commits offsets for a group without members, as an administrator does.
func (a *testAPI) commit(group string, offsets partitionOffsets) {
	a.t.Helper()
	os := kadm.Offsets{}
	for topic, parts := range offsets {
		for p, at := range parts {
			os.AddOffset(topic, p, at, -1)
		}
	}
	if err := a.cl.Adm.CommitAllOffsets(context.Background(), group, os); err != nil {
		a.t.Fatal(err)
	}
}

// committed returns the committed offsets of a group.
func (a *testAPI) committed(group string) partitionOffsets {
	a.t.Helper()
	got, err := committedOffsets(context.Background(), a.cl, group, false)
	if err != nil {
		a.t.Fatal(err)
	}
	return got
}

// subscribe starts a member of a group that consumes a topic and waits until the group is stable.
func (a *testAPI) subscribe(group, topic string) {
	a.t.Helper()
	member, err := kgo.NewClient(kgo.SeedBrokers(a.addrs...), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic))
	if err != nil {
		a.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		for ctx.Err() == nil {
			member.PollFetches(ctx)
		}
	}()
	a.t.Cleanup(func() {
		cancel()
		<-done
		member.Close()
	})
	deadline := time.Now().Add(20 * time.Second)
	for {
		described, err := a.cl.Adm.DescribeGroups(context.Background(), group)
		if err == nil && described[group].State == "Stable" {
			return
		}
		if time.Now().After(deadline) {
			a.t.Fatalf("group %s is not stable: %+v, %v", group, described[group], err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (a *testAPI) lastAudit() auditEntry {
	a.t.Helper()
	if len(a.audits) == 0 {
		a.t.Fatal("no audit entry")
	}
	return a.audits[len(a.audits)-1]
}

func TestDeleteOffsets(t *testing.T) {
	t.Parallel()
	a := newTestAPI(t)
	base := time.Now().Add(-time.Hour)
	for _, topic := range []string{"orders", "payments"} {
		a.produce(topic, 0, 10, base)
		a.produce(topic, 1, 10, base)
	}
	a.commit("billing", partitionOffsets{"orders": {0: 8, 1: 6}, "payments": {0: 4, 1: 2}})
	path := "/api/v1/clusters/c1/groups/billing/offsets"

	var e apiError
	for _, query := range []string{"", "?confirm=other"} {
		if code := a.call("DELETE", path+query, DeleteRequest{Topics: []TopicSelection{{Topic: "orders"}}}, &e); code != http.StatusBadRequest ||
			e.Error.Code != "confirmation_required" {
			t.Errorf("deleting with %q = %d %+v, want 400 confirmation_required", query, code, e)
		}
	}
	for name, req := range map[string]DeleteRequest{
		"no topics":            {},
		"a topic twice":        {Topics: []TopicSelection{{Topic: "orders"}, {Topic: "orders"}}},
		"a negative partition": {Topics: []TopicSelection{{Topic: "orders", Partitions: []int32{-1}}}},
	} {
		if code := a.call("DELETE", path+"?confirm=billing", req, &e); code != http.StatusBadRequest || e.Error.Code != "bad_request" {
			t.Errorf("%s: %d %+v, want 400 bad_request", name, code, e)
		}
	}
	if code := a.call("DELETE", path+"?confirm=billing", DeleteRequest{Topics: []TopicSelection{{Topic: "audit"}}}, &e); code != http.StatusNotFound ||
		!strings.Contains(e.Error.Message, "no committed offsets for topic audit") {
		t.Errorf("a topic without committed offsets = %d %+v, want 404", code, e)
	}
	if len(a.audits) != 4 {
		t.Errorf("%d audit entries for 4 confirmed requests", len(a.audits))
	}

	var res DeleteResult
	req := DeleteRequest{Topics: []TopicSelection{{Topic: "payments"}, {Topic: "orders", Partitions: []int32{1}}}}
	if code := a.call("DELETE", path+"?confirm=billing", req, &res); code != http.StatusOK {
		t.Fatalf("deleting = %d", code)
	}
	want := []DeletedOffset{{Topic: "orders", Partition: 1, Offset: 6}, {Topic: "payments", Partition: 0, Offset: 4},
		{Topic: "payments", Partition: 1, Offset: 2}}
	if res.Deleted != 3 || res.Failed != 0 || len(res.Partitions) != 3 || res.Partitions[0] != want[0] ||
		res.Partitions[1] != want[1] || res.Partitions[2] != want[2] {
		t.Fatalf("deletion = %+v", res)
	}
	if left := a.committed("billing"); len(left) != 1 || len(left["orders"]) != 1 || left["orders"][0] != 8 {
		t.Errorf("committed offsets after the deletion = %v", left)
	}
	audit := a.lastAudit()
	deleted, _ := audit.detail["deleted"].(partitionOffsets)
	if audit.action != "group.delete-offsets" || audit.target != "billing" || audit.err != nil || deleted["payments"][0] != 4 {
		t.Errorf("audit entry = %+v", audit)
	}

	// Kafka keeps the offsets of the topics that a member of the group consumes.
	a.commit("live", partitionOffsets{"orders": {0: 1}, "payments": {0: 1}})
	a.subscribe("live", "orders")
	livePath := "/api/v1/clusters/c1/groups/live/offsets?confirm=live"
	if code := a.call("DELETE", livePath, DeleteRequest{Topics: []TopicSelection{{Topic: "orders", Partitions: []int32{0}}}}, &e); code != http.StatusConflict ||
		e.Error.Code != "group_subscribed" || !strings.Contains(e.Error.Message, "subscribed to orders") {
		t.Errorf("deleting the offsets of a consumed topic = %d %+v, want 409 group_subscribed", code, e)
	}
	if audit := a.lastAudit(); audit.err == nil {
		t.Errorf("the refused deletion is audited without an error: %+v", audit)
	}
	both := DeleteRequest{Topics: []TopicSelection{{Topic: "orders", Partitions: []int32{0}}, {Topic: "payments"}}}
	if code := a.call("DELETE", livePath, both, &res); code != http.StatusOK || res.Deleted != 1 || res.Failed != 1 ||
		len(res.Subscribed) != 1 || res.Subscribed[0] != "orders" || res.Partitions[0].Error == "" {
		t.Errorf("deleting a consumed and another topic = %d %+v", code, res)
	}
	if audit := a.lastAudit(); audit.err == nil || audit.err.Error() != "1 of 2 partitions failed" {
		t.Errorf("audit of a partial deletion = %+v", audit)
	}
}

func TestResetOffsets(t *testing.T) {
	t.Parallel()
	a := newTestAPI(t)
	base := time.UnixMilli(1_700_000_000_000)
	for _, topic := range []string{"orders", "payments"} {
		a.produce(topic, 0, 10, base)
		a.produce(topic, 1, 10, base)
	}
	a.commit("billing", partitionOffsets{"orders": {0: 8, 1: 2}, "payments": {0: 5}})
	path := "/api/v1/clusters/c1/groups/billing/offsets/reset"
	both := []TopicSelection{{Topic: "orders"}, {Topic: "payments"}}

	// A dry run of going back three records shows the new offsets and the lag; it commits nothing.
	var res ResetResult
	if code := a.call("POST", path, ResetRequest{Topics: both, To: ToShift, Shift: ptr(int64(-3)), DryRun: true}, &res); code != http.StatusOK {
		t.Fatalf("dry run = %d", code)
	}
	want := []OffsetChange{
		{Topic: "orders", Partition: 0, From: 8, To: 5, End: 10, LagBefore: 2, LagAfter: 5},
		{Topic: "orders", Partition: 1, From: 2, To: 0, End: 10, LagBefore: 8, LagAfter: 10, Clamped: true},
		{Topic: "payments", Partition: 0, From: 5, To: 2, End: 10, LagBefore: 5, LagAfter: 8},
	}
	if !res.DryRun || len(res.Offsets) != 3 || res.Offsets[0] != want[0] || res.Offsets[1] != want[1] || res.Offsets[2] != want[2] ||
		len(res.Skipped) != 1 || res.Skipped[0].Topic != "payments" || res.Skipped[0].Partition != 1 || res.LagBefore != 15 ||
		res.LagAfter != 23 {
		t.Fatalf("dry run = %+v", res)
	}
	if got := a.committed("billing"); got["orders"][0] != 8 || len(a.audits) != 0 {
		t.Fatalf("the dry run committed %v or was audited (%d entries)", got, len(a.audits))
	}

	if code := a.call("POST", path, ResetRequest{Topics: both, To: ToShift, Shift: ptr(int64(-3))}, &res); code != http.StatusOK ||
		res.DryRun || res.Failed != 0 {
		t.Fatalf("reset = %d %+v", code, res)
	}
	if got := a.committed("billing"); got["orders"][0] != 5 || got["orders"][1] != 0 || got["payments"][0] != 2 || len(got["payments"]) != 1 {
		t.Errorf("committed offsets after the reset = %v", got)
	}
	audit := a.lastAudit()
	previous, _ := audit.detail["previous"].(partitionOffsets)
	if audit.action != "group.reset-offsets" || audit.target != "billing" || audit.err != nil || audit.detail["shift"] != int64(-3) ||
		previous["orders"][0] != 8 || audit.detail["lagAfter"] != int64(23) {
		t.Errorf("audit entry = %+v", audit)
	}

	// One hour back: the time is between the records at offsets 3 and 4.
	a.now = base.Add(time.Hour + 3500*time.Millisecond)
	if code := a.call("POST", path, ResetRequest{AllTopics: true, To: ToDuration, Duration: "1h", DryRun: true}, &res); code != http.StatusOK {
		t.Fatalf("duration dry run = %d", code)
	}
	if len(res.Offsets) != 4 {
		t.Fatalf("duration dry run of all topics = %+v", res)
	}
	for _, c := range res.Offsets {
		if c.To != 4 {
			t.Errorf("one hour back moves %s/%d to %d, want 4", c.Topic, c.Partition, c.To)
		}
	}
	at := base.Add(5 * time.Second).UnixMilli()
	if code := a.call("POST", path, ResetRequest{Topics: []TopicSelection{{Topic: "orders", Partitions: []int32{1}}}, To: ToTimestamp,
		Timestamp: &at}, &res); code != http.StatusOK || len(res.Offsets) != 1 || res.Offsets[0].To != 5 {
		t.Errorf("reset to a time = %d %+v", code, res)
	}
	if code := a.call("POST", path, ResetRequest{Topics: []TopicSelection{{Topic: "payments", Partitions: []int32{1}}}, To: ToOffset,
		Offset: ptr(int64(7))}, &res); code != http.StatusOK || res.Offsets[0].To != 7 || a.committed("billing")["payments"][1] != 7 {
		t.Errorf("reset to an offset = %d %+v", code, res)
	}
	if code := a.call("POST", path, ResetRequest{AllTopics: true, To: ToLatest}, &res); code != http.StatusOK || res.LagAfter != 0 {
		t.Errorf("reset of all topics to the end = %d %+v", code, res)
	}

	var e apiError
	for name, req := range map[string]ResetRequest{
		"topics and all topics": {Topics: both, AllTopics: true, To: ToLatest},
		"no topics":             {To: ToLatest},
		"offset of two topics":  {Topics: both, To: ToOffset, Offset: ptr(int64(1))},
		"offset of a topic":     {Topics: []TopicSelection{{Topic: "orders"}}, To: ToOffset, Offset: ptr(int64(1))},
		"missing partition":     {Topics: []TopicSelection{{Topic: "orders", Partitions: []int32{9}}}, To: ToEarliest, DryRun: true},
		"bad duration":          {AllTopics: true, To: ToDuration, Duration: "soon"},
	} {
		if code := a.call("POST", path, req, &e); code != http.StatusBadRequest || e.Error.Code != "bad_request" {
			t.Errorf("%s: %d %+v, want 400 bad_request", name, code, e)
		}
	}
	if code := a.call("POST", path, ResetRequest{Topics: []TopicSelection{{Topic: "audit"}}, To: ToEarliest, DryRun: true}, &e); code != http.StatusNotFound {
		t.Errorf("reset of a missing topic = %d %+v, want 404", code, e)
	}
	if code := a.call("POST", "/api/v1/clusters/c1/groups/nobody/offsets/reset", ResetRequest{AllTopics: true, To: ToEarliest, DryRun: true}, &e); code != http.StatusNotFound {
		t.Errorf("reset of all topics of a group without offsets = %d %+v, want 404", code, e)
	}

	// Only dry runs are possible while the group has members.
	a.commit("live", partitionOffsets{"orders": {0: 9, 1: 9}})
	a.subscribe("live", "orders")
	livePath := "/api/v1/clusters/c1/groups/live/offsets/reset"
	if code := a.call("POST", livePath, ResetRequest{AllTopics: true, To: ToShift, Shift: ptr(int64(-1)), DryRun: true}, &res); code != http.StatusOK ||
		len(res.Offsets) != 2 {
		t.Errorf("dry run for an active group = %d %+v", code, res)
	}
	if code := a.call("POST", livePath, ResetRequest{AllTopics: true, To: ToShift, Shift: ptr(int64(-1))}, &e); code != http.StatusConflict ||
		e.Error.Code != "group_active" {
		t.Errorf("reset of an active group = %d %+v, want 409 group_active", code, e)
	}
}
