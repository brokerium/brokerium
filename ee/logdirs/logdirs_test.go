// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package logdirs

import (
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

func TestCheckJBOD(t *testing.T) {
	t.Parallel()
	mv := func(level int16) []kafka.Feature {
		return []kafka.Feature{{Name: "metadata.version", Finalized: level}}
	}
	tests := []struct {
		name     string
		mode     string
		version  string
		features []kafka.Feature
		want     string
	}{
		{"Kafka 4.3", kafka.ModeKRaft, "4.3.1", mv(30), ""},
		{"Kafka 3.8.0", kafka.ModeKRaft, "3.8.0", mv(20), ""},
		{"an estimate from 4.4", kafka.ModeKRaft, "4.4 or later", mv(33), ""},
		{"early access in 3.7", kafka.ModeKRaft, "3.7.1", mv(19), "supported from Kafka 3.8.0, early access in 3.7"},
		{"before 3.7", kafka.ModeKRaft, "3.6.2", mv(14), "supported from Kafka 3.8.0"},
		{"an estimate that may be 3.7", kafka.ModeKRaft, "3.7 to 3.8", mv(20), "supported from Kafka 3.8.0"},
		{"an unknown release", kafka.ModeKRaft, "", mv(30), "release of broker 1 is unknown"},
		{"metadata.version before 3.7-IV2", kafka.ModeKRaft, "3.9.1", mv(16), "metadata.version is 3.7-IV1"},
		{"no metadata.version", kafka.ModeKRaft, "3.9.1", nil, "does not report its metadata.version"},
		{"ZooKeeper", kafka.ModeZooKeeper, "3.9.1", nil, "KRaft clusters"},
	}
	for _, tt := range tests {
		err := checkJBOD(&kafka.Snapshot{Mode: tt.mode, Features: tt.features}, kafka.Broker{ID: 1, Version: tt.version})
		if (tt.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tt.want)) {
			t.Errorf("%s: %v, want %q", tt.name, err, tt.want)
		}
	}
}

func TestNewChange(t *testing.T) {
	t.Parallel()
	agent := agentcfg.HostPaths{DataDirs: []string{"/data/1", "/data/2", "/data/3"}}
	withMeta := agentcfg.HostPaths{DataDirs: []string{"/data/1", "/data/2"}, MetadataDir: "/data/2"}
	docker := agentcfg.HostPaths{DataDirs: []string{"/var/lib/kafka/data", "/var/lib/kafka/data-2"}}
	tests := []struct {
		name     string
		params   MoveParams
		live     []string
		reported agentcfg.HostPaths
		role     string
		docker   bool
		want     change
		err      string
	}{
		{"add a reported directory and retire the first", MoveParams{AddDirs: []string{"/data/2/"}, RetireDirs: []string{" /data/1"}},
			[]string{"/data/1"}, agent, nodes.RoleBroker, false,
			change{current: []string{"/data/1"}, add: []string{"/data/2"}, retire: []string{"/data/1"}, kept: []string{"/data/2"},
				final: []string{"/data/2"}}, ""},
		{"add a directory the agent does not report yet", MoveParams{AddDirs: []string{"/data/4"}}, []string{"/data/1", "/data/2"}, agent,
			nodes.RoleBroker, false, change{current: []string{"/data/1", "/data/2"}, add: []string{"/data/4"},
				kept: []string{"/data/1", "/data/2", "/data/4"}, final: []string{"/data/1", "/data/2", "/data/4"}, missing: []string{"/data/4"}}, ""},
		{"move replicas between existing directories", MoveParams{EmptyDirs: []string{"/data/3"}}, []string{"/data/3", "/data/1"}, agent,
			nodes.RoleCombined, false, change{current: []string{"/data/1", "/data/3"}, empty: []string{"/data/3"}, kept: []string{"/data/1"},
				final: []string{"/data/1", "/data/3"}}, ""},
		{"the second volume of a Docker node", MoveParams{AddDirs: []string{"/var/lib/kafka/data-2"}, RetireDirs: []string{"/var/lib/kafka/data"}},
			[]string{"/var/lib/kafka/data"}, docker, nodes.RoleBroker, true,
			change{current: []string{"/var/lib/kafka/data"}, add: []string{"/var/lib/kafka/data-2"}, retire: []string{"/var/lib/kafka/data"},
				kept: []string{"/var/lib/kafka/data-2"}, final: []string{"/var/lib/kafka/data-2"}}, ""},
		{"nothing to do", MoveParams{}, []string{"/data/1"}, agent, nodes.RoleBroker, false, change{}, "give directories"},
		{"a relative directory", MoveParams{AddDirs: []string{"data"}}, []string{"/data/1"}, agent, nodes.RoleBroker, false, change{},
			"addDirs: directory \"data\""},
		{"a directory twice", MoveParams{AddDirs: []string{"/data/2", "/data/2/"}}, []string{"/data/1"}, agent, nodes.RoleBroker, false,
			change{}, "names /data/2 twice"},
		{"a directory inside a current one", MoveParams{AddDirs: []string{"/data/1/more"}}, []string{"/data/1"}, agent, nodes.RoleBroker,
			false, change{}, "overlaps"},
		{"a current directory", MoveParams{AddDirs: []string{"/data/1"}}, []string{"/data/1"}, agent, nodes.RoleBroker, false, change{},
			"already has /data/1"},
		{"a Docker directory the image lacks", MoveParams{AddDirs: []string{"/var/lib/kafka/data-3"}}, []string{"/var/lib/kafka/data"},
			docker, nodes.RoleBroker, true, change{}, "the data directories of Docker nodes are"},
		{"retire an unknown directory", MoveParams{RetireDirs: []string{"/data/9"}}, []string{"/data/1", "/data/2"}, agent, nodes.RoleBroker,
			false, change{}, "/data/9 is not a log directory of broker 1"},
		{"retire and empty", MoveParams{RetireDirs: []string{"/data/2"}, EmptyDirs: []string{"/data/2"}}, []string{"/data/1", "/data/2"},
			agent, nodes.RoleBroker, false, change{}, "choose one"},
		{"retire everything", MoveParams{RetireDirs: []string{"/data/1", "/data/2"}}, []string{"/data/1", "/data/2"}, agent,
			nodes.RoleBroker, false, change{}, "would keep its replicas"},
		{"a directory the agent does not report", MoveParams{EmptyDirs: []string{"/data/1"}}, []string{"/data/1", "/srv/x"}, agent,
			nodes.RoleBroker, false, change{}, "uses /srv/x, which its agent does not report"},
		{"retire the metadata log of a controller", MoveParams{AddDirs: []string{"/data/2"}, RetireDirs: []string{"/data/1"}},
			[]string{"/data/1"}, agent, nodes.RoleCombined, false, change{}, "which a controller keeps"},
		{"retire the metadata directory", MoveParams{RetireDirs: []string{"/data/2"}}, []string{"/data/1", "/data/2"}, withMeta,
			nodes.RoleBroker, false, change{}, "metadata directory of broker 1"},
	}
	for _, tt := range tests {
		got, err := newChange(tt.params, 1, tt.live, tt.reported, tt.role, tt.docker)
		if tt.err != "" {
			if err == nil || !strings.Contains(err.Error(), tt.err) {
				t.Errorf("%s: %v, want %q", tt.name, err, tt.err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%s: %v", tt.name, err)
			continue
		}
		for _, f := range []struct {
			name      string
			got, want []string
		}{{"current", got.current, tt.want.current}, {"add", got.add, tt.want.add}, {"retire", got.retire, tt.want.retire},
			{"empty", got.empty, tt.want.empty}, {"kept", got.kept, tt.want.kept}, {"final", got.final, tt.want.final},
			{"missing", got.missing, tt.want.missing}} {
			if !slices.Equal(f.got, f.want) {
				t.Errorf("%s: %s %q, want %q", tt.name, f.name, f.got, f.want)
			}
		}
	}
}

func TestPlanMoves(t *testing.T) {
	t.Parallel()
	dirs := map[string]logDir{
		"/a": {Usable: 100, Replicas: []replica{{"t", 0, 50, false}, {"t", 1, 30, false}, {"t", 2, 20, false}, {"u", 0, 5, false}}},
		"/b": {Usable: 60, Replicas: []replica{{"t", 2, 4, true}}},
		"/c": {Usable: 70},
	}
	moves, err := planMoves(dirs, []string{"/a"}, []string{"/b", "/c"})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, m := range moves {
		got = append(got, m.key()+">"+m.Dir)
	}
	// t-2 is on its way to /b already; the largest replicas go where most space is left.
	if want := []string{"t-0>/c", "t-1>/b", "u-0>/b"}; !slices.Equal(got, want) {
		t.Errorf("moves %q, want %q", got, want)
	}
	unknown := map[string]logDir{"/a": dirs["/a"], "/b": {Usable: -1, Replicas: []replica{{"x", 0, 80, false}}}, "/c": {Usable: -1}}
	moves, err = planMoves(unknown, []string{"/a"}, []string{"/b", "/c"})
	if err != nil || len(moves) != 4 || moves[0].Dir != "/c" || moves[1].Dir != "/c" || moves[2].Dir != "/b" {
		t.Errorf("without free space the least data decides: %+v %v", moves, err)
	}
	offline := map[string]logDir{"/a": {Err: kerr.KafkaStorageError}, "/b": {}}
	if _, err := planMoves(offline, []string{"/a"}, []string{"/b"}); err == nil || !strings.Contains(err.Error(), "/a is offline") {
		t.Errorf("an offline directory: %v", err)
	}
	if p := progressOf(dirs, []string{"/a"}); p.Left != 4 || p.LeftBytes != 105 || p.Moving != 1 {
		t.Errorf("progress %+v", p)
	}
}

// fakeNodes keeps node records in memory.
type fakeNodes struct {
	mu    sync.Mutex
	nodes map[string]*store.Node
	// reportAfter makes GetNode report the data directories of later once it was called that often.
	reportAfter int
	later       json.RawMessage
	calls       int
}

func (f *fakeNodes) ListNodes(context.Context, string) ([]*store.Node, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []*store.Node
	for _, n := range f.nodes {
		out = append(out, n)
	}
	return out, nil
}

func (f *fakeNodes) GetNode(_ context.Context, id string) (*store.Node, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, ok := f.nodes[id]
	if !ok {
		return nil, store.ErrNotFound
	}
	f.calls++
	if f.reportAfter > 0 && f.calls >= f.reportAfter {
		n.Status = f.later
	}
	c := *n
	return &c, nil
}

func (f *fakeNodes) SetNodeLogDirs(_ context.Context, id string, dirs []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	n, ok := f.nodes[id]
	if !ok {
		return store.ErrNotFound
	}
	n.LogDirs = dirs
	return nil
}

func status(dirs ...string) json.RawMessage {
	raw, _ := json.Marshal(map[string]any{"paths": map[string]any{"dataDirs": dirs, "logDir": "/var/lib/brokerium-agent/logs",
		"kafkaDir": "/opt/brokerium/kafka"}})
	return raw
}

func brokerNode(id string, broker int32, st json.RawMessage) *store.Node {
	c := "c1"
	return &store.Node{ID: id, Name: "kafka-" + id, ClusterID: &c, Role: nodes.RoleBroker, KafkaNodeID: &broker,
		Capabilities: []string{"paths"}, Status: st}
}

// fakeAdmin answers DescribeLogDirs with states in turn, the last one again and again, and
// records what it is asked to change.
type fakeAdmin struct {
	mu       sync.Mutex
	states   []kadm.DescribedLogDirs
	isr      []int32
	moves    []string
	configs  []string
	alterErr error
}

func (f *fakeAdmin) DescribeBrokerLogDirs(context.Context, int32, kadm.TopicsSet) (kadm.DescribedLogDirs, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	s := f.states[0]
	if len(f.states) > 1 {
		f.states = f.states[1:]
	}
	return s, nil
}

func (f *fakeAdmin) AlterBrokerReplicaLogDirs(_ context.Context, broker int32, req kadm.AlterReplicaLogDirsReq) (kadm.AlterReplicaLogDirsResponses, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	resp := kadm.AlterReplicaLogDirsResponses{}
	for dir, set := range req {
		for topic, parts := range set {
			for p := range parts {
				f.moves = append(f.moves, topic+"-"+strconv.Itoa(int(p))+">"+dir)
				if resp[topic] == nil {
					resp[topic] = map[int32]kadm.AlterReplicaLogDirsResponse{}
				}
				resp[topic][p] = kadm.AlterReplicaLogDirsResponse{Broker: broker, Dir: dir, Topic: topic, Partition: p, Err: f.alterErr}
			}
		}
	}
	slices.Sort(f.moves)
	return resp, nil
}

func (f *fakeAdmin) AlterBrokerConfigs(_ context.Context, configs []kadm.AlterConfig, _ ...int32) (kadm.AlterConfigsResponses, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, c := range configs {
		v := "<deleted>"
		if c.Value != nil {
			v = *c.Value
		}
		f.configs = append(f.configs, c.Name+"="+v)
	}
	return kadm.AlterConfigsResponses{{Name: "1"}}, nil
}

func (f *fakeAdmin) Metadata(context.Context, ...string) (kadm.Metadata, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return kadm.Metadata{Topics: kadm.TopicDetails{"t": {Topic: "t", Partitions: kadm.PartitionDetails{
		0: {Topic: "t", Partition: 0, Replicas: []int32{1, 2}, ISR: slices.Clone(f.isr)}}}}}, nil
}

func describedDirs(dirs map[string][]kadm.DescribedLogDirPartition) kadm.DescribedLogDirs {
	out := kadm.DescribedLogDirs{}
	for dir, parts := range dirs {
		d := kadm.DescribedLogDir{Broker: 1, Dir: dir, Topics: kadm.DescribedLogDirTopics{}, UsableBytes: 1 << 30}
		for _, p := range parts {
			if d.Topics[p.Topic] == nil {
				d.Topics[p.Topic] = map[int32]kadm.DescribedLogDirPartition{}
			}
			d.Topics[p.Topic][p.Partition] = p
		}
		out[dir] = d
	}
	return out
}

func TestStepWaitAgent(t *testing.T) {
	t.Parallel()
	f := &fakeNodes{nodes: map[string]*store.Node{"n1": brokerNode("n1", 1, status("/data/1"))}, reportAfter: 3,
		later: status("/data/1", "/data/2")}
	s := &Service{Nodes: f, poll: time.Millisecond}
	raw, _ := json.Marshal(waitAgentArgs{Node: "n1", Name: "kafka-n1", Dirs: []string{"/data/2"}, Command: "curl ... | sudo sh"})
	if _, err := s.stepWaitAgent(context.Background(), &ops.Exec{}, raw); err != nil || f.calls != 3 {
		t.Fatalf("waiting for the agent: %v after %d reads", err, f.calls)
	}
	raw, _ = json.Marshal(waitAgentArgs{Node: "n1", Name: "kafka-n1", Dirs: []string{"/data/9"}, Command: "curl ... | sudo sh", TimeoutSeconds: 1})
	if _, err := s.stepWaitAgent(context.Background(), &ops.Exec{}, raw); err == nil || !strings.Contains(err.Error(), "run this command on the host: curl") {
		t.Errorf("an agent that never reports the directory: %v", err)
	}
}

func TestStepSave(t *testing.T) {
	t.Parallel()
	f := &fakeNodes{nodes: map[string]*store.Node{"n1": brokerNode("n1", 1, status("/data/1", "/data/2"))}}
	left := &fakeAdmin{states: []kadm.DescribedLogDirs{describedDirs(map[string][]kadm.DescribedLogDirPartition{
		"/data/1": {{Topic: "t", Partition: 0, Size: 10}}, "/data/2": {}})}}
	s := &Service{Nodes: f, adm: left}
	raw, _ := json.Marshal(saveArgs{Node: "n1", BrokerID: 1, Dirs: []string{"/data/2"}, Retired: []string{"/data/1"}})
	if _, err := s.stepSave(context.Background(), &ops.Exec{}, raw); err == nil || !strings.Contains(err.Error(), "are in /data/1 again") {
		t.Errorf("retiring a directory with replicas: %v", err)
	}
	if len(f.nodes["n1"].LogDirs) != 0 {
		t.Errorf("log dirs %q saved anyway", f.nodes["n1"].LogDirs)
	}
	s.adm = &fakeAdmin{states: []kadm.DescribedLogDirs{describedDirs(map[string][]kadm.DescribedLogDirPartition{
		"/data/1": {}, "/data/2": {{Topic: "t", Partition: 0, Size: 10}}})}}
	if _, err := s.stepSave(context.Background(), &ops.Exec{}, raw); err != nil || !slices.Equal(f.nodes["n1"].LogDirs, []string{"/data/2"}) {
		t.Errorf("retiring an empty directory: %v, log dirs %q", err, f.nodes["n1"].LogDirs)
	}
	raw, _ = json.Marshal(saveArgs{Node: "n1", BrokerID: 1, Dirs: []string{"/data/2", "/data/3"}})
	if _, err := s.stepSave(context.Background(), &ops.Exec{}, raw); err == nil || !strings.Contains(err.Error(), "does not report /data/3") {
		t.Errorf("a directory the agent does not report: %v", err)
	}
}

func TestStepsMoveAndThrottle(t *testing.T) {
	t.Parallel()
	before := describedDirs(map[string][]kadm.DescribedLogDirPartition{
		"/data/1": {{Topic: "t", Partition: 0, Size: 30}, {Topic: "t", Partition: 1, Size: 20}}, "/data/2": {}})
	moving := describedDirs(map[string][]kadm.DescribedLogDirPartition{
		"/data/1": {{Topic: "t", Partition: 0, Size: 30}, {Topic: "t", Partition: 1, Size: 20}},
		"/data/2": {{Topic: "t", Partition: 0, Size: 3, IsFuture: true}, {Topic: "t", Partition: 1, Size: 2, IsFuture: true}}})
	done := describedDirs(map[string][]kadm.DescribedLogDirPartition{
		"/data/1": {}, "/data/2": {{Topic: "t", Partition: 0, Size: 30}, {Topic: "t", Partition: 1, Size: 20}}})
	adm := &fakeAdmin{states: []kadm.DescribedLogDirs{before, moving, done}, isr: []int32{2}}
	s := &Service{Nodes: &fakeNodes{}, adm: adm, poll: time.Millisecond}
	ctx, x := context.Background(), &ops.Exec{}
	limit, _ := json.Marshal(throttleArgs{BrokerID: 1, RateBytesPerSec: 1024})
	if _, err := s.stepThrottle(ctx, x, limit); err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(moveArgs{BrokerID: 1, From: []string{"/data/1"}, To: []string{"/data/2"}, TimeoutSeconds: 5})
	if _, err := s.stepMove(ctx, x, raw); err != nil {
		t.Fatal(err)
	}
	if want := []string{"t-0>/data/2", "t-1>/data/2"}; !slices.Equal(adm.moves, want) {
		t.Errorf("moves %q, want %q", adm.moves, want)
	}
	go func() {
		time.Sleep(20 * time.Millisecond)
		adm.mu.Lock()
		adm.isr = []int32{1, 2}
		adm.mu.Unlock()
	}()
	if _, err := s.stepWaitMoves(ctx, x, raw); err != nil {
		t.Fatal(err)
	}
	if _, err := s.stepClearThrottle(ctx, x, limit); err != nil {
		t.Fatal(err)
	}
	if want := []string{ThrottleKey + "=1024", ThrottleKey + "=<deleted>"}; !slices.Equal(adm.configs, want) {
		t.Errorf("configs %q, want %q", adm.configs, want)
	}
	if len(adm.moves) != 2 {
		t.Errorf("waiting moved replicas again: %q", adm.moves)
	}
	failing := &fakeAdmin{states: []kadm.DescribedLogDirs{before}, alterErr: kerr.LogDirNotFound}
	s.adm = failing
	if _, err := s.stepMove(ctx, x, raw); err == nil || !strings.Contains(err.Error(), "moving t-0 to /data/2") {
		t.Errorf("a refused move: %v", err)
	}
	stuck := &Service{Nodes: &fakeNodes{}, adm: &fakeAdmin{states: []kadm.DescribedLogDirs{moving}, isr: []int32{1, 2}}, poll: time.Millisecond}
	raw, _ = json.Marshal(moveArgs{BrokerID: 1, From: []string{"/data/1"}, To: []string{"/data/2"}, TimeoutSeconds: 1})
	if _, err := stuck.stepWaitMoves(ctx, x, raw); err == nil || !strings.Contains(err.Error(), "2 replica(s) of broker 1 are still in /data/1") {
		t.Errorf("moves that do not finish: %v", err)
	}
}

// TestLogDirsOnKfake runs the requests of the steps against kfake, which moves a replica at once.
func TestLogDirsOnKfake(t *testing.T) {
	t.Parallel()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, "t"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	cl, err := kgo.NewClient(kgo.SeedBrokers(c.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cl.Close)
	adm := kadm.NewClient(cl)
	ctx := context.Background()
	m, err := adm.BrokerMetadata(ctx)
	if err != nil {
		t.Fatal(err)
	}
	broker := m.Brokers[0].NodeID
	dirs, err := describe(ctx, adm, broker)
	if err != nil {
		t.Fatal(err)
	}
	var from string
	for d := range dirs {
		from = d
	}
	moves, err := planMoves(dirs, []string{from}, []string{"/data/2"})
	if err != nil || len(moves) != 2 {
		t.Fatalf("moves %+v, %v", moves, err)
	}
	if err := startMoves(ctx, adm, broker, moves); err != nil {
		t.Fatal(err)
	}
	dirs, err = describe(ctx, adm, broker)
	if err != nil {
		t.Fatal(err)
	}
	if p := progressOf(dirs, []string{from}); p.Left != 0 || p.Moving != 0 || len(dirs["/data/2"].Replicas) != 2 {
		t.Errorf("after the moves: %+v, directories %+v", p, dirs)
	}
	if n, err := outOfSync(ctx, adm, broker); err != nil || n != 0 {
		t.Errorf("out of sync: %d, %v", n, err)
	}
}
