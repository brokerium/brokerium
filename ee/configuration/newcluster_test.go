// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package configuration

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/store"
)

// kafkaID encodes 16 bytes the way Kafka writes cluster ids.
func kafkaID(last byte) string {
	b := make([]byte, 16)
	b[0], b[15] = 0x5a, last
	return base64.RawURLEncoding.EncodeToString(b)
}

func TestValidKafkaClusterID(t *testing.T) {
	t.Parallel()
	tests := []struct {
		id   string
		want string
	}{
		{nodes.RandomUUID(), ""},
		{"7K6Qjf0GRFOfM4h4aB_tsQ", ""},
		{"-K6Qjf0GRFOfM4h4aB_tsQ", ""},
		{kafkaID(7), ""},
		{"AAAAAAAAAAAAAAAAAAAAAg", ""},
		{"", "is not 22 characters"},
		{"7K6Qjf0GRFOfM4h4aB_ts", "is not 22 characters"},
		{"7K6Qjf0GRFOfM4h4aB_tsQ==", "is not 22 characters"},
		{"7K6Qjf0GRFOfM4h4aB+tsQ", "is not 22 characters"},
		{" 7K6Qjf0GRFOfM4h4aB_tsQ", "is not 22 characters"},
		{"7K6Qjf0GRFOfM4h4aB_tsR", "its last character is A, Q, g or w"},
		{"AAAAAAAAAAAAAAAAAAAAAA", "is the zero id"},
		{"AAAAAAAAAAAAAAAAAAAAAQ", "reserved by Kafka for its metadata topic"},
	}
	for _, tt := range tests {
		err := validKafkaClusterID(tt.id)
		if (tt.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tt.want)) {
			t.Errorf("%q: %v, want %q", tt.id, err, tt.want)
		}
	}
}

func TestKnownKafkaClusterID(t *testing.T) {
	t.Parallel()
	taken, inSettings, onDisk, free := kafkaID(1), kafkaID(2), kafkaID(3), kafkaID(4)
	clusters := []*store.Cluster{
		{ID: "a", Name: "alpha", Provider: store.ProviderExternal, KafkaClusterID: taken},
		{ID: "l", Name: "lab", Provider: store.ProviderDocker, Settings: map[string]any{"kafkaClusterId": inSettings}},
		{ID: "new", Name: "new", Provider: store.ProviderDocker, Settings: map[string]any{"kafkaClusterId": free}},
	}
	hosts := []*store.Node{
		{Name: "kafka-1", Status: json.RawMessage(`{"meta":{"clusterId":"` + onDisk + `","nodeId":1,"formatted":true}}`)},
		{Name: "kafka-2", Status: json.RawMessage(`{"meta":{"clusterId":"` + free + `","nodeId":1,"formatted":false}}`)},
		{Name: "kafka-3", Status: json.RawMessage(`not json`)},
	}
	tests := []struct {
		id, want string
	}{
		{taken, "already the id of the cluster alpha"},
		{inSettings, "already the id of the cluster lab"},
		{onDisk, "the host kafka-1 keeps data of the Kafka cluster"},
		{free, ""},
	}
	for _, tt := range tests {
		err := knownKafkaClusterID(tt.id, "new", clusters, hosts)
		if (tt.want == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tt.want)) {
			t.Errorf("%s: %v, want %q", tt.id, err, tt.want)
		}
	}
}

// newCluster is a cluster that bootstrap-cluster creates with two brokers, as CheckConfiguration
// gets it.
func newCluster(provider string) *store.Cluster {
	return &store.Cluster{ID: "c1", Name: "lab", Provider: provider, Settings: map[string]any{"kafkaVersion": "4.3.1",
		"replicationFactor": float64(2), "minIsr": float64(2), "brokerHeap": "", "controllerHeap": ""}}
}

func TestCheckNewClusterConfiguration(t *testing.T) {
	t.Parallel()
	s := &Service{}
	checked, err := s.CheckConfiguration(newCluster(store.ProviderDocker), []int32{101, 102}, nodes.Configuration{
		Cluster: map[string]string{"auto.create.topics.enable": "TRUE", "num.partitions": " 4 ", "log.retention.ms": "3600000"},
		Brokers: map[int32]map[string]string{101: {"log.cleaner.backoff.ms": "16000"}}, BrokerHeap: "-Xms600m   -Xmx600m"})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"auto.create.topics.enable": "true", "num.partitions": "4", "log.retention.ms": "3600000"}
	if !maps.Equal(checked.Cluster, want) || checked.Brokers[101]["log.cleaner.backoff.ms"] != "16000" ||
		checked.BrokerHeap != "-Xms600m -Xmx600m" || checked.ControllerHeap != "" {
		t.Errorf("checked %+v", checked)
	}

	tests := []struct {
		name     string
		provider string
		cfg      nodes.Configuration
		key      string
		want     string
	}{
		{"a key Brokerium owns", store.ProviderDocker, nodes.Configuration{Cluster: map[string]string{"log.dirs": "/tmp"}}, "log.dirs", "is set by Brokerium"},
		{"a TLS key", store.ProviderAgent, nodes.Configuration{Cluster: map[string]string{"ssl.keystore.type": "PKCS12"}}, "ssl.keystore.type",
			"is set by Brokerium"},
		{"a topic key", store.ProviderDocker, nodes.Configuration{Cluster: map[string]string{"retention.ms": "1"}}, "retention.ms", "is a key of topics"},
		{"an unknown key", store.ProviderDocker, nodes.Configuration{Cluster: map[string]string{"no.such.key": "1"}}, "no.such.key",
			"is not a broker key of Kafka 4.3"},
		{"a value of the wrong type", store.ProviderDocker, nodes.Configuration{Cluster: map[string]string{"num.partitions": "many"}},
			"num.partitions", "must be a whole number"},
		{"a ratio above 1", store.ProviderDocker, nodes.Configuration{Cluster: map[string]string{"log.cleaner.min.cleanable.ratio": "1.5"}},
			"log.cleaner.min.cleanable.ratio", "must be from 0 to 1"},
		{"more replicas than brokers", store.ProviderDocker, nodes.Configuration{Cluster: map[string]string{"default.replication.factor": "3"}},
			"default.replication.factor", "more than the 2 broker(s)"},
		{"a replication factor below the minimum of Brokerium", store.ProviderAgent,
			nodes.Configuration{Cluster: map[string]string{"default.replication.factor": "1"}}, "default.replication.factor",
			"min.insync.replicas 2 is more than default.replication.factor 1"},
		{"a value of a broker the cluster does not get", store.ProviderDocker,
			nodes.Configuration{Brokers: map[int32]map[string]string{7: {"log.cleaner.backoff.ms": "1"}}}, "", "broker 7"},
		{"a static key for one broker", store.ProviderDocker,
			nodes.Configuration{Brokers: map[int32]map[string]string{101: {"num.partitions": "2"}}}, "num.partitions", "set it for the whole cluster"},
		{"a heap larger at start than at most", store.ProviderDocker, nodes.Configuration{BrokerHeap: "-Xms2g -Xmx1g"}, "brokerHeap",
			"-Xms is larger than -Xmx"},
		{"a small controller heap", store.ProviderAgent, nodes.Configuration{ControllerHeap: "-Xms128m -Xmx128m"}, "controllerHeap",
			"at least 256m"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := s.CheckConfiguration(newCluster(tt.provider), []int32{101, 102}, tt.cfg)
			var invalid *InvalidError
			if !errors.As(err, &invalid) || len(invalid.Problems) != 1 || invalid.Problems[0].Key != tt.key ||
				!strings.Contains(invalid.Problems[0].Message, tt.want) {
				t.Errorf("%v, want a problem of %q with %q", err, tt.key, tt.want)
			}
		})
	}
}

func TestNewClusterView(t *testing.T) {
	t.Parallel()
	brokerium := func(v *NewClusterView, key string) string {
		for _, k := range v.Keys {
			if k.Name == key && k.Brokerium != nil {
				return k.Brokerium.Value + " " + k.Brokerium.Source
			}
		}
		return ""
	}
	docker, err := newClusterView("4.3.1", store.ProviderDocker, 2)
	if err != nil {
		t.Fatal(err)
	}
	if docker.Release.Line != "4.3" || !docker.Release.Exact || len(docker.Sections) != len(sections) || len(docker.Keys) < 300 {
		t.Errorf("release %+v, %d sections, %d keys", docker.Release, len(docker.Sections), len(docker.Keys))
	}
	for key, want := range map[string]string{"num.partitions": "6 lab", "log.segment.bytes": "16777216 lab",
		"default.replication.factor": "2 reliability", "min.insync.replicas": "2 reliability",
		"offsets.topic.replication.factor": "2 reliability", "auto.create.topics.enable": "false reliability"} {
		if got := brokerium(docker, key); got != want {
			t.Errorf("Docker, two brokers: %s = %q, want %q", key, got, want)
		}
	}
	if docker.DefaultHeaps != (Heaps{Broker: "-Xmx512m -Xms512m", Controller: "-Xmx384m -Xms384m", Source: nodes.SourceLab}) {
		t.Errorf("default heaps of Docker clusters %+v", docker.DefaultHeaps)
	}
	i := slices.IndexFunc(docker.Keys, func(k KeyView) bool { return k.Name == "log.dirs" })
	if i < 0 || docker.Keys[i].Owned == "" || docker.Keys[i].Current == nil {
		t.Errorf("log.dirs is a key Brokerium owns: %+v", docker.Keys[i])
	}

	agent, err := newClusterView("4.4.0", store.ProviderAgent, 1)
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{"num.partitions": "", "default.replication.factor": "1 reliability", "min.insync.replicas": "1 reliability"} {
		if got := brokerium(agent, key); got != want {
			t.Errorf("agents, one broker: %s = %q, want %q", key, got, want)
		}
	}
	if agent.DefaultHeaps != (Heaps{Broker: "-Xmx1g -Xms1g", Controller: "-Xmx1g -Xms1g"}) {
		t.Errorf("default heaps of agent clusters %+v", agent.DefaultHeaps)
	}
	if later, err := newClusterView("9.1.0", store.ProviderAgent, 3); err != nil || later.Release.Exact || later.Release.Note == "" {
		t.Errorf("a release without a catalog: %+v %v", later, err)
	}

	for query, want := range map[string]int{
		"version=4.3.1&provider=docker&brokers=2": http.StatusOK,
		"version=4.3.1&provider=agent":            http.StatusOK,
		"version=4.3&provider=docker":             http.StatusBadRequest,
		"version=4.3.1&provider=strimzi":          http.StatusBadRequest,
		"version=4.3.1&provider=agent&brokers=0":  http.StatusBadRequest,
		"version=3.4.0&provider=agent":            http.StatusConflict,
	} {
		rec := httptest.NewRecorder()
		(&handlers{}).newCluster(rec, httptest.NewRequest(http.MethodGet, "/api/v1/configuration/new-cluster?"+query, nil))
		if rec.Code != want {
			t.Errorf("%s: %d %s, want %d", query, rec.Code, rec.Body, want)
		}
	}
}

func TestCheckKafkaClusterIDOfKnownClusters(t *testing.T) {
	t.Parallel()
	url := os.Getenv("BROKERIUM_TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set BROKERIUM_TEST_DATABASE_URL to a PostgreSQL database to run the tests with a store")
	}
	ctx := t.Context()
	st, err := store.Open(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	if err := st.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	taken := nodes.RandomUUID()
	c := &store.Cluster{Name: "known-id-" + store.NewID(), BootstrapServers: []string{"localhost:1"}, KafkaClusterID: taken}
	if err := st.CreateCluster(ctx, c); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.DeleteCluster(context.Background(), c.ID) })
	s := &Service{Store: st}
	var invalid *InvalidError
	if err := s.CheckKafkaClusterID(ctx, "new", taken); !errors.As(err, &invalid) || invalid.Problems[0].Key != keyKafkaClusterID ||
		!strings.Contains(err.Error(), "already the id of the cluster "+c.Name) {
		t.Errorf("the id of %s: %v", c.Name, err)
	}
	if err := s.CheckKafkaClusterID(ctx, c.ID, taken); err != nil {
		t.Errorf("the id of the new cluster itself: %v", err)
	}
	if err := s.CheckKafkaClusterID(ctx, "new", nodes.RandomUUID()); err != nil {
		t.Errorf("a free id: %v", err)
	}
	if err := s.CheckKafkaClusterID(ctx, "new", "short"); !errors.As(err, &invalid) || invalid.Problems[0].Key != keyKafkaClusterID {
		t.Errorf("an invalid id: %v", err)
	}
}
