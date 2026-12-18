// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"encoding/json"
	"maps"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/store"
)

func adoptedAt(dirs string) func(*store.Node) {
	return func(n *store.Node) {
		n.Status = json.RawMessage(`{"adopted": true, "paths": {"dataDirs": [` + dirs + `], "logDir": "/var/lib/brokerium-agent/logs"}}`)
	}
}

func TestRenderTakeover(t *testing.T) {
	t.Parallel()
	c := &store.Cluster{ID: "c1", Provider: store.ProviderAgent, Settings: map[string]any{"quorum": "static", "kafkaVersion": "3.9.1",
		"replicationFactor": 1, "minIsr": 1}}
	ctl := host("n1", "kafka-c1", runs("c1", RoleController, 1), adoptedAt(`"/data/meta"`))
	broker := host("n2", "kafka-b1", runs("c1", RoleBroker, 101), adoptedAt(`"/data/k1", "/data/k2"`))
	cfg := &store.KafkaConfiguration{Cluster: map[string]string{"log.retention.hours": "72"},
		Brokers: map[int32]map[string]string{101: {"num.io.threads": "16"}, 1: {"num.io.threads": "4", "log.segment.bytes": "536870912"}}}
	list := []*store.Node{ctl, broker}
	got, err := RenderTakeover(c, list, broker, cfg, "kafka-b1.internal", "r1")
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"node.id": "101", "process.roles": "broker", "log.dirs": "/data/k1,/data/k2", "broker.rack": "r1",
		"controller.quorum.voters": "1@kafka-c1.example.com:9093", "advertised.listeners": "PLAINTEXT://kafka-b1.internal:9092",
		"listeners": "PLAINTEXT://0.0.0.0:9092", "log.retention.hours": "72", "num.io.threads": "16", "default.replication.factor": "1"}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("broker: %s = %q, want %q", k, got[k], v)
		}
	}
	ctlProps, err := RenderTakeover(c, list, ctl, cfg, "kafka-c1.example.com", "")
	if err != nil {
		t.Fatal(err)
	}
	if ctlProps["num.io.threads"] != "4" || ctlProps["log.segment.bytes"] != "536870912" || ctlProps["log.dirs"] != "/data/meta" {
		t.Errorf("controller: %v", ctlProps)
	}
	secure := &store.Cluster{ID: "c1", Provider: store.ProviderAgent, Settings: maps.Clone(c.Settings)}
	secure.Settings["listeners"] = map[string]any{"clients": []any{map[string]any{"name": "SASL_SSL", "port": 9094, "protocol": "SASL_SSL",
		"mechanisms": []any{"SCRAM-SHA-512"}}}, "interBroker": "SASL_SSL", "controller": map[string]any{"name": "CONTROLLER", "port": 9093,
		"protocol": "PLAINTEXT"}}
	if _, err := RenderTakeover(secure, list, broker, cfg, "kafka-b1.internal", ""); err == nil || !strings.Contains(err.Error(), "TLS or SASL") {
		t.Errorf("a cluster with SASL listeners: %v", err)
	}
}
