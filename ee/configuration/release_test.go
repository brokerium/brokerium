// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package configuration

import (
	"errors"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/store"
)

func TestReleaseOf(t *testing.T) {
	t.Parallel()
	// brokers report releases such as 4.3.1 through their agents and estimate the others.
	brokers := func(versions ...string) *kafka.Snapshot {
		s := &kafka.Snapshot{}
		for i, v := range versions {
			s.Brokers = append(s.Brokers, kafka.Broker{ID: int32(101 + i), Version: v, VersionExact: strings.Count(v, ".") == 2})
		}
		s.Summarize()
		return s
	}
	agent := &store.Cluster{Provider: store.ProviderAgent, Settings: map[string]any{"kafkaVersion": "4.3.1"}}
	external := &store.Cluster{Provider: store.ProviderExternal}
	tests := []struct {
		name    string
		cluster *store.Cluster
		snap    *kafka.Snapshot
		line    string
		exact   bool
		note    string
		err     string
	}{
		{name: "the release an agent reports", cluster: external, snap: brokers("4.3.1"), line: "4.3", exact: true},
		{name: "the settings of an agent cluster without brokers", cluster: agent, line: "4.3", exact: true},
		{name: "the settings of an agent cluster over an estimate", cluster: agent, snap: brokers("4.2"), line: "4.3", exact: true},
		{name: "the agents of an agent cluster during an upgrade", cluster: agent, snap: brokers("4.4.0", "4.3.1"), line: "4.3",
			note: "different Kafka releases"},
		{name: "a minor release from the protocol", cluster: external, snap: brokers("3.7"), line: "3.7", exact: true},
		{name: "a release newer than the catalogs", cluster: external, snap: brokers("4.10.0"), line: "4.4",
			note: "no catalog of Kafka 4.10.0; the keys and defaults are those of Kafka 4.4, the closest older release"},
		{name: "a release or later", cluster: external, snap: brokers("4.4 or later"), line: "4.4",
			note: "The brokers run Kafka 4.4 or later, as Brokerium tells from the protocol versions"},
		{name: "a range that reaches 3.5", cluster: external, snap: brokers("3.4 to 3.5"), line: "3.5", note: "Kafka 3.4 to 3.5"},
		{name: "brokers on two releases", cluster: external, snap: brokers("4.3.1", "4.2.0"), line: "4.2",
			note: "different Kafka releases; the keys and defaults are those of Kafka 4.2, the oldest"},
		{name: "before 3.5", cluster: external, snap: brokers("3.4"), err: "covers Kafka 3.5 and later, and this cluster runs Kafka 3.4"},
		{name: "unknown", cluster: external, snap: brokers(""), err: "no broker has told its Kafka version"},
		{name: "unreachable", cluster: external, err: "no broker has told its Kafka version"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cat, rel, err := releaseOf(tt.cluster, &cluster.View{Snapshot: tt.snap})
			if tt.err != "" {
				if !errors.Is(err, ErrVersion) || !strings.Contains(err.Error(), tt.err) {
					t.Fatalf("releaseOf = %v, want ErrVersion with %q", err, tt.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cat.Line != tt.line || rel.Line != tt.line || rel.Exact != tt.exact || !strings.Contains(rel.Note, tt.note) ||
				(tt.note == "") != (rel.Note == "") {
				t.Errorf("catalog %s, release %+v; want line %s, exact %t, note %q", cat.Line, rel, tt.line, tt.exact, tt.note)
			}
		})
	}
}
