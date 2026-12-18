// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package store

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"maps"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestKafkaConfiguration(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	c := &Cluster{Name: "test-config-" + NewID(), Provider: ProviderAgent,
		Settings: map[string]any{"brokerHeap": "-Xmx512m -Xms512m", "owner": "team-a"}}
	if err := s.CreateCluster(ctx, c); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.DeleteCluster(context.Background(), c.ID) })

	empty, err := s.GetKafkaConfiguration(ctx, c.ID)
	if err != nil || empty.Revision != 0 || len(empty.Cluster) != 0 || len(empty.Brokers) != 0 {
		t.Fatalf("configuration of a new cluster = %+v, %v; want an empty one of revision 0", empty, err)
	}

	first := &KafkaConfiguration{ClusterID: c.ID, UpdatedBy: "alice",
		Cluster: map[string]string{"log.retention.ms": "86400000", "num.partitions": "3"},
		Brokers: map[int32]map[string]string{101: {"num.io.threads": "16"}, 102: {}}}
	if err := s.SaveKafkaConfiguration(ctx, first, 0, map[string]any{"brokerHeap": "-Xmx1g -Xms1g", "owner": nil}); err != nil {
		t.Fatal(err)
	}
	if first.Revision != 1 || first.UpdatedAt.IsZero() {
		t.Errorf("after the first save: revision %d, updated at %s", first.Revision, first.UpdatedAt)
	}
	got, err := s.GetKafkaConfiguration(ctx, c.ID)
	if err != nil {
		t.Fatal(err)
	}
	wantBrokers := map[int32]map[string]string{101: {"num.io.threads": "16"}}
	if !maps.Equal(got.Cluster, first.Cluster) || !reflect.DeepEqual(got.Brokers, wantBrokers) || got.Revision != 1 ||
		got.UpdatedBy != "alice" {
		t.Errorf("stored configuration %+v, want %+v with brokers %v", got, first, wantBrokers)
	}
	stored, err := s.GetCluster(ctx, c.ID)
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]any{"brokerHeap": "-Xmx1g -Xms1g"}; !reflect.DeepEqual(stored.Settings, want) {
		t.Errorf("settings after the save = %v, want %v", stored.Settings, want)
	}

	stale := &KafkaConfiguration{ClusterID: c.ID, Cluster: map[string]string{"num.partitions": "1"}}
	for _, expect := range []int64{0, 2} {
		if err := s.SaveKafkaConfiguration(ctx, stale, expect, nil); !errors.Is(err, ErrConflict) {
			t.Errorf("saving a change of revision %d over revision 1: %v, want ErrConflict", expect, err)
		}
	}
	second := &KafkaConfiguration{ClusterID: c.ID, UpdatedBy: "bob", Cluster: map[string]string{"num.partitions": "1"}}
	if err := s.SaveKafkaConfiguration(ctx, second, 1, nil); err != nil || second.Revision != 2 {
		t.Fatalf("second save: revision %d, %v", second.Revision, err)
	}
	if got, err := s.GetKafkaConfiguration(ctx, c.ID); err != nil || len(got.Brokers) != 0 || got.Cluster["num.partitions"] != "1" ||
		got.Logging != nil {
		t.Errorf("after the second save: %+v, %v", got, err)
	}
	limits := &KafkaConfiguration{ClusterID: c.ID, UpdatedBy: "carol", Cluster: second.Cluster,
		Logging: &LogLimits{MaxAgeDays: 3, MaxFiles: 24}}
	if err := s.SaveKafkaConfiguration(ctx, limits, 2, nil); err != nil {
		t.Fatal(err)
	}
	if got, err := s.GetKafkaConfiguration(ctx, c.ID); err != nil || got.Logging == nil || *got.Logging != (LogLimits{MaxAgeDays: 3, MaxFiles: 24}) {
		t.Errorf("log limits after the third save: %+v, %v", got, err)
	}
	limits.Logging = &LogLimits{MaxAgeDays: 0, MaxFiles: 24}
	if err := s.SaveKafkaConfiguration(ctx, limits, 3, nil); err == nil {
		t.Error("saving log limits of 0 days was accepted")
	}
	limits.Logging = nil
	if err := s.SaveKafkaConfiguration(ctx, limits, 3, nil); err != nil {
		t.Fatal(err)
	}
	if got, err := s.GetKafkaConfiguration(ctx, c.ID); err != nil || got.Logging != nil || got.Revision != 4 {
		t.Errorf("log limits after resetting them: %+v, %v", got, err)
	}

	missing := &KafkaConfiguration{ClusterID: NewID()}
	if err := s.SaveKafkaConfiguration(ctx, missing, 0, nil); !errors.Is(err, ErrNotFound) {
		t.Errorf("saving the configuration of a cluster that does not exist: %v, want ErrNotFound", err)
	}
	if err := s.DeleteCluster(ctx, c.ID); err != nil {
		t.Fatal(err)
	}
	if got, err := s.GetKafkaConfiguration(ctx, c.ID); err != nil || got.Revision != 0 {
		t.Errorf("the configuration outlived its cluster: %+v, %v", got, err)
	}
}

// TestKafkaConfigurationMigration applies the migrations before 0009 to an empty schema, adds the
// clusters of an installation before 0.5.0 and checks what 0009 makes of them.
func TestKafkaConfigurationMigration(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	schema := "migration_" + NewID()
	if _, err := s.Pool.Exec(ctx, `CREATE SCHEMA `+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = s.Pool.Exec(context.Background(), `DROP SCHEMA `+schema+` CASCADE`) })
	cfg, err := pgxpool.ParseConfig(os.Getenv("BROKERIUM_TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	names, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(names)
	exec := func(name string) {
		t.Helper()
		sql, err := migrations.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	const target = "migrations/0009_kafka_configuration.sql"
	if !slices.Contains(names, target) {
		t.Fatalf("%s is missing from %v", target, names)
	}
	for _, name := range names {
		if name < target {
			exec(name)
		}
	}

	clusters := []struct {
		id, provider, settings string
		// nodes are the roles of the nodes of the cluster; an adopted node is "broker:adopted".
		nodes []string
	}{
		{"agent-rendered", ProviderAgent, `{"replicationFactor": 3, "minIsr": 2}`, []string{"controller", "broker", ""}},
		{"agent-heap", ProviderAgent, `{"brokerHeap": "-Xmx2g -Xms2g"}`, []string{"combined"}},
		{"agent-adopted", ProviderAgent, `{}`, []string{"broker:adopted"}},
		{"agent-mixed", ProviderAgent, `{}`, []string{"broker:adopted", "broker"}},
		{"agent-empty", ProviderAgent, `{}`, nil},
		{"docker", ProviderDocker, `{}`, []string{"controller", "broker"}},
		{"external", ProviderExternal, `{}`, nil},
	}
	for _, c := range clusters {
		if _, err := pool.Exec(ctx, `INSERT INTO clusters (id, name, provider, bootstrap_servers, settings) VALUES ($1, $1, $2, '{}', $3)`,
			c.id, c.provider, c.settings); err != nil {
			t.Fatal(err)
		}
		for i, role := range c.nodes {
			status := `{}`
			if r, ok := strings.CutSuffix(role, ":adopted"); ok {
				role, status = r, `{"adopted": true}`
			}
			if _, err := pool.Exec(ctx, `INSERT INTO nodes (id, name, cluster_id, role, kafka_node_id, status) VALUES ($1, $1, $2, $3, $4, $5)`,
				c.id+"-"+string(rune('a'+i)), c.id, role, 100+i, status); err != nil {
				t.Fatal(err)
			}
		}
	}
	exec(target)

	legacy := map[string]string{"num.partitions": "6", "group.initial.rebalance.delay.ms": "0", "log.segment.bytes": "16777216"}
	labHeap := map[string]any{"brokerHeap": "-Xmx512m -Xms512m", "controllerHeap": "-Xmx384m -Xms384m"}
	tests := []struct {
		cluster  string
		values   map[string]string
		settings map[string]any
	}{
		{"agent-rendered", legacy, merged(map[string]any{"replicationFactor": 3.0, "minIsr": 2.0}, labHeap)},
		{"agent-heap", legacy, map[string]any{"brokerHeap": "-Xmx2g -Xms2g", "controllerHeap": "-Xmx384m -Xms384m"}},
		{"agent-adopted", nil, map[string]any{}},
		{"agent-mixed", legacy, labHeap},
		{"agent-empty", nil, map[string]any{}},
		{"docker", nil, map[string]any{}},
		{"external", nil, map[string]any{}},
	}
	for _, tt := range tests {
		var raw, settings []byte
		var revision int64
		err := pool.QueryRow(ctx, `SELECT cluster_values, revision FROM kafka_configurations WHERE cluster_id = $1`, tt.cluster).
			Scan(&raw, &revision)
		var values map[string]string
		if err == nil {
			_ = json.Unmarshal(raw, &values)
		}
		if !maps.Equal(values, tt.values) || (tt.values != nil && revision != 1) {
			t.Errorf("%s: configuration %v of revision %d (%v), want %v", tt.cluster, values, revision, err, tt.values)
		}
		if err := pool.QueryRow(ctx, `SELECT settings FROM clusters WHERE id = $1`, tt.cluster).Scan(&settings); err != nil {
			t.Fatal(err)
		}
		var got map[string]any
		_ = json.Unmarshal(settings, &got)
		if !reflect.DeepEqual(got, tt.settings) {
			t.Errorf("%s: settings %v, want %v", tt.cluster, got, tt.settings)
		}
	}
}

func merged(a, b map[string]any) map[string]any {
	out := maps.Clone(a)
	maps.Copy(out, b)
	return out
}
