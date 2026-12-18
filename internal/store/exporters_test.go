// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package store

import (
	"context"
	"errors"
	"slices"
	"testing"
)

func TestJMXExporters(t *testing.T) {
	s := testStore(t)
	ctx := context.Background()
	c := &Cluster{Name: "test-exporter-" + NewID(), Provider: ProviderAgent}
	if err := s.CreateCluster(ctx, c); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.DeleteCluster(context.Background(), c.ID) })
	if _, err := s.GetJMXExporter(ctx, c.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("GetJMXExporter of a cluster without one = %v, want ErrNotFound", err)
	}
	e := &JMXExporter{ClusterID: c.ID, Version: "1.7.0", Port: 9141, Bind: ExporterBindAll, UpdatedBy: "alice"}
	if err := s.SetJMXExporter(ctx, e); err != nil || e.UpdatedAt.IsZero() {
		t.Fatalf("SetJMXExporter = %v, updated at %v", err, e.UpdatedAt)
	}
	if err := s.SetJMXExporter(ctx, &JMXExporter{ClusterID: c.ID, Version: "1.7.0", Port: 7071, Bind: ExporterBindNode,
		UpdatedBy: "bob"}); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetJMXExporter(ctx, c.ID)
	if err != nil || got.Port != 7071 || got.Bind != ExporterBindNode || got.Version != "1.7.0" || got.UpdatedBy != "bob" {
		t.Errorf("after the second SetJMXExporter: %+v, %v", got, err)
	}
	all, err := s.ListJMXExporters(ctx)
	if err != nil || !slices.ContainsFunc(all, func(x *JMXExporter) bool { return x.ClusterID == c.ID && x.Port == 7071 }) {
		t.Errorf("ListJMXExporters = %v, %v", all, err)
	}
	if err := s.SetJMXExporter(ctx, &JMXExporter{ClusterID: c.ID, Version: "1.7.0", Port: 9141, Bind: "everywhere"}); err == nil {
		t.Error("an unknown bind was stored")
	}
	if err := s.SetJMXExporter(ctx, &JMXExporter{ClusterID: NewID(), Version: "1.7.0", Port: 9141, Bind: ExporterBindAll}); !errors.Is(err, ErrNotFound) {
		t.Errorf("the exporter of a cluster that does not exist: %v, want ErrNotFound", err)
	}
	if err := s.DeleteJMXExporter(ctx, c.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteJMXExporter(ctx, c.ID); err != nil {
		t.Errorf("forgetting a missing exporter: %v", err)
	}
	if _, err := s.GetJMXExporter(ctx, c.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("GetJMXExporter after DeleteJMXExporter = %v, want ErrNotFound", err)
	}
	if err := s.SetJMXExporter(ctx, e); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteCluster(ctx, c.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetJMXExporter(ctx, c.ID); !errors.Is(err, ErrNotFound) {
		t.Errorf("the exporter outlived its cluster: %v", err)
	}
}
