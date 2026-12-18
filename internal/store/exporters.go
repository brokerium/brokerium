// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package store

import (
	"context"
	"time"
)

// Binds of a JMX exporter.
const (
	// ExporterBindAll listens on every address of the host.
	ExporterBindAll = "all"
	// ExporterBindNode listens on the address the node advertises.
	ExporterBindNode = "node"
)

// JMXExporter is the Prometheus JMX exporter that Brokerium runs on the nodes of a cluster.
type JMXExporter struct {
	ClusterID string    `json:"clusterId"`
	Version   string    `json:"version"`
	Port      int       `json:"port"`
	Bind      string    `json:"bind"`
	UpdatedBy string    `json:"updatedBy"`
	UpdatedAt time.Time `json:"updatedAt"`
}

const exporterColumns = `cluster_id, version, port, bind, updated_by, updated_at`

func scanExporter(row scanner) (*JMXExporter, error) {
	var e JMXExporter
	if err := row.Scan(&e.ClusterID, &e.Version, &e.Port, &e.Bind, &e.UpdatedBy, &e.UpdatedAt); err != nil {
		return nil, notFound(err)
	}
	return &e, nil
}

// GetJMXExporter returns the JMX exporter of a cluster, or ErrNotFound when it runs none.
func (s *Store) GetJMXExporter(ctx context.Context, clusterID string) (*JMXExporter, error) {
	return scanExporter(s.Pool.QueryRow(ctx, `SELECT `+exporterColumns+` FROM jmx_exporters WHERE cluster_id=$1`, clusterID))
}

// ListJMXExporters returns the JMX exporters of all clusters.
func (s *Store) ListJMXExporters(ctx context.Context) ([]*JMXExporter, error) {
	rows, err := s.Pool.Query(ctx, `SELECT `+exporterColumns+` FROM jmx_exporters ORDER BY cluster_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*JMXExporter
	for rows.Next() {
		e, err := scanExporter(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// SetJMXExporter stores the JMX exporter of a cluster; ErrNotFound when the cluster does not exist.
func (s *Store) SetJMXExporter(ctx context.Context, e *JMXExporter) error {
	err := s.Pool.QueryRow(ctx, `INSERT INTO jmx_exporters (cluster_id, version, port, bind, updated_by)
		SELECT id, $2, $3, $4, $5 FROM clusters WHERE id=$1
		ON CONFLICT (cluster_id) DO UPDATE SET version=EXCLUDED.version, port=EXCLUDED.port, bind=EXCLUDED.bind,
		updated_by=EXCLUDED.updated_by, updated_at=now() RETURNING updated_at`,
		e.ClusterID, e.Version, e.Port, e.Bind, e.UpdatedBy).Scan(&e.UpdatedAt)
	return notFound(err)
}

// DeleteJMXExporter forgets the JMX exporter of a cluster; forgetting a missing one is no error.
func (s *Store) DeleteJMXExporter(ctx context.Context, clusterID string) error {
	_, err := s.Pool.Exec(ctx, `DELETE FROM jmx_exporters WHERE cluster_id=$1`, clusterID)
	return err
}
