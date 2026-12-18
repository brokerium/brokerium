// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// KafkaConfiguration is the desired Kafka configuration of a cluster (ADR 0025).
type KafkaConfiguration struct {
	ClusterID string `json:"clusterId"`
	// Cluster holds values of broker keys for the whole cluster.
	Cluster map[string]string `json:"cluster"`
	// Brokers holds values of broker keys for single brokers, by node id.
	Brokers map[int32]map[string]string `json:"brokers"`
	// Logging limits the rolled files of the Kafka application logs of the nodes; nil keeps the
	// defaults.
	Logging *LogLimits `json:"logging,omitempty"`
	// Revision counts the saved changes; a cluster without a saved configuration has revision 0.
	Revision  int64     `json:"revision"`
	UpdatedBy string    `json:"updatedBy"`
	UpdatedAt time.Time `json:"updatedAt,omitzero"`
}

// LogLimits bound the rolled files of every Kafka application log: they are kept MaxAgeDays days,
// and at most MaxFiles of each log.
type LogLimits struct {
	MaxAgeDays int32 `json:"maxAgeDays"`
	MaxFiles   int32 `json:"maxFiles"`
}

// GetKafkaConfiguration returns the desired configuration of a cluster; a cluster without one has
// an empty configuration of revision 0.
func (s *Store) GetKafkaConfiguration(ctx context.Context, clusterID string) (*KafkaConfiguration, error) {
	cfg := &KafkaConfiguration{ClusterID: clusterID, Cluster: map[string]string{}, Brokers: map[int32]map[string]string{}}
	var clusterValues, brokerValues []byte
	var maxAgeDays, maxFiles *int32
	err := s.Pool.QueryRow(ctx, `SELECT cluster_values, broker_values, log_max_age_days, log_max_files, revision, updated_by,
		updated_at FROM kafka_configurations WHERE cluster_id = $1`, clusterID).
		Scan(&clusterValues, &brokerValues, &maxAgeDays, &maxFiles, &cfg.Revision, &cfg.UpdatedBy, &cfg.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return cfg, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal(clusterValues, &cfg.Cluster); err != nil {
		return nil, fmt.Errorf("configuration of cluster %s: %w", clusterID, err)
	}
	if err := json.Unmarshal(brokerValues, &cfg.Brokers); err != nil {
		return nil, fmt.Errorf("configuration of cluster %s: %w", clusterID, err)
	}
	if cfg.Cluster == nil {
		cfg.Cluster = map[string]string{}
	}
	if cfg.Brokers == nil {
		cfg.Brokers = map[int32]map[string]string{}
	}
	if maxAgeDays != nil && maxFiles != nil {
		cfg.Logging = &LogLimits{MaxAgeDays: *maxAgeDays, MaxFiles: *maxFiles}
	}
	return cfg, nil
}

// SaveKafkaConfiguration stores the configuration of a cluster that was changed from revision
// expect, and merges settings into the settings of the cluster, where a nil value removes a key.
// It sets the new revision and returns ErrConflict when the stored revision is no longer expect.
func (s *Store) SaveKafkaConfiguration(ctx context.Context, cfg *KafkaConfiguration, expect int64, settings map[string]any) error {
	clusterValues, err := json.Marshal(nonNilMap(cfg.Cluster))
	if err != nil {
		return err
	}
	brokers := map[int32]map[string]string{}
	for id, values := range cfg.Brokers {
		if len(values) > 0 {
			brokers[id] = values
		}
	}
	brokerValues, err := json.Marshal(brokers)
	if err != nil {
		return err
	}
	var maxAgeDays, maxFiles *int32
	if cfg.Logging != nil {
		maxAgeDays, maxFiles = &cfg.Logging.MaxAgeDays, &cfg.Logging.MaxFiles
	}
	tx, err := s.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.WithoutCancel(ctx)) //nolint:errcheck // a no-op after Commit
	var row pgx.Row
	if expect == 0 {
		row = tx.QueryRow(ctx, `INSERT INTO kafka_configurations (cluster_id, cluster_values, broker_values, log_max_age_days,
			log_max_files, updated_by) VALUES ($1, $2, $3, $4, $5, $6) RETURNING revision, updated_at`,
			cfg.ClusterID, clusterValues, brokerValues, maxAgeDays, maxFiles, cfg.UpdatedBy)
	} else {
		row = tx.QueryRow(ctx, `UPDATE kafka_configurations SET cluster_values = $2, broker_values = $3, log_max_age_days = $4,
			log_max_files = $5, updated_by = $6, revision = revision + 1, updated_at = now()
			WHERE cluster_id = $1 AND revision = $7 RETURNING revision, updated_at`,
			cfg.ClusterID, clusterValues, brokerValues, maxAgeDays, maxFiles, cfg.UpdatedBy, expect)
	}
	var revision int64
	var updatedAt time.Time
	if err := row.Scan(&revision, &updatedAt); err != nil {
		return configurationErr(err)
	}
	if len(settings) > 0 {
		var removed []string
		set := map[string]any{}
		for _, key := range slices.Sorted(maps.Keys(settings)) {
			if settings[key] == nil {
				removed = append(removed, key)
			} else {
				set[key] = settings[key]
			}
		}
		raw, err := json.Marshal(set)
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE clusters SET settings = (settings - $2::text[]) || $3::jsonb, updated_at = now()
			WHERE id = $1`, cfg.ClusterID, nonNilStrings(removed), raw)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	cfg.Revision, cfg.UpdatedAt = revision, updatedAt
	return nil
}

// configurationErr maps the errors of saving a configuration: a revision that moved on and a
// configuration that another save created first are conflicts, a cluster that does not exist is
// not found.
func configurationErr(err error) error {
	var pgErr *pgconn.PgError
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return ErrConflict
	case errors.As(err, &pgErr) && pgErr.Code == "23505":
		return ErrConflict
	case errors.As(err, &pgErr) && pgErr.Code == "23503":
		return ErrNotFound
	}
	return err
}
