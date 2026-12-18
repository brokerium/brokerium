// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package problems

import (
	"cmp"
	"context"
	"maps"
	"slices"

	"github.com/brokerium/brokerium/ee/monitoring/exposition"
	"github.com/brokerium/brokerium/internal/edition"
)

// MetricName is the metric of the problems on GET /metrics.
const MetricName = "brokerium_cluster_problems"

// collectMetrics returns brokerium_cluster_problems: the problems of every cluster by code and
// severity from the latest evaluations, without the muted ones. Codes without problems have no
// series. It reads no Kafka, and nothing while the license does not cover problems.
func (s *Service) collectMetrics(ctx context.Context) []*exposition.Family {
	if !edition.Allows(edition.Problems) {
		return nil
	}
	clusters, err := s.store.ListClusters(ctx)
	if err != nil {
		s.log.Warn("collecting the metrics of the problems", "error", err)
		return nil
	}
	muted, err := s.mutedProblems(ctx)
	if err != nil {
		s.log.Warn("collecting the metrics of the problems", "error", err)
		return nil
	}
	s.mu.Lock()
	latest := maps.Clone(s.latest)
	s.mu.Unlock()
	family := exposition.NewGauge(MetricName, "Problems of the cluster with a code and a severity, without the muted ones.")
	type key struct{ code, severity string }
	for _, c := range clusters {
		e, ok := latest[c.ID]
		if !ok {
			continue
		}
		counts := map[key]int{}
		for _, f := range e.findings {
			if !muted[c.ID+"/"+f.Fingerprint] {
				counts[key{f.Code, f.Severity}]++
			}
		}
		keys := slices.SortedFunc(maps.Keys(counts), func(a, b key) int {
			return cmp.Or(cmp.Compare(a.code, b.code), cmp.Compare(a.severity, b.severity))
		})
		for _, k := range keys {
			family.Add(float64(counts[k]), "cluster", c.Name, "code", k.code, "severity", k.severity)
		}
	}
	return []*exposition.Family{family}
}
