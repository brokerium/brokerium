// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package api

import (
	"context"
	"net/http"

	"github.com/brokerium/brokerium/internal/kafkacompat"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/store"
)

// UpgradeAdvisor lists the Kafka releases and tells which ones a cluster can be upgraded to.
type UpgradeAdvisor interface {
	KafkaReleases(ctx context.Context) kafkacompat.ReleaseList
	UpgradeTargets(ctx context.Context, clusterID, version string) (*nodes.UpgradeReport, error)
}

// UpgradesAPI exposes the Kafka releases and the upgrade targets of clusters (ADR 0029).
type UpgradesAPI struct {
	Advisor UpgradeAdvisor
}

// Register adds the routes.
func (a *UpgradesAPI) Register(s *Server) {
	s.Route("GET /api/v1/kafka-releases", store.RoleViewer, a.handleReleases)
	s.Route("GET /api/v1/clusters/{id}/upgrade-targets", store.RoleViewer, a.handleTargets)
}

func (a *UpgradesAPI) handleReleases(w http.ResponseWriter, r *http.Request) {
	WriteJSON(w, http.StatusOK, a.Advisor.KafkaReleases(r.Context()))
}

func (a *UpgradesAPI) handleTargets(w http.ResponseWriter, r *http.Request) {
	version := r.URL.Query().Get("version")
	if _, ok := kafkacompat.ParseVersion(version); version != "" && !ok {
		WriteError(w, http.StatusBadRequest, "bad_request", "version must be a Kafka release x.y.z such as "+nodes.DefaultKafkaVersion)
		return
	}
	report, err := a.Advisor.UpgradeTargets(r.Context(), r.PathValue("id"), version)
	if err != nil {
		WriteStoreError(w, err)
		return
	}
	WriteJSON(w, http.StatusOK, report)
}
