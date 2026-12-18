// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package brokerdefaults

import (
	"errors"
	"maps"
	"net/http"
	"slices"

	"github.com/brokerium/brokerium/internal/api"
	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/store"
)

// Routes returns the HTTP routes of the cluster-wide broker configuration; the caller adds the
// license check.
func Routes(s *api.Server) []api.Route {
	h := &handlers{capable: s.Capable, audit: s.Audit}
	return []api.Route{
		{Pattern: "GET /api/v1/clusters/{id}/brokers/default/configs", Role: store.RoleViewer, Handler: h.get},
		{Pattern: "PATCH /api/v1/clusters/{id}/brokers/default/configs", Role: store.RoleOperator, Handler: h.patch},
	}
}

type handlers struct {
	capable func(w http.ResponseWriter, r *http.Request, capability string) (*kafka.Client, *cluster.View, bool)
	audit   func(r *http.Request, action, clusterID, target string, detail any, result error)
}

// writeError answers with the status that matches an error of the cluster-wide configuration.
func writeError(w http.ResponseWriter, err error) {
	var readOnly *ReadOnlyError
	switch {
	case errors.Is(err, ErrBadChange):
		api.WriteError(w, http.StatusBadRequest, "bad_request", err.Error())
	case errors.As(err, &readOnly):
		api.WriteError(w, http.StatusBadRequest, "read_only_config", err.Error())
	default:
		api.KafkaError(w, err)
	}
}

// liveBroker returns the lowest id of a live broker; any broker answers for the whole cluster.
func liveBroker(w http.ResponseWriter, v *cluster.View) (int32, bool) {
	if v.Snapshot == nil {
		api.WriteError(w, http.StatusBadGateway, "unreachable", v.Error)
		return 0, false
	}
	var live []int32
	for _, b := range v.Snapshot.Brokers {
		if b.Alive && !b.Fenced {
			live = append(live, b.ID)
		}
	}
	if len(live) == 0 {
		api.WriteError(w, http.StatusConflict, "broker_offline", "no live broker to read the cluster-wide configuration from")
		return 0, false
	}
	return slices.Min(live), true
}

func (h *handlers) get(w http.ResponseWriter, r *http.Request) {
	cl, v, ok := h.capable(w, r, "")
	if !ok {
		return
	}
	broker, ok := liveBroker(w, v)
	if !ok {
		return
	}
	ctx, cancel := api.RequestTimeout(r)
	defer cancel()
	d, err := Describe(ctx, cl, broker)
	if err != nil {
		writeError(w, err)
		return
	}
	api.WriteJSON(w, http.StatusOK, d)
}

func (h *handlers) patch(w http.ResponseWriter, r *http.Request) {
	cl, v, ok := h.capable(w, r, "manageConfigs")
	if !ok {
		return
	}
	broker, ok := liveBroker(w, v)
	if !ok {
		return
	}
	var ch Change
	if !api.Decode(w, r, &ch) {
		return
	}
	ctx, cancel := api.RequestTimeout(r)
	defer cancel()
	res, err := Apply(ctx, cl, broker, ch)
	if !ch.DryRun {
		h.audit(r, "broker.default-configs", r.PathValue("id"), "", changeAudit(ch, res), err)
	}
	if err != nil {
		writeError(w, err)
		return
	}
	api.WriteJSON(w, http.StatusOK, res)
}

// changeAudit records the change without the values of sensitive keys; a change that failed
// before Kafka validated it is recorded by its keys only.
func changeAudit(ch Change, res *ChangeResult) map[string]any {
	if res != nil {
		return map[string]any{"changes": res.Changes}
	}
	return map[string]any{"set": slices.Sorted(maps.Keys(ch.Set)), "delete": ch.Delete}
}
