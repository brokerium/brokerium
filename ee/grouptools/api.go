// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package grouptools

import (
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/brokerium/brokerium/internal/api"
	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/store"
)

// Routes returns the HTTP routes of the consumer group tools; the caller adds the license check.
func Routes(s *api.Server) []api.Route {
	h := &handlers{capable: s.Capable, audit: s.Audit, now: time.Now}
	return []api.Route{
		{Pattern: "DELETE /api/v1/clusters/{id}/groups/{group}/offsets", Role: store.RoleOperator, Handler: h.deleteOffsets},
		{Pattern: "POST /api/v1/clusters/{id}/groups/{group}/offsets/reset", Role: store.RoleOperator, Handler: h.reset},
	}
}

type handlers struct {
	capable func(w http.ResponseWriter, r *http.Request, capability string) (*kafka.Client, *cluster.View, bool)
	audit   func(r *http.Request, action, clusterID, target string, detail any, result error)
	now     func() time.Time
}

// writeError answers with the status that matches an error of the group tools.
func writeError(w http.ResponseWriter, err error) {
	var subscribed *SubscribedError
	switch {
	case errors.Is(err, ErrBadRequest):
		api.WriteError(w, http.StatusBadRequest, "bad_request", err.Error())
	case errors.Is(err, ErrNotFound):
		api.WriteError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, ErrGroupActive):
		api.WriteError(w, http.StatusConflict, "group_active", err.Error())
	case errors.As(err, &subscribed):
		api.WriteError(w, http.StatusConflict, "group_subscribed", err.Error())
	default:
		api.KafkaError(w, err)
	}
}

func (h *handlers) deleteOffsets(w http.ResponseWriter, r *http.Request) {
	cl, _, ok := h.capable(w, r, "manageGroups")
	if !ok {
		return
	}
	group := r.PathValue("group")
	if r.URL.Query().Get("confirm") != group {
		api.WriteError(w, http.StatusBadRequest, "confirmation_required", "pass ?confirm=<group id> to delete committed offsets")
		return
	}
	var req DeleteRequest
	if !api.Decode(w, r, &req) {
		return
	}
	ctx, cancel := api.RequestTimeout(r)
	defer cancel()
	res, err := DeleteOffsets(ctx, cl, group, cl.ShareGroupNames(ctx)[group], req)
	if err == nil {
		err = res.Err(group)
	}
	h.audit(r, "group.delete-offsets", r.PathValue("id"), group, deleteAudit(req, res), deleteResult(res, err))
	if err != nil {
		writeError(w, err)
		return
	}
	api.WriteJSON(w, http.StatusOK, res)
}

func (h *handlers) reset(w http.ResponseWriter, r *http.Request) {
	cl, _, ok := h.capable(w, r, "manageGroups")
	if !ok {
		return
	}
	var req ResetRequest
	if !api.Decode(w, r, &req) {
		return
	}
	group := r.PathValue("group")
	ctx, cancel := api.RequestTimeout(r)
	defer cancel()
	res, err := Reset(ctx, cl, group, cl.ShareGroupNames(ctx)[group], req, h.now())
	if err == nil {
		err = res.Err()
	}
	if !req.DryRun {
		h.audit(r, "group.reset-offsets", r.PathValue("id"), group, resetAudit(req, res), resetResult(res, err))
	}
	if err != nil {
		writeError(w, err)
		return
	}
	api.WriteJSON(w, http.StatusOK, res)
}

// deleteAudit records the chosen topics and the deleted offsets, so that they can be committed
// again.
func deleteAudit(req DeleteRequest, res *DeleteResult) map[string]any {
	detail := map[string]any{"topics": req.Topics}
	if res != nil {
		deleted := partitionOffsets{}
		for _, p := range res.Partitions {
			if p.Error == "" {
				deleted.set(p.Topic, p.Partition, p.Offset)
			}
		}
		detail["deleted"], detail["failed"] = deleted, res.Failed
	}
	return detail
}

func deleteResult(res *DeleteResult, err error) error {
	if err == nil && res != nil && res.Failed > 0 {
		return fmt.Errorf("%d of %d partitions failed", res.Failed, len(res.Partitions))
	}
	return err
}

// resetAudit records the strategy, the lag change and the offsets before the reset, so that a
// reset can be undone.
func resetAudit(req ResetRequest, res *ResetResult) map[string]any {
	detail := map[string]any{"to": req.To}
	if req.AllTopics {
		detail["allTopics"] = true
	} else {
		detail["topics"] = req.Topics
	}
	switch {
	case req.Timestamp != nil:
		detail["timestamp"] = *req.Timestamp
	case req.Offset != nil:
		detail["offset"] = *req.Offset
	case req.Shift != nil:
		detail["shift"] = *req.Shift
	case req.Duration != "":
		detail["duration"] = req.Duration
	}
	if res != nil {
		previous := partitionOffsets{}
		for _, c := range res.Offsets {
			if c.From >= 0 {
				previous.set(c.Topic, c.Partition, c.From)
			}
		}
		detail["partitions"], detail["lagBefore"], detail["lagAfter"], detail["previous"] =
			len(res.Offsets), res.LagBefore, res.LagAfter, previous
	}
	return detail
}

func resetResult(res *ResetResult, err error) error {
	if err == nil && res != nil && res.Failed > 0 {
		return fmt.Errorf("%d of %d partitions failed", res.Failed, len(res.Offsets))
	}
	return err
}
