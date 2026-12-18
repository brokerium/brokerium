// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package security

import (
	"errors"
	"net/http"

	"github.com/brokerium/brokerium/internal/api"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/store"
)

// Routes returns the HTTP routes of the security of clusters; the caller adds the license check.
func (s *Service) Routes(srv *api.Server) []api.Route {
	h := &handlers{svc: s, audit: srv.Audit}
	return []api.Route{
		{Pattern: "GET /api/v1/clusters/{id}/security", Role: store.RoleViewer, Handler: h.view},
		{Pattern: "PUT /api/v1/clusters/{id}/security/uploads", Role: store.RoleOperator, Handler: h.upload},
		{Pattern: "GET /api/v1/clusters/{id}/security/ca.pem", Role: store.RoleViewer, Handler: h.ca},
		{Pattern: "POST /api/v1/clusters/{id}/security/renew", Role: store.RoleOperator, Handler: h.renew},
	}
}

type handlers struct {
	svc   *Service
	audit func(r *http.Request, action, clusterID, target string, detail any, result error)
}

// writeError answers with the status that matches an error of the security of clusters.
func writeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrBadUpload):
		api.WriteError(w, http.StatusBadRequest, "invalid_upload", err.Error())
	case errors.Is(err, ErrNotManaged):
		api.WriteError(w, http.StatusConflict, "not_managed", err.Error())
	case errors.Is(err, nodes.ErrNoTLS):
		api.WriteError(w, http.StatusConflict, "no_tls", err.Error())
	case errors.Is(err, store.ErrNotFound):
		api.WriteStoreError(w, err)
	default:
		api.WriteError(w, http.StatusInternalServerError, "internal", err.Error())
	}
}

func actor(r *http.Request) string {
	if u := api.UserFrom(r.Context()); u != nil {
		return u.Username
	}
	return "system"
}

func (h *handlers) view(w http.ResponseWriter, r *http.Request) {
	v, err := h.svc.View(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	api.WriteJSON(w, http.StatusOK, v)
}

func (h *handlers) upload(w http.ResponseWriter, r *http.Request) {
	var u Upload
	if !api.Decode(w, r, &u) {
		return
	}
	id := r.PathValue("id")
	summary, err := h.svc.Upload(r.Context(), id, u, actor(r))
	h.audit(r, "cluster.security.uploads", id, "", summary, err)
	if err != nil {
		writeError(w, err)
		return
	}
	v, err := h.svc.View(r.Context(), id)
	if err != nil {
		writeError(w, err)
		return
	}
	api.WriteJSON(w, http.StatusOK, v)
}

func (h *handlers) ca(w http.ResponseWriter, r *http.Request) {
	pem, c, err := h.svc.CACertificate(r.Context(), r.PathValue("id"))
	if err != nil {
		writeError(w, err)
		return
	}
	w.Header().Set("Content-Type", "application/x-pem-file")
	w.Header().Set("Content-Disposition", `attachment; filename="`+c.Name+`-ca.pem"`)
	_, _ = w.Write([]byte(pem)) //nolint:gosec // a PEM attachment, and the server sends nosniff
}

func (h *handlers) renew(w http.ResponseWriter, r *http.Request) {
	renewals, err := h.svc.Renew(r.Context(), r.PathValue("id"), actor(r))
	if err != nil {
		writeError(w, err)
		return
	}
	api.WriteJSON(w, http.StatusOK, map[string]any{"renewals": renewals})
}
