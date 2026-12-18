// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package configuration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/brokerium/brokerium/internal/api"
	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/edition"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/kafkaconfig"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// Routes returns the HTTP routes of the configuration; the caller adds the license check.
func (s *Service) Routes(srv *api.Server) []api.Route {
	h := &handlers{svc: s, srv: srv}
	return []api.Route{
		{Pattern: "GET /api/v1/clusters/{id}/configuration", Role: store.RoleViewer, Handler: h.get},
		{Pattern: "PUT /api/v1/clusters/{id}/configuration", Role: store.RoleOperator, Handler: h.put},
		{Pattern: "PATCH /api/v1/clusters/{id}/configuration", Role: store.RoleOperator, Handler: h.patch},
		{Pattern: "GET /api/v1/clusters/{id}/configuration/catalog", Role: store.RoleViewer, Handler: h.catalog},
		{Pattern: "GET /api/v1/configuration/new-cluster", Role: store.RoleViewer, Handler: h.newCluster},
	}
}

type handlers struct {
	svc *Service
	srv *api.Server
}

// View is the configuration of a cluster with every broker key of the catalog of its release.
type View struct {
	Release Release `json:"release"`
	// Static tells whether static keys and the heap can change, and why not.
	Static Static `json:"static"`
	// Desired is the stored configuration, with the heaps the cluster settings name.
	Desired   Desired    `json:"desired"`
	Revision  int64      `json:"revision"`
	UpdatedBy string     `json:"updatedBy,omitempty"`
	UpdatedAt *time.Time `json:"updatedAt,omitempty"`
	// DefaultHeaps are the heaps of brokers and controllers when the configuration sets none.
	DefaultHeaps Heaps `json:"defaultHeaps"`
	// DefaultLogging are the limits of the Kafka logs when the configuration sets none.
	DefaultLogging store.LogLimits `json:"defaultLogging"`
	Sections       []Section       `json:"sections"`
	Keys           []KeyView       `json:"keys"`
	Brokers        []BrokerView    `json:"brokers"`
	Paths          []PathView      `json:"paths"`
	Listeners      []ListenerView  `json:"listeners"`
}

// Static tells whether static keys and the heap can change on a cluster.
type Static struct {
	Allowed bool   `json:"allowed"`
	Reason  string `json:"reason,omitempty"`
}

// Heaps are heap options of brokers and of controllers.
type Heaps struct {
	Broker     string `json:"broker"`
	Controller string `json:"controller"`
	// Source is lab for the heaps of the lab that Docker clusters keep, else empty.
	Source string `json:"source,omitempty"`
}

// defaultHeaps are the heaps of the nodes of a provider when the configuration sets none.
func defaultHeaps(provider string) Heaps {
	return Heaps{Broker: nodes.DefaultHeap(provider, nodes.RoleBroker), Controller: nodes.DefaultHeap(provider, nodes.RoleController),
		Source: nodes.DefaultHeapSource(provider)}
}

// KeyView is a broker key of the catalog with the configured and the current values.
type KeyView struct {
	kafkaconfig.Key
	Section string `json:"section,omitempty"`
	// Owned names what Brokerium derives the key from; the configuration cannot set such keys.
	Owned string `json:"owned,omitempty"`
	// Unknown marks a configured key that the catalog of the release does not list.
	Unknown bool `json:"unknown,omitempty"`
	// Brokerium is the value Brokerium renders when the configuration sets none.
	Brokerium *nodes.Default `json:"brokerium,omitempty"`
	Desired   *string        `json:"desired,omitempty"`
	// BrokerValues are the configured values of single brokers, by node id.
	BrokerValues map[int32]string `json:"brokerValues,omitempty"`
	Current      []Current        `json:"current"`
}

// Current is a value that brokers report for a key, with its source.
type Current struct {
	Value   *string `json:"value"`
	Source  string  `json:"source"`
	Brokers []int32 `json:"brokers"`
}

// BrokerView is a registered broker.
type BrokerView struct {
	ID    int32  `json:"id"`
	Host  string `json:"host"`
	Alive bool   `json:"alive"`
}

// PathView is where a node keeps its data: the data directory its agent reports and the
// directories the broker reports.
type PathView struct {
	NodeID         int32  `json:"nodeId"`
	Node           string `json:"node,omitempty"`
	Role           string `json:"role,omitempty"`
	DataDir        string `json:"dataDir,omitempty"`
	LogDirs        string `json:"logDirs,omitempty"`
	MetadataLogDir string `json:"metadataLogDir,omitempty"`
	// Logging are the limits of the Kafka logs that the agent of the node applies; nil when Kafka
	// keeps the logging configuration of its release.
	Logging *store.LogLimits `json:"logging,omitempty"`
}

// ListenerView are the listeners a broker reports.
type ListenerView struct {
	Broker              int32  `json:"broker"`
	Listeners           string `json:"listeners"`
	AdvertisedListeners string `json:"advertisedListeners"`
	ProtocolMap         string `json:"protocolMap"`
	InterBroker         string `json:"interBrokerListener"`
	Controller          string `json:"controllerListeners"`
}

func (h *handlers) get(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	maxAge := 20 * time.Second
	if r.URL.Query().Get("fresh") == "1" {
		h.svc.Clusters.ForgetBrokerConfigs(id)
		maxAge = 0
	}
	v, err := h.svc.Clusters.View(r.Context(), id, maxAge)
	if err != nil {
		api.WriteStoreError(w, err)
		return
	}
	view, err := h.svc.view(r.Context(), v)
	if err != nil {
		writeError(w, err)
		return
	}
	api.WriteJSON(w, http.StatusOK, view)
}

// view builds the configuration of a cluster from its view.
func (s *Service) view(ctx context.Context, v *cluster.View) (*View, error) {
	c := v.Cluster
	cat, rel, err := releaseOf(c, v)
	if err != nil {
		return nil, err
	}
	stored, err := s.Store.GetKafkaConfiguration(ctx, c.ID)
	if err != nil {
		return nil, err
	}
	list, err := s.Store.ListNodes(ctx, c.ID)
	if err != nil {
		return nil, err
	}
	var brokers []kafka.Broker
	if v.Snapshot != nil {
		brokers = v.Snapshot.Brokers
	}
	_, staticErr := nodes.Rendered(c, list, brokers)
	desired := storedDesired(stored, c)
	out := &View{Release: rel, Static: Static{Allowed: staticErr == nil}, Desired: desired, Revision: stored.Revision,
		UpdatedBy: stored.UpdatedBy, Brokers: []BrokerView{}, Paths: []PathView{}, Listeners: []ListenerView{},
		DefaultHeaps: defaultHeaps(c.Provider), DefaultLogging: nodes.DefaultLogLimits()}
	if staticErr != nil {
		out.Static.Reason = staticErr.Error()
	}
	if stored.Revision > 0 {
		out.UpdatedAt = &stored.UpdatedAt
	}
	configs := byName(v.BrokerConfigs())
	var sectionOf map[string]string
	out.Sections, sectionOf = sectionsOf(cat)
	defaults := nodes.Defaults(c)
	addKey := func(key kafkaconfig.Key, unknown bool) {
		kv := KeyView{Key: key, Section: sectionOf[key.Name], Unknown: unknown, Current: current(configs, key.Name)}
		kv.Owned, _ = nodes.Owned(key.Name)
		if d, ok := defaults[key.Name]; ok {
			kv.Brokerium = &d
		}
		if value, ok := desired.Cluster[key.Name]; ok {
			kv.Desired = &value
		}
		for id, values := range desired.Brokers {
			if value, ok := values[key.Name]; ok {
				if kv.BrokerValues == nil {
					kv.BrokerValues = map[int32]string{}
				}
				kv.BrokerValues[id] = value
			}
		}
		out.Keys = append(out.Keys, kv)
	}
	for _, key := range cat.Keys(kafkaconfig.Broker) {
		addKey(key, false)
	}
	for _, name := range configuredKeys(desired) {
		if _, ok := cat.Key(kafkaconfig.Broker, name); !ok {
			addKey(kafkaconfig.Key{Name: name, Type: "string"}, true)
		}
	}
	for _, b := range brokers {
		out.Brokers = append(out.Brokers, BrokerView{ID: b.ID, Host: b.Host, Alive: b.Alive && !b.Fenced})
		out.Listeners = append(out.Listeners, ListenerView{Broker: b.ID, Listeners: configs[b.ID]["listeners"].Value,
			AdvertisedListeners: configs[b.ID]["advertised.listeners"].Value, ProtocolMap: configs[b.ID]["listener.security.protocol.map"].Value,
			InterBroker: configs[b.ID]["inter.broker.listener.name"].Value, Controller: configs[b.ID]["controller.listener.names"].Value})
	}
	out.Paths = paths(c, list, brokers, configs)
	return out, nil
}

// byName indexes the broker configurations by broker and key.
func byName(configs map[int32][]kafka.ConfigEntry) map[int32]map[string]kafka.ConfigEntry {
	out := make(map[int32]map[string]kafka.ConfigEntry, len(configs))
	for id, entries := range configs {
		out[id] = make(map[string]kafka.ConfigEntry, len(entries))
		for _, e := range entries {
			out[id][e.Name] = e
		}
	}
	return out
}

// current groups the brokers by the value and source they report for a key.
func current(configs map[int32]map[string]kafka.ConfigEntry, name string) []Current {
	out := []Current{}
	for _, id := range slices.Sorted(maps.Keys(configs)) {
		e, ok := configs[id][name]
		if !ok {
			continue
		}
		var value *string
		if !e.Sensitive {
			value = &e.Value
		}
		i := slices.IndexFunc(out, func(c Current) bool {
			return c.Source == e.Source && (c.Value == nil) == (value == nil) && (value == nil || *c.Value == *value)
		})
		if i < 0 {
			out = append(out, Current{Value: value, Source: e.Source})
			i = len(out) - 1
		}
		out[i].Brokers = append(out[i].Brokers, id)
	}
	return out
}

// configuredKeys lists the keys a configuration sets for the cluster or for single brokers.
func configuredKeys(d Desired) []string {
	seen := maps.Clone(d.Cluster)
	if seen == nil {
		seen = map[string]string{}
	}
	for _, values := range d.Brokers {
		maps.Copy(seen, values)
	}
	return slices.Sorted(maps.Keys(seen))
}

// paths lists the nodes of a cluster with where they keep their data; brokers without a node of
// Brokerium come with what they report.
func paths(c *store.Cluster, list []*store.Node, brokers []kafka.Broker, configs map[int32]map[string]kafka.ConfigEntry) []PathView {
	byID := map[int32]*PathView{}
	var out []*PathView
	for _, n := range list {
		if n.KafkaNodeID == nil || n.Role == "" {
			continue
		}
		dir, _ := nodes.DataDir(c, n)
		var st struct {
			Logging *store.LogLimits `json:"logging"`
		}
		_ = json.Unmarshal(n.Status, &st)
		p := &PathView{NodeID: *n.KafkaNodeID, Node: n.Name, Role: n.Role, DataDir: dir, Logging: st.Logging}
		byID[p.NodeID] = p
		out = append(out, p)
	}
	for _, b := range brokers {
		p := byID[b.ID]
		if p == nil {
			p = &PathView{NodeID: b.ID, Role: nodes.RoleBroker}
			byID[b.ID] = p
			out = append(out, p)
		}
		p.LogDirs = configs[b.ID]["log.dirs"].Value
		if p.LogDirs == "" {
			p.LogDirs = configs[b.ID]["log.dir"].Value
		}
		p.MetadataLogDir = configs[b.ID]["metadata.log.dir"].Value
	}
	slices.SortFunc(out, func(a, b *PathView) int { return int(a.NodeID) - int(b.NodeID) })
	views := make([]PathView, 0, len(out))
	for _, p := range out {
		views = append(views, *p)
	}
	return views
}

// putRequest replaces the configuration; Revision is the revision it was loaded with.
type putRequest struct {
	Desired
	Revision *int64 `json:"revision"`
	DryRun   bool   `json:"dryRun"`
}

// patchRequest changes values of the configuration: null removes a value, the values of a broker
// or a heap; keys that the request does not name keep their values.
type patchRequest struct {
	Cluster        map[string]*string           `json:"cluster"`
	Brokers        map[int32]map[string]*string `json:"brokers"`
	BrokerHeap     json.RawMessage              `json:"brokerHeap"`
	ControllerHeap json.RawMessage              `json:"controllerHeap"`
	// Logging replaces the limits of the Kafka logs; null restores the defaults.
	Logging  json.RawMessage `json:"logging"`
	Revision *int64          `json:"revision"`
	DryRun   bool            `json:"dryRun"`
}

// apply merges the request into a configuration.
func (p patchRequest) apply(d Desired) (Desired, error) {
	out := Desired{Cluster: maps.Clone(d.Cluster), Brokers: cloneBrokers(d.Brokers), BrokerHeap: d.BrokerHeap, ControllerHeap: d.ControllerHeap,
		Logging: d.Logging}
	if out.Cluster == nil {
		out.Cluster = map[string]string{}
	}
	merge(out.Cluster, p.Cluster)
	for id, values := range p.Brokers {
		if values == nil {
			delete(out.Brokers, id)
			continue
		}
		if out.Brokers[id] == nil {
			out.Brokers[id] = map[string]string{}
		}
		merge(out.Brokers[id], values)
	}
	for _, heap := range []struct {
		name string
		raw  json.RawMessage
		into *string
	}{{"brokerHeap", p.BrokerHeap, &out.BrokerHeap}, {"controllerHeap", p.ControllerHeap, &out.ControllerHeap}} {
		if len(heap.raw) == 0 {
			continue
		}
		var value *string
		if err := json.Unmarshal(heap.raw, &value); err != nil {
			return out, fmt.Errorf("%s: must be heap options such as \"-Xms1g -Xmx1g\" or null", heap.name)
		}
		*heap.into = ""
		if value != nil {
			*heap.into = *value
		}
	}
	if len(p.Logging) > 0 {
		var limits *store.LogLimits
		if err := json.Unmarshal(p.Logging, &limits); err != nil {
			return out, errors.New(`logging: must be {"maxAgeDays": days, "maxFiles": files} or null`)
		}
		out.Logging = limits
	}
	return out, nil
}

func merge(into map[string]string, values map[string]*string) {
	for k, v := range values {
		if v == nil {
			delete(into, k)
		} else {
			into[k] = *v
		}
	}
}

func (h *handlers) put(w http.ResponseWriter, r *http.Request) {
	var req putRequest
	if !api.Decode(w, r, &req) {
		return
	}
	h.plan(w, r, func(Desired) (Desired, error) { return req.Desired, nil }, req.Revision, req.DryRun)
}

func (h *handlers) patch(w http.ResponseWriter, r *http.Request) {
	var req patchRequest
	if !api.Decode(w, r, &req) {
		return
	}
	h.plan(w, r, req.apply, req.Revision, req.DryRun)
}

// PlanResponse answers a change of the configuration: the plan of apply-configuration, stored as a
// planned operation unless the request is a dry run.
type PlanResponse struct {
	DryRun    bool             `json:"dryRun"`
	Plan      ops.PlanDoc      `json:"plan"`
	Steps     []PlannedStep    `json:"steps"`
	Operation *store.Operation `json:"operation,omitempty"`
}

// PlannedStep is a step of a plan.
type PlannedStep struct {
	Name string `json:"name"`
	Kind string `json:"kind"`
}

// plan plans apply-configuration with the configuration that change makes of the stored one.
func (h *handlers) plan(w http.ResponseWriter, r *http.Request, change func(Desired) (Desired, error), revision *int64, dryRun bool) {
	id := r.PathValue("id")
	c, err := h.svc.Store.GetCluster(r.Context(), id)
	if err != nil {
		api.WriteStoreError(w, err)
		return
	}
	stored, err := h.svc.Store.GetKafkaConfiguration(r.Context(), id)
	if err != nil {
		api.WriteStoreError(w, err)
		return
	}
	from := storedDesired(stored, c)
	desired, err := change(from)
	if err != nil {
		api.WriteError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	if revision == nil {
		revision = &stored.Revision
	}
	params, _ := json.Marshal(ApplyParams{Configuration: &desired, Revision: revision})
	if dryRun {
		planned, err := h.svc.Engine.Preview(r.Context(), id, TypeApply, params)
		if err != nil {
			writeError(w, err)
			return
		}
		res := PlanResponse{DryRun: true, Plan: planned.Doc, Steps: []PlannedStep{}}
		for _, s := range planned.Steps {
			res.Steps = append(res.Steps, PlannedStep{Name: s.Name, Kind: s.Kind})
		}
		api.WriteJSON(w, http.StatusOK, res)
		return
	}
	op, err := h.svc.Engine.Plan(r.Context(), id, TypeApply, params, api.UserFrom(r.Context()).Username)
	target := TypeApply
	if op != nil {
		target = op.ID
	}
	h.srv.Audit(r, "cluster.configuration.plan", id, target, changeDetail("", from, desired, stored.Revision), err)
	if err != nil {
		writeError(w, err)
		return
	}
	res := PlanResponse{Operation: op, Steps: []PlannedStep{}}
	_ = json.Unmarshal(op.Plan, &res.Plan)
	for _, s := range op.Steps {
		res.Steps = append(res.Steps, PlannedStep{Name: s.Name, Kind: s.Kind})
	}
	api.WriteJSON(w, http.StatusCreated, res)
}

func (h *handlers) catalog(w http.ResponseWriter, r *http.Request) {
	v, err := h.svc.Clusters.View(r.Context(), r.PathValue("id"), time.Minute)
	if err != nil {
		api.WriteStoreError(w, err)
		return
	}
	cat, rel, err := releaseOf(v.Cluster, v)
	if err != nil {
		writeError(w, err)
		return
	}
	api.WriteJSON(w, http.StatusOK, map[string]any{"release": rel, "broker": cat.Broker, "topic": cat.Topic})
}

// writeError answers with the status that matches an error of the configuration.
func writeError(w http.ResponseWriter, err error) {
	var invalid *InvalidError
	switch {
	case errors.As(err, &invalid):
		api.WriteJSON(w, http.StatusBadRequest, map[string]any{
			"error":    map[string]string{"code": invalid.Code(), "message": invalid.Error()},
			"problems": invalid.Problems,
		})
	case errors.Is(err, ErrChanged):
		api.WriteError(w, http.StatusConflict, "configuration_changed", err.Error())
	case errors.Is(err, ErrVersion):
		api.WriteError(w, http.StatusConflict, "kafka_version", err.Error())
	case errors.Is(err, edition.ErrLicenseRequired):
		api.WriteError(w, http.StatusForbidden, "license_required", err.Error())
	case errors.Is(err, store.ErrNotFound):
		api.WriteStoreError(w, err)
	case errors.Is(err, ops.ErrNotAllowed):
		api.WriteError(w, http.StatusForbidden, "not_supported", err.Error())
	default:
		api.WriteError(w, http.StatusBadRequest, "plan_failed", strings.TrimSpace(err.Error()))
	}
}
