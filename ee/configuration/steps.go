// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package configuration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// Step kinds of apply-configuration.
const (
	KindSave    = "configuration-save"
	KindAlter   = "configuration-alter"
	KindRefresh = "configuration-refresh"
)

// saveArgs save a configuration that replaces the stored revision Revision.
type saveArgs struct {
	Configuration Desired `json:"configuration"`
	Revision      int64   `json:"revision"`
}

// stepSave stores the configuration of the plan, with its heaps in the settings of the cluster,
// unless the stored configuration changed after planning.
func (s *Service) stepSave(ctx context.Context, x *ops.Exec, raw json.RawMessage) (any, error) {
	var a saveArgs
	if err := json.Unmarshal(raw, &a); err != nil {
		return nil, err
	}
	stored, err := s.Store.GetKafkaConfiguration(ctx, x.Cluster.ID)
	if err != nil {
		return nil, err
	}
	c, err := s.Store.GetCluster(ctx, x.Cluster.ID)
	if err != nil {
		return nil, err
	}
	saved := storedDesired(stored, c)
	if stored.Revision == a.Revision+1 && equalDesired(saved, a.Configuration) {
		// The step ran before the server restarted.
		return map[string]any{"revision": stored.Revision, "alreadySaved": true}, nil
	}
	cfg := &store.KafkaConfiguration{ClusterID: c.ID, Cluster: a.Configuration.Cluster, Brokers: a.Configuration.Brokers,
		Logging: a.Configuration.Logging, UpdatedBy: x.Op.CreatedBy}
	settings := map[string]any{}
	for key, heap := range map[string]string{"brokerHeap": a.Configuration.BrokerHeap, "controllerHeap": a.Configuration.ControllerHeap} {
		if current, _ := c.Settings[key].(string); !sameHeap(current, heap) {
			settings[key] = nil
			if heap != "" {
				settings[key] = heap
			}
		}
	}
	err = s.Store.SaveKafkaConfiguration(ctx, cfg, a.Revision, settings)
	if errors.Is(err, store.ErrConflict) {
		return nil, fmt.Errorf("%w after this plan was made (revision %d is no longer the stored one); plan the change again", ErrChanged, a.Revision)
	}
	if err != nil {
		return nil, err
	}
	detail, _ := json.Marshal(changeDetail(x.Op.ID, saved, a.Configuration, cfg.Revision))
	if err := s.Store.AddAudit(ctx, store.AuditEntry{Actor: x.Op.CreatedBy, Action: "cluster.configuration", ClusterID: c.ID,
		Target: c.Name, Detail: detail}); err != nil {
		return nil, err
	}
	if len(settings) > 0 {
		// Saving the settings gives the cluster a new client; the old one closes.
		if x.Cluster, err = s.Store.GetCluster(ctx, c.ID); err != nil {
			return nil, err
		}
		cl, _, err := s.Clusters.Client(ctx, c.ID)
		if err != nil {
			return nil, err
		}
		x.Client = cl
	}
	return map[string]any{"revision": cfg.Revision}, nil
}

// changeDetail describes a change of the configuration for the audit log.
func changeDetail(operation string, from, to Desired, revision int64) map[string]any {
	set, removed := diffValues(from.Cluster, to.Cluster)
	out := map[string]any{"operation": operation, "revision": revision, "set": set, "removed": removed}
	brokers := map[int32]any{}
	for _, id := range unionIDs(from.Brokers, to.Brokers) {
		if set, removed := diffValues(from.Brokers[id], to.Brokers[id]); len(set) > 0 || len(removed) > 0 {
			brokers[id] = map[string]any{"set": set, "removed": removed}
		}
	}
	if len(brokers) > 0 {
		out["brokers"] = brokers
	}
	if !sameHeap(from.BrokerHeap, to.BrokerHeap) {
		out["brokerHeap"] = to.BrokerHeap
	}
	if !sameHeap(from.ControllerHeap, to.ControllerHeap) {
		out["controllerHeap"] = to.ControllerHeap
	}
	if !sameLogging(from.Logging, to.Logging) {
		out["logging"] = nodes.LogLimits(&store.KafkaConfiguration{Logging: to.Logging})
	}
	return out
}

// diffValues returns the values that to sets or changes and the keys it no longer has.
func diffValues(from, to map[string]string) (map[string]string, []string) {
	set := map[string]string{}
	for k, v := range to {
		if old, ok := from[k]; !ok || old != v {
			set[k] = v
		}
	}
	removed := []string{}
	for _, k := range slices.Sorted(maps.Keys(from)) {
		if _, ok := to[k]; !ok {
			removed = append(removed, k)
		}
	}
	return set, removed
}

func equalDesired(a, b Desired) bool {
	return maps.Equal(a.Cluster, b.Cluster) && sameBrokers(a.Brokers, b.Brokers) && sameHeap(a.BrokerHeap, b.BrokerHeap) &&
		sameHeap(a.ControllerHeap, b.ControllerHeap) && sameLogging(a.Logging, b.Logging)
}

// stepAlter changes dynamic values for the whole cluster or for one broker.
func (s *Service) stepAlter(ctx context.Context, x *ops.Exec, raw json.RawMessage) (any, error) {
	var a alteration
	if err := json.Unmarshal(raw, &a); err != nil {
		return nil, err
	}
	target := "cluster"
	if a.Broker != nil {
		target = fmt.Sprint(*a.Broker)
	}
	err := a.send(ctx, x.Client.Adm, false)
	s.Clusters.ForgetBrokerConfigs(x.Cluster.ID)
	detail, _ := json.Marshal(map[string]any{"operation": x.Op.ID, "set": a.Set, "delete": a.Delete})
	entry := store.AuditEntry{Actor: x.Op.CreatedBy, Action: "broker.configs", ClusterID: x.Cluster.ID, Target: target, Detail: detail}
	if err != nil {
		entry.Result = "error: " + err.Error()
	}
	if auditErr := s.Store.AddAudit(ctx, entry); auditErr != nil && err == nil {
		err = auditErr
	}
	if err != nil {
		return nil, err
	}
	return map[string]any{"broker": a.Broker, "set": a.Set, "deleted": a.Delete}, nil
}

// stepRefresh reads the configuration of the brokers again, so that the configuration shows the
// values they run now.
func (s *Service) stepRefresh(ctx context.Context, x *ops.Exec, _ json.RawMessage) (any, error) {
	s.Clusters.ForgetBrokerConfigs(x.Cluster.ID)
	if _, err := s.Clusters.Refresh(ctx, x.Cluster.ID); err != nil {
		return nil, err
	}
	return map[string]any{"refreshed": true}, nil
}
