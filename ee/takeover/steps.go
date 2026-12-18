// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package takeover

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"

	"github.com/brokerium/brokerium/internal/agentseal"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// ErrChanged refuses a takeover whose plan no longer matches the cluster.
var ErrChanged = errors.New("the cluster changed")

// stepImport saves the JMX exporter, the advertised hosts, the settings and the configuration that
// the import produced, unless the configuration changed after planning. Adopted nodes do not use
// them before they are switched.
func (s *Service) stepImport(ctx context.Context, x *ops.Exec, raw json.RawMessage) (any, error) {
	var a importArgs
	if err := json.Unmarshal(raw, &a); err != nil {
		return nil, err
	}
	stored, err := s.Store.GetKafkaConfiguration(ctx, x.Cluster.ID)
	if err != nil {
		return nil, err
	}
	cfg := a.Configuration
	cfg.ClusterID, cfg.UpdatedBy = x.Cluster.ID, x.Op.CreatedBy
	saved := stored.Revision == a.Revision+1 && maps.Equal(stored.Cluster, cfg.Cluster) && sameNodes(stored.Brokers, cfg.Brokers)
	if !saved && stored.Revision != a.Revision {
		return nil, fmt.Errorf("%w: its configuration was saved after this plan was made; plan the takeover again", ErrChanged)
	}
	for id, host := range a.Hosts {
		n, err := s.Store.GetNode(ctx, id)
		if err != nil {
			return nil, err
		}
		n.AdvertisedHost = host
		if err := s.Store.UpdateNodeDetails(ctx, n); err != nil {
			return nil, fmt.Errorf("the advertised host of %s: %w", n.Name, err)
		}
	}
	if a.Exporter != nil {
		if _, err := s.Store.GetJMXExporter(ctx, x.Cluster.ID); errors.Is(err, store.ErrNotFound) {
			e := *a.Exporter
			e.ClusterID, e.UpdatedBy = x.Cluster.ID, x.Op.CreatedBy
			if err := s.Store.SetJMXExporter(ctx, &e); err != nil {
				return nil, err
			}
		} else if err != nil {
			return nil, err
		}
	}
	// A saved configuration means that the step ran before the server restarted.
	if !saved {
		if err := s.Store.SaveKafkaConfiguration(ctx, cfg, a.Revision, a.Settings); err != nil {
			if errors.Is(err, store.ErrConflict) {
				return nil, fmt.Errorf("%w: its configuration was saved after this plan was made; plan the takeover again", ErrChanged)
			}
			return nil, err
		}
	}
	detail, _ := json.Marshal(map[string]any{"operation": x.Op.ID, "settings": a.Settings, "hosts": a.Hosts})
	if err := s.Store.AddAudit(ctx, store.AuditEntry{Actor: x.Op.CreatedBy, Action: "cluster.takeover", ClusterID: x.Cluster.ID,
		Target: x.Cluster.Name, Detail: detail}); err != nil {
		return nil, err
	}
	// Saving the settings gives the cluster a new client; the old one closes.
	c, err := s.Store.GetCluster(ctx, x.Cluster.ID)
	if err != nil {
		return nil, err
	}
	x.Cluster = c
	s.Clusters.Invalidate(c.ID)
	if x.Client, _, err = s.Clusters.Client(ctx, c.ID); err != nil {
		return nil, err
	}
	return map[string]any{"settings": len(a.Settings), "clusterValues": len(cfg.Cluster), "nodeValues": len(cfg.Brokers), "hosts": a.Hosts}, nil
}

func sameNodes(a, b map[int32]map[string]string) bool {
	return maps.EqualFunc(a, b, func(x, y map[string]string) bool { return maps.Equal(x, y) })
}

// stepNode takes one node over: it checks that the operator's server.properties is still the one
// of the plan, keeps its secrets, installs the release into the directory of the agent, writes the
// configuration, switches the unit and waits until the node is back with every replica in sync and
// the new process runs the release. If that fails, the node starts its old unit again.
func (s *Service) stepNode(ctx context.Context, x *ops.Exec, raw json.RawMessage) (any, error) {
	var a nodeArgs
	if err := json.Unmarshal(raw, &a); err != nil {
		return nil, err
	}
	n, err := s.Store.GetNode(ctx, a.Node)
	if err != nil {
		return nil, fmt.Errorf("node %s: %w", a.Name, err)
	}
	if !nodes.Adopted(n) {
		// The step switched the node before the server restarted.
		return map[string]any{"node": n.Name, "skipped": "taken over already"}, nil
	}
	return s.takeOver(ctx, x, a, n)
}

func (s *Service) takeOver(ctx context.Context, x *ops.Exec, a nodeArgs, n *store.Node) (any, error) {
	key, err := agentseal.GenerateKey()
	if err != nil {
		return nil, err
	}
	in, err := s.Nodes.Inspect(ctx, n, key.PublicKey())
	if err != nil {
		return nil, err
	}
	if in.GetConfigPath() != a.ConfigPath || in.GetConfigSha256() != a.ConfigSHA256 {
		return nil, fmt.Errorf("%w: %s of %s changed after this plan was made; plan the takeover again", ErrChanged, a.ConfigPath, n.Name)
	}
	if unit := in.GetTakeoverUnit(); a.Unit != "" && unit != a.Unit {
		return nil, fmt.Errorf("%w: the agent of %s may control %q instead of %s; plan the takeover again", ErrChanged, n.Name, unit, a.Unit)
	}
	secrets, err := openSecrets(key, n, in)
	if err != nil {
		return nil, err
	}
	if err := s.Nodes.SaveImportedSecrets(ctx, x.Cluster.ID, n.ID, secrets, x.Op.CreatedBy); err != nil {
		return nil, fmt.Errorf("keeping the secrets of %s: %w", n.Name, err)
	}
	installed, err := s.Nodes.InstallOwn(ctx, a.NodeArgs, a.Version)
	if err != nil {
		return nil, fmt.Errorf("installing Kafka %s into the directory of the agent of %s: %w", a.Version, n.Name, err)
	}
	configured, err := s.Nodes.ConfigureTakeover(ctx, x, a.NodeArgs)
	if err != nil {
		return nil, err
	}
	detail := map[string]any{"node": n.Name, "installed": installed, "configured": configured, "secrets": len(secrets),
		"operatorProcess": in.GetProcess().GetPid()}
	_, err = s.Nodes.SwitchUnit(ctx, a.NodeArgs, a.Unit, a.Version, false)
	if err == nil {
		detail["kafkaProcess"], err = s.Nodes.WaitNewKafka(ctx, x, a.NodeArgs, in.GetProcess(), a.Version)
	}
	if err == nil {
		detail["ready"], err = s.Nodes.WaitReady(ctx, x, a.NodeArgs)
	}
	if err != nil {
		return detail, s.rollback(ctx, x, a, err)
	}
	return detail, nil
}

// rollback starts the operator's unit of node a again after its switch failed with cause; the
// operation stops with cause either way.
func (s *Service) rollback(ctx context.Context, x *ops.Exec, a nodeArgs, cause error) error {
	ctx = context.WithoutCancel(ctx)
	unit := a.Unit
	if unit == "" {
		unit = "brokerium-kafka.service with its own configuration"
	}
	if _, err := s.Nodes.SwitchUnit(ctx, a.NodeArgs, a.Unit, a.Version, true); err != nil {
		return fmt.Errorf("taking over %s failed: %w; starting %s again failed too: %w", a.Name, cause, unit, err)
	}
	if _, err := s.Nodes.WaitOperatorKafka(ctx, x, a.NodeArgs); err != nil {
		return fmt.Errorf("taking over %s failed: %w; %s started again, but Kafka is not back: %w", a.Name, cause, unit, err)
	}
	return fmt.Errorf("taking over %s failed, so it runs on %s again: %w", a.Name, unit, cause)
}
