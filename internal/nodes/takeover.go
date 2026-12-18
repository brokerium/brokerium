// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/brokerium/brokerium/internal/agentcaps"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// The takeover of adopted nodes (ADR 0028) is the Enterprise feature node-takeover. These are the
// steps of a node it is made of; once taken over, a node is managed like one Brokerium created.

// Adopted reports whether the agent of node n runs Kafka with the configuration of its operator.
func Adopted(n *store.Node) bool { return adopted(n) }

// ArgsOf addresses node n of cluster c in the arguments of node steps.
func ArgsOf(c *store.Cluster, n *store.Node) NodeArgs { return nodeArgs(c, n) }

// HostOf is the advertised host of an agent node.
func HostOf(n *store.Node) string { return hostOf(false, n) }

// RackOf is the rack of the broker of node n in the snapshot of a plan.
func RackOf(p *ops.Planner, n *store.Node) string { return rackOf(p, n) }

// InOrder orders nodes of a cluster the way rolling restarts do: controllers and combined nodes
// with the quorum leader last, then the brokers.
func InOrder(p *ops.Planner, list []*store.Node) []*store.Node {
	return orderedNodes(classify(list), p.View.Health.QuorumLeader)
}

// ClusterSettings are the settings of cluster c with their defaults.
func ClusterSettings(c *store.Cluster) Settings { return settingsOf(c) }

// Map is the form of the settings in the record of a cluster.
func (s Settings) Map() map[string]any { return s.toMap() }

// RenderTakeover renders the server.properties that node n of cluster c gets once it is taken
// over, with the configuration cfg, its advertised host host and its rack rack; list holds every
// node of the cluster with the advertised hosts it will have. Clusters with TLS or SASL listeners
// need security material that a takeover does not import.
func RenderTakeover(c *store.Cluster, list []*store.Node, n *store.Node, cfg *store.KafkaConfiguration, host, rack string) (map[string]string, error) {
	if n.KafkaNodeID == nil || n.Role == "" {
		return nil, fmt.Errorf("%s runs no Kafka node of the cluster", n.Name)
	}
	s := settingsOf(c)
	ls := listenersOf(s, false)
	if ls.usesTLS() || ls.usesSASL() {
		return nil, errors.New("the listeners of the cluster use TLS or SASL, whose certificates and users a takeover does not import")
	}
	dirs, err := dirsOf(false, n)
	if err != nil {
		return nil, err
	}
	kind, quorum, err := quorumOf(c, classify(list))
	if err != nil {
		return nil, err
	}
	props, _ := renderServer(nodeRender{settings: s, role: n.Role, host: host, bind: ls.Bind[n.ID], dirs: dirs, id: *n.KafkaNodeID,
		rack: rack, quorumKind: kind, quorum: quorum})
	configure(props, valuesFor(cfg, *n.KafkaNodeID))
	return props, nil
}

// Inspect asks the agent of node n how its operator runs Kafka. The agent seals the secrets of the
// server.properties for the public key key; without one it leaves them out.
func (m *Manager) Inspect(ctx context.Context, n *store.Node, key []byte) (*agentv1.KafkaInspection, error) {
	if err := RequireCapability(n, agentcaps.Takeover); err != nil {
		return nil, err
	}
	if !adopted(n) {
		return nil, fmt.Errorf("%s runs with the configuration of Brokerium; only adopted nodes are taken over", n.Name)
	}
	cctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	res, err := m.Gateway.Send(cctx, n.ID, &agentv1.Command{Action: &agentv1.Command_Inspect{Inspect: &agentv1.InspectKafka{SealPublicKey: key}}})
	if err != nil {
		return nil, fmt.Errorf("inspecting %s: %w", n.Name, err)
	}
	return res.GetInspection(), nil
}

// importedSecrets are the entries of server.properties with secrets that a takeover kept for an
// agent node.
func (m *Manager) importedSecrets(ctx context.Context, clusterID, nodeID string) (map[string]string, error) {
	mat, err := m.LoadSecurity(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	return mat.Secrets.Properties[nodeID], nil
}

// SaveImportedSecrets keeps the entries of server.properties with secrets of a node that is taken
// over, sealed in the security material of its cluster, for every configuration it gets.
func (m *Manager) SaveImportedSecrets(ctx context.Context, clusterID, nodeID string, props map[string]string, actor string) error {
	mat, err := m.LoadSecurity(ctx, clusterID)
	if err != nil {
		return err
	}
	if mat.Secrets.Properties == nil {
		mat.Secrets.Properties = map[string]map[string]string{}
	}
	if len(props) == 0 {
		if _, ok := mat.Secrets.Properties[nodeID]; !ok {
			return nil
		}
		delete(mat.Secrets.Properties, nodeID)
	} else {
		mat.Secrets.Properties[nodeID] = props
	}
	return m.SaveSecurity(ctx, clusterID, mat, actor)
}

// InstallOwn installs a Kafka release into the directory of the agent of node a, even though the
// node runs it from the installation of its operator.
func (m *Manager) InstallOwn(ctx context.Context, a NodeArgs, version string) (string, error) {
	res, err := m.send(ctx, a, &agentv1.Command{Action: &agentv1.Command_Install{Install: &agentv1.InstallKafka{
		Version: version, MirrorUrl: m.Cfg.KafkaMirror, OwnDirectory: true}}}, 30*time.Minute)
	return res.GetOutput(), err
}

// ConfigureTakeover writes the server.properties that adopted node a starts with once it is taken
// over; its operator's file stays as it is.
func (m *Manager) ConfigureTakeover(ctx context.Context, x *ops.Exec, a NodeArgs) (any, error) {
	return m.writeConfig(ctx, x, a, true)
}

// SwitchUnit moves Kafka of adopted node a from the operator's unit to brokerium-kafka.service,
// or back with rollback. An empty unit restarts brokerium-kafka.service, which runs the adopted
// node already.
func (m *Manager) SwitchUnit(ctx context.Context, a NodeArgs, unit, version string, rollback bool) (*agentv1.NodeStatus, error) {
	res, err := m.send(ctx, a, &agentv1.Command{Action: &agentv1.Command_SwitchUnit{SwitchUnit: &agentv1.SwitchUnit{
		Unit: unit, Version: version, Rollback: rollback, StopTimeoutSeconds: 120}}}, 5*time.Minute)
	return res.GetStatus(), err
}

// WaitNewKafka waits until the agent of node a runs a Kafka process that started after before and
// checks that it runs release want, as restarts do.
func (m *Manager) WaitNewKafka(ctx context.Context, x *ops.Exec, a NodeArgs, before *agentv1.KafkaProcess, want string) (any, error) {
	return m.waitNewKafka(ctx, x, a, before, want)
}

// WaitReady waits until node a is back: a controller in the quorum, a broker registered and
// unfenced with every replica in sync.
func (m *Manager) WaitReady(ctx context.Context, x *ops.Exec, a NodeArgs) (any, error) {
	return m.waitReady(ctx, x, a)
}

// WaitOperatorKafka waits until Kafka runs again on adopted node a after a rollback, under the
// operator's unit or brokerium-kafka.service.
func (m *Manager) WaitOperatorKafka(ctx context.Context, x *ops.Exec, a NodeArgs) (any, error) {
	return poll(ctx, x, 2*time.Minute, 2*time.Second, "Kafka on "+a.Name+" under its old unit",
		func(ctx context.Context) (bool, any, error) {
			res, err := m.send(ctx, a, statusCommand(), 30*time.Second)
			if err != nil {
				return false, nil, err
			}
			st := res.GetStatus()
			return st.GetAdopted() && (len(st.GetForeignKafka()) > 0 || st.GetKafkaProcess().GetPid() > 0),
				map[string]any{"adopted": st.GetAdopted(), "pid": st.GetKafkaProcess().GetPid(), "operatorProcesses": len(st.GetForeignKafka())}, nil
		})
}
