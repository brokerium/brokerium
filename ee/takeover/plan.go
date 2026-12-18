// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package takeover

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/brokerium/brokerium/internal/agentseal"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// params of takeover-nodes: the Kafka node ids of the adopted nodes to take over, none for all.
type params struct {
	NodeIDs []int32 `json:"nodeIds"`
}

// importArgs are the arguments of the step that saves the import: the settings and the
// configuration of the cluster that replaces revision Revision, the new advertised hosts by agent
// node id and the JMX exporter of the cluster.
type importArgs struct {
	Settings      map[string]any            `json:"settings"`
	Configuration *store.KafkaConfiguration `json:"configuration"`
	Revision      int64                     `json:"revision"`
	Hosts         map[string]string         `json:"hosts,omitempty"`
	Exporter      *store.JMXExporter        `json:"exporter,omitempty"`
}

// nodeArgs are the arguments of the step that takes one node over.
type nodeArgs struct {
	nodes.NodeArgs
	// Unit is the operator's unit; empty when brokerium-kafka.service runs the node already.
	Unit         string `json:"unit,omitempty"`
	ConfigPath   string `json:"configPath"`
	ConfigSHA256 string `json:"configSha256"`
}

func parseParams(raw json.RawMessage) (params, error) {
	var p params
	if len(bytes.TrimSpace(raw)) == 0 {
		return p, nil
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return p, fmt.Errorf("invalid params: %w", err)
	}
	return p, nil
}

// planTakeover inspects the adopted nodes to take over, imports what their agents found and plans
// the switch of each node.
func (s *Service) planTakeover(ctx context.Context, p *ops.Planner, raw json.RawMessage) (*ops.Planned, error) {
	prm, err := parseParams(raw)
	if err != nil {
		return nil, err
	}
	if p.Cluster.Provider != store.ProviderAgent {
		return nil, errors.New("only clusters of the provider agent have adopted nodes to take over")
	}
	list, err := s.Store.ListNodes(ctx, p.Cluster.ID)
	if err != nil {
		return nil, err
	}
	chosen, err := chooseNodes(list, prm.NodeIDs)
	if err != nil {
		return nil, err
	}
	key, err := agentseal.GenerateKey()
	if err != nil {
		return nil, err
	}
	var taking []candidate
	for _, n := range chosen {
		in, err := s.Nodes.Inspect(ctx, n, key.PublicKey())
		if err != nil {
			return nil, err
		}
		if _, err := openSecrets(key, n, in); err != nil {
			return nil, err
		}
		taking = append(taking, candidate{node: n, in: in})
	}
	stored, err := s.Store.GetKafkaConfiguration(ctx, p.Cluster.ID)
	if err != nil {
		return nil, err
	}
	exporter, err := s.Store.GetJMXExporter(ctx, p.Cluster.ID)
	if errors.Is(err, store.ErrNotFound) {
		exporter = nil
	} else if err != nil {
		return nil, err
	}
	return planFrom(p, importInput{cluster: p.Cluster, list: list, taking: taking, stored: stored, exporter: exporter})
}

// chooseNodes are the adopted nodes of a cluster with the given Kafka node ids, or all of them.
func chooseNodes(list []*store.Node, ids []int32) ([]*store.Node, error) {
	var out []*store.Node
	for _, n := range list {
		if n.KafkaNodeID == nil || n.Role == "" || !nodes.Adopted(n) {
			continue
		}
		if len(ids) == 0 || slices.Contains(ids, *n.KafkaNodeID) {
			out = append(out, n)
		}
	}
	for _, id := range ids {
		if !slices.ContainsFunc(out, func(n *store.Node) bool { return *n.KafkaNodeID == id }) {
			return nil, fmt.Errorf("node %d is no adopted node of the cluster", id)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("the cluster has no adopted nodes to take over")
	}
	return out, nil
}

// openSecrets opens the secrets that the agent of node n sealed for key and keeps those of the
// configuration: the secrets of TLS and SASL are not kept.
func openSecrets(key *agentseal.Key, n *store.Node, in *agentv1.KafkaInspection) (map[string]string, error) {
	out := map[string]string{}
	if len(in.GetSecretKeys()) == 0 {
		return out, nil
	}
	plain, err := key.Open(n.ID, in.GetSealedSecretProperties())
	if err != nil {
		return nil, fmt.Errorf("opening the secrets of the server.properties of %s: %w", n.Name, err)
	}
	var sp agentv1.SecretProperties
	if err := proto.Unmarshal(plain, &sp); err != nil {
		return nil, fmt.Errorf("the secrets of the server.properties of %s: %w", n.Name, err)
	}
	for k, v := range sp.GetProperties() {
		if _, owned := nodes.Owned(k); !owned {
			out[k] = v
		}
	}
	return out, nil
}

// planFrom plans the takeover from what the agents found.
func planFrom(p *ops.Planner, in importInput) (*ops.Planned, error) {
	imp, err := importNodes(in)
	if err != nil {
		return nil, err
	}
	future := &store.Cluster{ID: in.cluster.ID, Name: in.cluster.Name, Provider: in.cluster.Provider, Settings: maps.Clone(in.cluster.Settings)}
	if future.Settings == nil {
		future.Settings = map[string]any{}
	}
	maps.Copy(future.Settings, imp.changed)
	var list []*store.Node
	byID := map[string]*store.Node{}
	for _, n := range in.list {
		c := *n
		if h, ok := imp.hosts[n.ID]; ok {
			c.AdvertisedHost = h
		}
		list = append(list, &c)
		byID[n.ID] = &c
	}
	exporter := cmp.Or(in.exporter, imp.exporter)
	limits := nodes.LogLimits(imp.config)
	var taking []*store.Node
	inspections := map[string]*agentv1.KafkaInspection{}
	for _, c := range in.taking {
		taking = append(taking, c.node)
		inspections[c.node.ID] = c.in
	}
	steps := []ops.StepSpec{
		{Name: "Check cluster health", Kind: ops.KindHealthGate, Args: ops.HealthGateArgs{}},
		{Name: "Import the configuration of the nodes", Kind: KindImport, Args: importArgs{Settings: imp.changed, Configuration: imp.config,
			Revision: in.stored.Revision, Hosts: imp.hosts, Exporter: imp.exporter}},
	}
	var diffs []NodeDiff
	var names []string
	for _, n := range nodes.InOrder(p, taking) {
		ins, fn := inspections[n.ID], byID[n.ID]
		host := nodes.HostOf(fn)
		rack := cmp.Or(nodes.RackOf(p, n), ins.GetProperties()["broker.rack"])
		rendered, err := nodes.RenderTakeover(future, list, fn, imp.config, host, rack)
		if err != nil {
			return nil, fmt.Errorf("rendering the configuration of %s: %w", n.Name, err)
		}
		heap := imp.settings.BrokerHeap
		if n.Role == nodes.RoleController {
			heap = imp.settings.ControllerHeap
		}
		unit := ins.GetTakeoverUnit()
		if ins.GetAgentUnit() {
			unit = ""
		}
		diffs = append(diffs, NodeDiff{Node: n.ID, Name: n.Name, NodeID: *n.KafkaNodeID, Role: n.Role, ConfigPath: ins.GetConfigPath(),
			Unit: cmp.Or(unit, "brokerium-kafka.service"), Version: imp.version,
			Properties: diffProperties(ins.GetProperties(), rendered, ins.GetSecretKeys(), imp.config, *n.KafkaNodeID),
			Process:    diffProcess(n, ins, imp.version, heap, exporterOpts(n, exporter, host), limits)})
		a := nodes.ArgsOf(in.cluster, n)
		a.Host, a.Rack, a.Version = host, rack, imp.version
		steps = append(steps,
			ops.StepSpec{Name: "Take over " + n.Name, Kind: KindNode, Args: nodeArgs{NodeArgs: a, Unit: unit, ConfigPath: ins.GetConfigPath(),
				ConfigSHA256: ins.GetConfigSha256()}},
			ops.StepSpec{Name: "Check health after " + n.Name, Kind: ops.KindHealthGate, Args: ops.HealthGateArgs{}})
		names = append(names, n.Name)
	}
	warnings := append([]string{"From now on Brokerium owns server.properties, the unit and the Kafka installation of " + strings.Join(names, ", ") +
		": stop changing them with other tools, such as hand edits or Ansible. Undoing the takeover later means creating the operator's unit " +
		"and configuration again outside Brokerium."}, imp.warnings...)
	return &ops.Planned{Doc: ops.PlanDoc{
		Summary: fmt.Sprintf("Take over %d node(s) one at a time with Kafka %s: import their configuration, install the release into the "+
			"directory of the agent and switch each to brokerium-kafka.service; a node whose new unit does not come up starts its old unit again",
			len(names), imp.version),
		Warnings:     warnings,
		Irreversible: true,
		Details:      map[string]any{"nodes": diffs, "settings": imp.changed, "exporter": imp.exporter, "hosts": imp.hosts},
	}, Steps: steps}, nil
}
