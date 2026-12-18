// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

// Package takeover is the Enterprise feature node-takeover (ADR 0028): the operation
// takeover-nodes moves adopted nodes into Brokerium one at a time. It imports the operator's
// server.properties, unit and JVM options into the settings, the listener model and the
// configuration of the cluster, shows the rendered result next to the original, installs the same
// Kafka release into the directory of the agent and switches each node from the operator's unit
// to brokerium-kafka.service behind health gates, starting the old unit again when the new one
// does not come up.
package takeover

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/edition"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// TypeTakeover is the operation that takes adopted nodes over.
const TypeTakeover = "takeover-nodes"

// Step kinds of takeover-nodes.
const (
	KindImport = "takeover-import"
	KindNode   = "takeover-node"
)

// agents are the node steps of a takeover (nodes.Manager).
type agents interface {
	Inspect(ctx context.Context, n *store.Node, key []byte) (*agentv1.KafkaInspection, error)
	SaveImportedSecrets(ctx context.Context, clusterID, nodeID string, props map[string]string, actor string) error
	InstallOwn(ctx context.Context, a nodes.NodeArgs, version string) (string, error)
	ConfigureTakeover(ctx context.Context, x *ops.Exec, a nodes.NodeArgs) (any, error)
	SwitchUnit(ctx context.Context, a nodes.NodeArgs, unit, version string, rollback bool) (*agentv1.NodeStatus, error)
	WaitNewKafka(ctx context.Context, x *ops.Exec, a nodes.NodeArgs, before *agentv1.KafkaProcess, want string) (any, error)
	WaitReady(ctx context.Context, x *ops.Exec, a nodes.NodeArgs) (any, error)
	WaitOperatorKafka(ctx context.Context, x *ops.Exec, a nodes.NodeArgs) (any, error)
}

// Service plans and runs takeovers.
type Service struct {
	Store    *store.Store
	Clusters *cluster.Service
	Nodes    agents
}

// New returns the takeover of the nodes that m runs.
func New(s *store.Store, clusters *cluster.Service, m *nodes.Manager) *Service {
	return &Service{Store: s, Clusters: clusters, Nodes: m}
}

// OperationTypes returns takeover-nodes.
func (s *Service) OperationTypes() []ops.OpType {
	return []ops.OpType{{
		Type:  TypeTakeover,
		Title: "Take over nodes",
		Description: "Make adopted nodes managed by Brokerium one at a time: import their server.properties, unit and JVM options, " +
			"install the same Kafka release and switch them to brokerium-kafka.service behind health gates.",
		Scope:        "cluster",
		Requires:     []string{"manageConfigs"},
		Irreversible: true,
		Feature:      edition.NodeTakeover,
		Plan:         s.planTakeover,
	}}
}

// StepKinds returns the step kinds of takeover-nodes.
func (s *Service) StepKinds() map[string]ops.StepFunc {
	return map[string]ops.StepFunc{KindImport: s.stepImport, KindNode: s.stepNode}
}

// jsonUnmarshal reads a JSON document that may be missing.
func jsonUnmarshal(raw json.RawMessage, v any) error {
	if len(raw) == 0 {
		return errors.New("no document")
	}
	return json.Unmarshal(raw, v)
}
