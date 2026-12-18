// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

// Package logdirs is the operation move-log-dirs of the Enterprise feature configuration: it adds
// data directories to a broker that Brokerium runs, moves the replicas of the broker between its
// directories with AlterReplicaLogDirs and retires directories, with restarts behind health gates
// (ADR 0027).
package logdirs

import (
	"context"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/edition"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// TypeMove is the operation type.
const TypeMove = "move-log-dirs"

// Step kinds of move-log-dirs.
const (
	KindWaitAgent     = "log-dirs-wait-agent"
	KindSave          = "log-dirs-save"
	KindThrottle      = "log-dirs-throttle"
	KindMove          = "log-dirs-move"
	KindWaitMoves     = "log-dirs-wait-moves"
	KindClearThrottle = "log-dirs-clear-throttle"
)

// ThrottleKey is the broker key that limits the bytes per second moves between the log
// directories of a broker read and write.
const ThrottleKey = "replica.alter.log.dirs.io.max.bytes.per.second"

// Nodes are the node records that move-log-dirs reads and changes; *store.Store implements them.
type Nodes interface {
	ListNodes(ctx context.Context, clusterID string) ([]*store.Node, error)
	GetNode(ctx context.Context, id string) (*store.Node, error)
	SetNodeLogDirs(ctx context.Context, id string, dirs []string) error
}

// admin is the part of the Kafka admin client that moves replicas between log directories;
// *kadm.Client implements it.
type admin interface {
	DescribeBrokerLogDirs(ctx context.Context, broker int32, s kadm.TopicsSet) (kadm.DescribedLogDirs, error)
	AlterBrokerReplicaLogDirs(ctx context.Context, broker int32, alter kadm.AlterReplicaLogDirsReq) (kadm.AlterReplicaLogDirsResponses, error)
	AlterBrokerConfigs(ctx context.Context, configs []kadm.AlterConfig, brokers ...int32) (kadm.AlterConfigsResponses, error)
	Metadata(ctx context.Context, topics ...string) (kadm.Metadata, error)
}

// Service plans and runs move-log-dirs.
type Service struct {
	Nodes Nodes
	// ReinstallCommand is the command that gives a host with an enrolled agent other Kafka
	// directories.
	ReinstallCommand func(agentcfg.HostPaths) string
	// poll is how often the steps that wait look again; zero for every five seconds.
	poll time.Duration
	// adm replaces the admin client of the cluster.
	adm admin
}

func (s *Service) adminOf(x *ops.Exec) admin {
	if s.adm != nil {
		return s.adm
	}
	return x.Client.Adm
}

// OperationTypes returns move-log-dirs.
func (s *Service) OperationTypes() []ops.OpType {
	return []ops.OpType{{
		Type:  TypeMove,
		Title: "Move log directories",
		Description: "Add data directories to a broker that Brokerium runs, move its replicas between its directories " +
			"and retire directories, with restarts behind health gates.",
		Scope:    "broker",
		Requires: []string{"manageConfigs"},
		Feature:  edition.Configuration,
		Plan:     s.planMove,
	}}
}

// StepKinds returns the step kinds of move-log-dirs.
func (s *Service) StepKinds() map[string]ops.StepFunc {
	return map[string]ops.StepFunc{
		KindWaitAgent:     s.stepWaitAgent,
		KindSave:          s.stepSave,
		KindThrottle:      s.stepThrottle,
		KindMove:          s.stepMove,
		KindWaitMoves:     s.stepWaitMoves,
		KindClearThrottle: s.stepClearThrottle,
	}
}

func (s *Service) every() time.Duration {
	if s.poll > 0 {
		return s.poll
	}
	return 5 * time.Second
}
