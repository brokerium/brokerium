// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

// Package configuration is the Enterprise feature configuration (ADR 0025): the typed Kafka
// configuration of clusters, checked against the catalog of their Kafka release, and the operation
// apply-configuration, which changes dynamic keys through IncrementalAlterConfigs and static keys
// and the heap through the server.properties of the nodes Brokerium runs and a rolling restart.
//
// The configuration itself is data of both editions: Brokerium renders it whatever the license,
// so that clusters keep it (internal/nodes). This package only reads and changes it.
package configuration

import (
	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/edition"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// Service serves the configuration of clusters.
type Service struct {
	Store    *store.Store
	Clusters *cluster.Service
	Engine   *ops.Engine
}

// OperationTypes returns the operation types of the configuration.
func (s *Service) OperationTypes() []ops.OpType {
	return []ops.OpType{{
		Type:  TypeApply,
		Title: "Apply configuration",
		Description: "Change the Kafka configuration of the cluster: dynamic keys without a restart, static keys and the heap " +
			"in server.properties followed by a rolling restart.",
		Scope:    "cluster",
		Requires: []string{"manageConfigs"},
		Feature:  edition.Configuration,
		Plan:     s.planApply,
	}}
}

// StepKinds returns the step kinds of apply-configuration.
func (s *Service) StepKinds() map[string]ops.StepFunc {
	return map[string]ops.StepFunc{KindSave: s.stepSave, KindAlter: s.stepAlter, KindRefresh: s.stepRefresh}
}
