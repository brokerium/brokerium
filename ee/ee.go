// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

// Package ee adds the features of Brokerium Enterprise to the server (ADR 0016).
package ee

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/brokerium/brokerium/ee/brokerdefaults"
	"github.com/brokerium/brokerium/ee/configuration"
	"github.com/brokerium/brokerium/ee/grouptools"
	"github.com/brokerium/brokerium/ee/licensing"
	"github.com/brokerium/brokerium/ee/logdirs"
	"github.com/brokerium/brokerium/ee/messagetools"
	"github.com/brokerium/brokerium/ee/monitoring"
	"github.com/brokerium/brokerium/ee/problems"
	"github.com/brokerium/brokerium/ee/security"
	"github.com/brokerium/brokerium/ee/takeover"
	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/api"
	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/config"
	"github.com/brokerium/brokerium/internal/edition"
	"github.com/brokerium/brokerium/internal/metrics"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/secrets"
	"github.com/brokerium/brokerium/internal/store"
)

// Deps are the parts of the server that Enterprise features build on.
type Deps struct {
	Config   config.Server
	Store    *store.Store
	Clusters *cluster.Service
	Engine   *ops.Engine
	Box      *secrets.Box
	Sampler  *metrics.Sampler
	Log      *slog.Logger
	// Nodes creates the clusters whose nodes Brokerium runs.
	Nodes *nodes.Manager
	// ReinstallCommand is the command that gives a host with an enrolled agent other Kafka
	// directories.
	ReinstallCommand func(agentcfg.HostPaths) string
}

// evaluateEvery is how often the state of the license is evaluated again.
const evaluateEvery = time.Hour

// Setup loads the license key, installs its manager as the license manager of the edition,
// starts the hourly evaluation and returns the API routes of the Enterprise features.
// Enterprise operation types set ops.OpType.Feature and are added with ops.Engine.Register.
func Setup(ctx context.Context, d Deps) ([]api.Extension, error) {
	if licensing.TrustsTestKey() {
		d.Log.Warn("this build trusts the public test signing key (licensetest); never run it in production")
	}
	m := &licensing.Manager{Text: d.Config.License, File: d.Config.LicenseFile, Store: d.Store, Log: d.Log}
	if err := m.Load(ctx); err != nil {
		return nil, fmt.Errorf("loading the license key: %w", err)
	}
	edition.SetManager(m)
	go m.Run(ctx, evaluateEvery)
	d.Engine.Register(messagetools.OperationTypes(), messagetools.StepKinds())
	mon, err := monitoring.New(monitoring.Deps{Config: d.Config, Store: d.Store, Box: d.Box, Clusters: d.Clusters,
		Sampler: d.Sampler, Log: d.Log})
	if err != nil {
		return nil, fmt.Errorf("monitoring: %w", err)
	}
	d.Engine.Register(mon.OperationTypes(), mon.StepKinds())
	findings := problems.New(d.Store, d.Clusters, d.Log)
	findings.Start(ctx)
	d.Engine.Register(problems.OperationTypes(), problems.StepKinds())
	settings := &configuration.Service{Store: d.Store, Clusters: d.Clusters, Engine: d.Engine}
	d.Engine.Register(settings.OperationTypes(), settings.StepKinds())
	if d.Nodes != nil {
		d.Nodes.NewClusters = settings
		nodeTakeover := takeover.New(d.Store, d.Clusters, d.Nodes)
		d.Engine.Register(nodeTakeover.OperationTypes(), nodeTakeover.StepKinds())
	}
	dirs := &logdirs.Service{Nodes: d.Store, ReinstallCommand: d.ReinstallCommand}
	d.Engine.Register(dirs.OperationTypes(), dirs.StepKinds())
	exts := []api.Extension{
		featureRoutes{feature: edition.MessageTools, routes: messagetools.Routes},
		featureRoutes{feature: edition.Monitoring, routes: mon.Routes},
		featureRoutes{feature: edition.Problems, routes: findings.Routes},
		mon.MetricsEndpoint(),
		featureRoutes{feature: edition.Configuration, routes: grouptools.Routes},
		featureRoutes{feature: edition.Configuration, routes: brokerdefaults.Routes},
		featureRoutes{feature: edition.Configuration, routes: settings.Routes},
	}
	if d.Nodes != nil {
		exts = append(exts, featureRoutes{feature: edition.Security, routes: (&security.Service{Store: d.Store, Nodes: d.Nodes}).Routes})
	}
	return exts, nil
}

// featureRoutes registers the routes of an Enterprise feature behind its license check.
type featureRoutes struct {
	feature string
	routes  func(s *api.Server) []api.Route
}

func (f featureRoutes) Register(s *api.Server) {
	for _, r := range f.routes(s) {
		s.Route(r.Pattern, r.Role, RequireFeature(f.feature, r.Handler))
	}
}

// RequireFeature wraps the handler of an Enterprise feature: unless the license covers the
// feature, it answers 403 license_required.
func RequireFeature(feature string, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !edition.Allows(feature) {
			api.WriteError(w, http.StatusForbidden, "license_required", edition.LicenseRequired(feature).Error())
			return
		}
		h(w, r)
	}
}
