// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package monitoring

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/edition"
	"github.com/brokerium/brokerium/internal/kafka"
	kafkanodes "github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// Operation types and the step kind of the JMX exporter.
const (
	TypeInstallExporter = "install-jmx-exporter"
	TypeRemoveExporter  = "remove-jmx-exporter"
	KindSaveExporter    = "monitoring-save-exporter"
)

// ExporterParams are the parameters of install-jmx-exporter.
type ExporterParams struct {
	// Port is the port of the exporter on the nodes; DefaultExporterPort when 0.
	Port int `json:"port,omitempty"`
	// Bind is all to listen on every address of the host (the default) or node to listen on the
	// address the node advertises.
	Bind string `json:"bind,omitempty"`
}

// saveExporterArgs store the exporter of a cluster, or forget it with Remove.
type saveExporterArgs struct {
	Remove  bool   `json:"remove,omitempty"`
	Version string `json:"version,omitempty"`
	Port    int    `json:"port,omitempty"`
	Bind    string `json:"bind,omitempty"`
}

// OperationTypes returns the operations of the JMX exporter.
func (svc *Service) OperationTypes() []ops.OpType {
	return []ops.OpType{
		{Type: TypeInstallExporter, Title: "Install the JMX exporter",
			Description: "Install the Prometheus JMX exporter on every node that Brokerium runs and restart the nodes one at a time " +
				"with it; the selector of the cluster and the service discovery for Prometheus follow it.",
			Scope: "cluster", Requires: []string{"restartNodes"}, Feature: edition.Monitoring, Plan: svc.planInstall},
		{Type: TypeRemoveExporter, Title: "Remove the JMX exporter",
			Description: "Restart the nodes one at a time without the JMX exporter that Brokerium installed, then delete it from them.",
			Scope:       "cluster", Requires: []string{"restartNodes"}, Feature: edition.Monitoring, Plan: svc.planRemove},
	}
}

// StepKinds returns the step kinds of the JMX exporter; the steps on the nodes are those of
// internal/kafkanodes.
func (svc *Service) StepKinds() map[string]ops.StepFunc {
	return map[string]ops.StepFunc{KindSaveExporter: svc.stepSave}
}

func decodeParams(raw json.RawMessage, into any) error {
	if len(bytes.TrimSpace(raw)) == 0 {
		raw = []byte("{}")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(into); err != nil {
		return fmt.Errorf("invalid parameters: %w", err)
	}
	return nil
}

// exporterNodes returns the nodes of the cluster of a plan that the exporter runs on, with the
// warnings about the brokers it does not run on.
func (svc *Service) exporterNodes(ctx context.Context, p *ops.Planner) ([]*store.Node, []*store.Node, []string, error) {
	list, err := svc.store.ListNodes(ctx, p.Cluster.ID)
	if err != nil {
		return nil, nil, nil, err
	}
	var brokers []kafka.Broker
	if p.View != nil && p.View.Snapshot != nil {
		brokers = p.View.Snapshot.Brokers
	}
	managed, warnings, err := kafkanodes.ExporterNodes(p.Cluster, list, brokers)
	return list, managed, warnings, err
}

// storedExporter returns the exporter of a cluster, nil when Brokerium runs none.
func (svc *Service) storedExporter(ctx context.Context, clusterID string) (*store.JMXExporter, error) {
	e, err := svc.store.GetJMXExporter(ctx, clusterID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading the JMX exporter of the cluster: %w", err)
	}
	return e, nil
}

func names(list []*store.Node) []string {
	out := make([]string, 0, len(list))
	for _, n := range list {
		out = append(out, n.Name)
	}
	return out
}

func (svc *Service) planInstall(ctx context.Context, p *ops.Planner, raw json.RawMessage) (*ops.Planned, error) {
	var params ExporterParams
	if err := decodeParams(raw, &params); err != nil {
		return nil, err
	}
	if params.Port == 0 {
		params.Port = DefaultExporterPort
	}
	switch params.Bind {
	case "":
		params.Bind = store.ExporterBindAll
	case store.ExporterBindAll, store.ExporterBindNode:
	default:
		return nil, fmt.Errorf("bind must be %s or %s, not %q", store.ExporterBindAll, store.ExporterBindNode, params.Bind)
	}
	list, managed, warnings, err := svc.exporterNodes(ctx, p)
	if err != nil {
		return nil, err
	}
	if err := kafkanodes.CheckExporterPort(p.Cluster, list, params.Port); err != nil {
		return nil, err
	}
	var missing []error
	for _, n := range managed {
		if err := kafkanodes.RequireExporterAgent(n); err != nil {
			missing = append(missing, err)
		}
	}
	if len(missing) > 0 {
		return nil, errors.Join(missing...)
	}
	current, err := svc.storedExporter(ctx, p.Cluster.ID)
	if err != nil {
		return nil, err
	}
	version := kafkanodes.JMXExporter.Version
	steps := kafkanodes.InstallExporterSteps(p.Cluster, managed, version)
	steps = append(steps, ops.StepSpec{Name: fmt.Sprintf("Save the JMX exporter %s on port %d", version, params.Port), Kind: KindSaveExporter,
		Args: saveExporterArgs{Version: version, Port: params.Port, Bind: params.Bind}})
	restart, restarted, err := kafkanodes.RollingRestart(p, managed, nil)
	if err != nil {
		return nil, err
	}
	steps = append(steps, restart...)
	steps = append(steps, kafkanodes.CleanExporterStep(p.Cluster, managed, version))

	var targets []string
	for _, n := range managed {
		targets = append(targets, kafkanodes.ExporterAddress(p.Cluster, n, params.Port))
	}
	summary := fmt.Sprintf("Install the JMX exporter %s on %d node(s), listening on port %d, and restart them one at a time", version,
		len(managed), params.Port)
	if current != nil {
		summary = fmt.Sprintf("Install the JMX exporter %s again on %d node(s), listening on port %d, and restart them one at a time",
			version, len(managed), params.Port)
		if current.Port != params.Port {
			warnings = append(warnings, fmt.Sprintf("the exporter moves from port %d to port %d: scrape configurations that do not use "+
				"the service discovery of Brokerium need the new port", current.Port, params.Port))
		}
	}
	if params.Bind == store.ExporterBindNode {
		warnings = append(warnings, "the exporter listens only on the address each node advertises; Prometheus must reach that address")
	}
	if p.Cluster.Provider == store.ProviderDocker {
		warnings = append(warnings, "Prometheus reaches the exporters of Docker nodes on the lab network, at the names of their containers")
	}
	return &ops.Planned{Doc: ops.PlanDoc{Summary: summary, Warnings: warnings, Details: map[string]any{
		"version": version, "port": params.Port, "bind": params.Bind, "nodes": names(managed), "restart": names(restarted),
		"targets": targets,
	}}, Steps: steps}, nil
}

func (svc *Service) planRemove(ctx context.Context, p *ops.Planner, raw json.RawMessage) (*ops.Planned, error) {
	var params struct{}
	if err := decodeParams(raw, &params); err != nil {
		return nil, err
	}
	list, managed, warnings, err := svc.exporterNodes(ctx, p)
	if err != nil {
		return nil, err
	}
	current, err := svc.storedExporter(ctx, p.Cluster.ID)
	if err != nil {
		return nil, err
	}
	installed := kafkanodes.ExporterTargets(p.Cluster, list, &store.JMXExporter{Port: DefaultExporterPort})
	if current == nil && len(installed) == 0 {
		return nil, errors.New("the cluster has no JMX exporter that Brokerium installed")
	}
	steps := []ops.StepSpec{{Name: "Forget the JMX exporter of the cluster", Kind: KindSaveExporter, Args: saveExporterArgs{Remove: true}}}
	restart, restarted, err := kafkanodes.RollingRestart(p, managed, nil)
	if err != nil {
		return nil, err
	}
	steps = append(steps, restart...)
	steps = append(steps, kafkanodes.CleanExporterStep(p.Cluster, managed, ""))
	return &ops.Planned{Doc: ops.PlanDoc{
		Summary: fmt.Sprintf("Restart %d node(s) one at a time without the JMX exporter, then delete it and its configuration from them",
			len(restarted)),
		Warnings: append(warnings, "Prometheus stops finding the exporters of this cluster in the service discovery of Brokerium at once"),
		Details:  map[string]any{"nodes": names(managed), "restart": names(restarted)},
	}, Steps: steps}, nil
}

func (svc *Service) stepSave(ctx context.Context, x *ops.Exec, raw json.RawMessage) (any, error) {
	var a saveExporterArgs
	if err := json.Unmarshal(raw, &a); err != nil {
		return nil, err
	}
	action, detail := "cluster.jmx-exporter.install", map[string]any{"operation": x.Op.ID, "version": a.Version, "port": a.Port, "bind": a.Bind}
	var err error
	if a.Remove {
		action, detail = "cluster.jmx-exporter.remove", map[string]any{"operation": x.Op.ID}
		err = svc.store.DeleteJMXExporter(ctx, x.Cluster.ID)
	} else {
		err = svc.store.SetJMXExporter(ctx, &store.JMXExporter{ClusterID: x.Cluster.ID, Version: a.Version, Port: a.Port, Bind: a.Bind,
			UpdatedBy: x.Op.CreatedBy})
	}
	if err != nil {
		return nil, err
	}
	raw, _ = json.Marshal(detail)
	if err := svc.store.AddAudit(ctx, store.AuditEntry{Actor: x.Op.CreatedBy, Action: action, ClusterID: x.Cluster.ID,
		Target: x.Cluster.Name, Detail: raw}); err != nil {
		return nil, err
	}
	return detail, nil
}

// ExporterView is the JMX exporter that Brokerium runs on the nodes of a cluster.
type ExporterView struct {
	// Installed is set when Brokerium runs the exporter on the cluster.
	Installed bool       `json:"installed"`
	Version   string     `json:"version,omitempty"`
	Port      int        `json:"port,omitempty"`
	Bind      string     `json:"bind,omitempty"`
	UpdatedAt *time.Time `json:"updatedAt,omitempty"`
	UpdatedBy string     `json:"updatedBy,omitempty"`
	// Latest is the release that install-jmx-exporter installs.
	Latest string `json:"latest"`
	// Targets are the nodes whose agents report the exporter installed.
	Targets []kafkanodes.ExporterTarget `json:"targets"`
	// Unavailable says why Brokerium cannot install the exporter on the cluster.
	Unavailable string `json:"unavailable,omitempty"`
}

// exporterOf returns the exporter that Brokerium runs on the nodes of the cluster of a view and
// their targets; nil without one.
func (svc *Service) exporterOf(ctx context.Context, v *cluster.View) (*store.JMXExporter, []kafkanodes.ExporterTarget, []*store.Node, error) {
	e, err := svc.storedExporter(ctx, v.Cluster.ID)
	if err != nil {
		return nil, nil, nil, err
	}
	list, err := svc.store.ListNodes(ctx, v.Cluster.ID)
	if err != nil {
		return nil, nil, nil, err
	}
	if e == nil {
		return nil, nil, list, nil
	}
	return e, kafkanodes.ExporterTargets(v.Cluster, list, e), list, nil
}

// exporterView describes the exporter of the cluster of a view.
func (svc *Service) exporterView(ctx context.Context, v *cluster.View) (*ExporterView, error) {
	e, targets, list, err := svc.exporterOf(ctx, v)
	if err != nil {
		return nil, err
	}
	out := &ExporterView{Latest: kafkanodes.JMXExporter.Version, Targets: targets}
	if out.Targets == nil {
		out.Targets = []kafkanodes.ExporterTarget{}
	}
	if e != nil {
		at := e.UpdatedAt
		out.Installed, out.Version, out.Port, out.Bind, out.UpdatedAt, out.UpdatedBy = true, e.Version, e.Port, e.Bind, &at, e.UpdatedBy
	}
	var brokers []kafka.Broker
	if v.Snapshot != nil {
		brokers = v.Snapshot.Brokers
	}
	managed, _, err := kafkanodes.ExporterNodes(v.Cluster, list, brokers)
	if err != nil {
		out.Unavailable = err.Error()
		return out, nil
	}
	var missing []string
	for _, n := range managed {
		if err := kafkanodes.RequireExporterAgent(n); err != nil {
			missing = append(missing, err.Error())
		}
	}
	out.Unavailable = strings.Join(missing, "; ")
	return out, nil
}
