// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package security

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/brokerium/brokerium/internal/edition"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// TypeChangeListeners moves a running cluster to other listeners in phases (ADR 0026).
const TypeChangeListeners = "change-listeners"

// ChangeParams are the parameters of change-listeners: the listeners and security that the cluster
// moves to; without security it keeps its own.
type ChangeParams struct {
	Listeners *nodes.Listeners `json:"listeners"`
	Security  *nodes.Security  `json:"security"`
}

// OperationTypes returns the operation types of the feature security.
func (s *Service) OperationTypes() []ops.OpType {
	return []ops.OpType{{
		Type:  TypeChangeListeners,
		Title: "Change listeners",
		Description: "Move a cluster whose nodes Brokerium runs to other listeners, ports, TLS, SASL and PLAIN users in phases, each a " +
			"rolling restart: add the new listeners, switch the inter-broker and controller listeners, switch the connection of " +
			"Brokerium, remove the old listeners.",
		Scope:    "cluster",
		Requires: []string{"restartNodes"},
		Feature:  edition.Security,
		Plan:     s.planChange,
	}}
}

// PhaseDoc describes a phase of change-listeners in its plan.
type PhaseDoc struct {
	Phase   string   `json:"phase"`
	Title   string   `json:"title"`
	Restart []string `json:"restart"`
}

func (s *Service) planChange(ctx context.Context, p *ops.Planner, raw json.RawMessage) (*ops.Planned, error) {
	var params ChangeParams
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&params); err != nil {
		return nil, fmt.Errorf("invalid parameters: %w", err)
	}
	if params.Listeners == nil {
		return nil, errors.New("listeners: name the listeners the cluster moves to")
	}
	c := p.Cluster
	if c.Provider != store.ProviderDocker && c.Provider != store.ProviderAgent {
		return nil, ErrNotManaged
	}
	_, sec, _ := nodes.ClusterListeners(c)
	if params.Security != nil {
		sec = *params.Security
	}
	change, err := s.Nodes.PlanListenerChange(ctx, p, *params.Listeners, sec)
	if err != nil {
		return nil, err
	}
	if !p.View.Capabilities.RestartNodes {
		return nil, errors.New("the change restarts nodes, which this cluster cannot do now: " + strings.Join(p.View.Capabilities.Notes, " "))
	}
	steps, docs, restarts := changeSteps(p, change)
	summary := fmt.Sprintf("Change the listeners in %d phase(s), %d node restart(s): %s", len(docs), restarts, phaseList(docs))
	details := map[string]any{"phases": docs, "registration": change.Registration, "listeners": change.To, "security": change.Security}
	if len(change.Leaving) > 0 {
		details["leaving"] = change.Leaving
	}
	if change.Controller != "" {
		details["controller"] = change.Controller
	}
	if users := userChanges(change); len(users) > 0 {
		details["users"] = users
	}
	return &ops.Planned{Doc: ops.PlanDoc{Summary: summary, Warnings: change.Warnings, Details: details}, Steps: steps}, nil
}

func phaseList(docs []PhaseDoc) string {
	names := make([]string, 0, len(docs))
	for _, d := range docs {
		names = append(names, d.Phase)
	}
	return strings.Join(names, ", ")
}

func userChanges(change *nodes.ListenerChange) map[string][]string {
	out := map[string][]string{}
	for k, v := range map[string][]string{"added": change.Added, "changed": change.Changed, "removed": change.Removed} {
		if len(v) > 0 {
			out[k] = v
		}
	}
	return out
}

// changeSteps turns the phases of a change into steps: a health gate, then for each phase saving
// its listeners, the restarts of the nodes whose server.properties change with them behind health
// gates, and marking the listeners applied. Before the nodes switch to a new controller listener,
// every voter has to announce it.
func changeSteps(p *ops.Planner, change *nodes.ListenerChange) ([]ops.StepSpec, []PhaseDoc, int) {
	docker := p.Cluster.Provider == store.ProviderDocker
	steps := []ops.StepSpec{{Name: "Check cluster health", Kind: ops.KindHealthGate, Args: ops.HealthGateArgs{}}}
	var docs []PhaseDoc
	restarts := 0
	cur, _, _ := nodes.ClusterListeners(p.Cluster)
	prev := cur
	for i, ph := range change.Phases {
		title := phaseTitle(prev, ph, change)
		doc := PhaseDoc{Phase: ph.Phase, Title: title, Restart: []string{}}
		for _, n := range ph.Restart {
			doc.Restart = append(doc.Restart, n.Name)
		}
		docs = append(docs, doc)
		restarts += len(ph.Restart)
		label := fmt.Sprintf("Phase %d (%s): ", i+1, ph.Phase)
		if ph.Phase == nodes.PhaseSwitch && change.Controller != "" {
			steps = append(steps, ops.StepSpec{Name: label + "Check that every voter announces " + change.Controller,
				Kind: nodes.KindWaitVoters, Args: nodes.VotersArgs{Listener: change.Controller}})
		}
		if ph.Phase != nodes.PhaseResume {
			args := nodes.ListenerArgs{Phase: ph.Phase, Listeners: ph.Listeners, Security: ph.Security, Users: ph.Phase == nodes.PhaseAdd}
			if ph.Phase == nodes.PhaseRegister {
				args.Registration = &nodes.ListenerTarget{Listeners: change.To, Security: change.Security}
			}
			steps = append(steps, ops.StepSpec{Name: label + capitalize(title), Kind: nodes.KindSaveListeners, Args: args})
		}
		if ph.Phase == nodes.PhaseRegister && (!docker || len(ph.Restart) == 0) {
			steps = append(steps, ops.StepSpec{Name: label + "Check the cluster over the new connection", Kind: ops.KindHealthGate,
				Args: ops.HealthGateArgs{}})
		}
		for _, st := range nodes.RestartSteps(p, ph.Restart, false) {
			st.Name = label + st.Name
			steps = append(steps, st)
		}
		steps = append(steps, ops.StepSpec{Name: label + "Mark the listeners applied", Kind: nodes.KindSaveListeners,
			Args: nodes.ListenerArgs{Phase: ph.Phase, Applied: true}})
		prev = ph.Listeners
	}
	return steps, docs, restarts
}

func capitalize(s string) string {
	if s == "" {
		return s
	}
	return strings.ToUpper(s[:1]) + s[1:]
}

// phaseTitle says what a phase changes.
func phaseTitle(prev nodes.Listeners, ph nodes.ListenerPhase, change *nodes.ListenerChange) string {
	ls := ph.Listeners
	switch ph.Phase {
	case nodes.PhaseResume:
		return "restart the nodes that the interrupted change left with older listeners"
	case nodes.PhaseAdd:
		var added []string
		for _, l := range ls.Clients {
			if !slices.ContainsFunc(prev.Clients, func(o nodes.Listener) bool { return o.Name == l.Name }) {
				added = append(added, l.Name)
			}
		}
		if t := ls.Transition; t != nil && t.Controller != nil && t.Controller.Name == change.Controller {
			added = append(added, t.Controller.Name)
		}
		if len(added) == 0 {
			return "change the listeners and PLAIN users in place"
		}
		return "add " + strings.Join(added, ", ") + " next to the current listeners"
	case nodes.PhaseSwitch:
		var parts []string
		if ls.InterBroker != prev.InterBroker {
			parts = append(parts, "the inter-broker listener to "+ls.InterBroker)
		}
		if ls.Controller.Name != prev.Controller.Name {
			parts = append(parts, "the controller listener to "+ls.Controller.Name)
		}
		return "switch " + strings.Join(parts, " and ")
	case nodes.PhaseRegister:
		if change.Controller != "" {
			return "move the connections of Brokerium to " + change.Registration + " and to the controllers on " + change.Controller
		}
		return "move the connection of Brokerium to " + change.Registration
	case nodes.PhaseRemove:
		removed := slices.Clone(change.Leaving)
		if t := prev.Transition; t != nil && t.Controller != nil && t.Controller.Name != ls.Controller.Name {
			removed = append(removed, t.Controller.Name)
		}
		if len(removed) > 0 {
			return "remove " + strings.Join(removed, ", ")
		}
		return "keep only the new listeners"
	}
	return ph.Phase
}
