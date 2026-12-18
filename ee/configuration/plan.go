// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package configuration

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/brokerium/brokerium/ee/brokerdefaults"
	"github.com/brokerium/brokerium/internal/agentcaps"
	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/kafkaconfig"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// TypeApply is the operation that applies a configuration.
const TypeApply = "apply-configuration"

// ErrChanged is returned when the stored configuration changed after the change was made from it.
var ErrChanged = errors.New("the configuration changed")

// ApplyParams are the parameters of apply-configuration.
type ApplyParams struct {
	// Configuration is the configuration to apply; the stored one when it is nil, which applies
	// what the brokers do not run yet.
	Configuration *Desired `json:"configuration,omitempty"`
	// Revision is the revision of the stored configuration the change was made from.
	Revision *int64 `json:"revision,omitempty"`
}

// Kinds of changes in a plan.
const (
	// KindDynamic keys change at runtime through IncrementalAlterConfigs.
	KindDynamic = "dynamic"
	// KindStatic keys change in server.properties and take effect when the nodes restart.
	KindStatic = "static"
	// KindHeap is the heap of brokers or controllers, which takes effect when they restart.
	KindHeap = "heap"
	// KindLogging is a limit of the Kafka logs. log4j2 of Kafka 4 reads it when Kafka starts; the
	// agent deletes the rolled files of Kafka 3 itself, with the limits it was sent last.
	KindLogging = "logging"
)

// loggingNote says how a change of the limits of the Kafka logs applies.
const loggingNote = "nodes on Kafka 4 restart, because log4j2 reads the limits when Kafka starts; the agents of nodes on " +
	"Kafka 3 delete the rolled files themselves and apply the limits without a restart"

// Change is one difference between the configuration to apply and the cluster in a plan.
type Change struct {
	Key string `json:"key"`
	// Broker is set for the value of one broker.
	Broker *int32 `json:"broker,omitempty"`
	From   string `json:"from"`
	To     string `json:"to"`
	Kind   string `json:"kind"`
	// Note says how the change happens when that is not plain from its kind.
	Note string `json:"note,omitempty"`
}

// alteration is one IncrementalAlterConfigs request: for a broker, or for the whole cluster.
type alteration struct {
	Broker *int32            `json:"broker,omitempty"`
	Set    map[string]string `json:"set,omitempty"`
	Delete []string          `json:"delete,omitempty"`
}

func (a *alteration) set(key, value string) {
	if a.Set == nil {
		a.Set = map[string]string{}
	}
	a.Set[key] = value
}

func (a alteration) empty() bool { return len(a.Set) == 0 && len(a.Delete) == 0 }

func (a alteration) configs() []kadm.AlterConfig {
	var out []kadm.AlterConfig
	for _, k := range slices.Sorted(maps.Keys(a.Set)) {
		v := a.Set[k]
		out = append(out, kadm.AlterConfig{Op: kadm.SetConfig, Name: k, Value: &v})
	}
	for _, k := range a.Delete {
		out = append(out, kadm.AlterConfig{Op: kadm.DeleteConfig, Name: k})
	}
	return out
}

func (a alteration) keys() []string {
	return slices.Sorted(slices.Values(append(slices.Collect(maps.Keys(a.Set)), a.Delete...)))
}

// send makes the changes of the alteration with IncrementalAlterConfigs; validateOnly lets Kafka
// check them without making them.
func (a alteration) send(ctx context.Context, adm *kadm.Client, validateOnly bool) error {
	if a.Broker == nil {
		return brokerdefaults.Alter(ctx, adm, a.configs(), validateOnly)
	}
	if err := brokerdefaults.Alter(ctx, adm, a.configs(), validateOnly, *a.Broker); err != nil {
		return fmt.Errorf("broker %d: %w", *a.Broker, err)
	}
	return nil
}

// input is what a change of the configuration is computed from.
type input struct {
	provider string
	catalog  *kafkaconfig.Catalog
	// managed is set when Brokerium writes the server.properties of every node of the cluster.
	managed bool
	// defaults are the values Brokerium renders when the configuration sets none.
	defaults map[string]nodes.Default
	stored   *store.KafkaConfiguration
	desired  Desired
	// settingsHeaps are the heaps the cluster settings name and heaps the heaps the nodes run with.
	settingsHeaps, heaps [2]string
	state                *state
	alive                []int32
}

// diff is what apply-configuration changes.
type diff struct {
	changes []Change
	cluster alteration
	brokers map[int32]*alteration
	// restart is set when static keys change, restartBrokers and restartControllers when the heap
	// of their role changes.
	restart, restartBrokers, restartControllers bool
	// write is set when the server.properties Brokerium renders change.
	write bool
	// save is set when the configuration to apply differs from the stored one.
	save bool
	// logging is set when the limits of the Kafka logs change; logRestart are the ids of the nodes
	// that restart for them and logWrite the nodes that only get their configuration written.
	logging    bool
	logRestart []int32
	logWrite   []*store.Node
	// offline are the brokers whose own values change while they do not serve.
	offline  []int32
	warnings []string
}

func (d *diff) broker(id int32) *alteration {
	if d.brokers[id] == nil {
		d.brokers[id] = &alteration{Broker: &id}
	}
	return d.brokers[id]
}

// compute compares the configuration to apply with the stored one and with what the live brokers
// report. Values the configuration sets change where a broker reports another value: dynamic keys
// for the whole cluster or for one broker, static keys and the heap in server.properties followed
// by a restart. A value the configuration no longer sets returns to the default of Brokerium or of
// Kafka; on clusters Brokerium does not run, its dynamic value is removed and the brokers use their
// own server.properties again.
func compute(in input) diff {
	d := diff{brokers: map[int32]*alteration{}}
	d.save = !maps.Equal(in.desired.Cluster, in.stored.Cluster) || !sameBrokers(in.desired.Brokers, in.stored.Brokers) ||
		!sameHeap(in.desired.BrokerHeap, in.settingsHeaps[0]) || !sameHeap(in.desired.ControllerHeap, in.settingsHeaps[1]) ||
		!sameLogging(in.desired.Logging, in.stored.Logging)
	for _, name := range union(in.desired.Cluster, in.stored.Cluster) {
		key, known := in.catalog.Key(kafkaconfig.Broker, name)
		want, set := in.desired.Cluster[name]
		old, had := in.stored.Cluster[name]
		rendered := in.managed && (set != had || want != old)
		d.write = d.write || rendered
		target, hasTarget := in.target(name, key, known, want, set)
		to := label(want, set, target, in.defaults[name])
		if !known || key.ReadOnly {
			if !in.managed {
				continue
			}
			from, differs := in.current(name, key, target, hasTarget)
			switch {
			case differs:
				d.restart = true
				d.changes = append(d.changes, Change{Key: name, From: from, To: to, Kind: KindStatic})
			case rendered:
				d.changes = append(d.changes, Change{Key: name, From: from, To: to, Kind: KindStatic, Note: alreadyRuns})
			}
			continue
		}
		have, hasHave := in.state.cluster[name]
		change := Change{Key: name, From: in.describe(name), Kind: KindDynamic, To: to}
		switch {
		case set && hasHave && same(key, have, want):
		case set && !hasHave && in.fallbackIs(name, key, want):
		case set:
			d.cluster.set(name, want)
			d.changes = append(d.changes, change)
		case !had:
		case !hasTarget:
			if hasHave {
				d.cluster.Delete = append(d.cluster.Delete, name)
				if !in.managed {
					change.To = "the configuration of the brokers"
				}
				d.changes = append(d.changes, change)
			}
			if stale := in.staleStatic(name); in.managed && len(stale) > 0 {
				d.warnings = append(d.warnings, fmt.Sprintf("%s keeps its value from server.properties on broker(s) %s until they restart",
					name, strings.Join(stale, ", ")))
			}
		case in.fallbackIs(name, key, target):
			if hasHave {
				d.cluster.Delete = append(d.cluster.Delete, name)
				d.changes = append(d.changes, change)
			}
		default:
			d.cluster.set(name, target)
			change.Note = "set rather than removed: the brokers started with another value in server.properties"
			d.changes = append(d.changes, change)
		}
	}
	for _, id := range unionIDs(in.desired.Brokers, in.stored.Brokers) {
		for _, name := range union(in.desired.Brokers[id], in.stored.Brokers[id]) {
			key, known := in.catalog.Key(kafkaconfig.Broker, name)
			want, set := in.desired.Brokers[id][name]
			old, had := in.stored.Brokers[id][name]
			changed := set != had || want != old
			if !changed && (!known || key.ReadOnly) {
				// A value that a takeover kept in server.properties of the node.
				continue
			}
			d.write = d.write || (in.managed && changed)
			if !slices.Contains(in.alive, id) {
				if changed && !slices.Contains(d.offline, id) {
					d.offline = append(d.offline, id)
				}
				continue
			}
			r := in.state.brokers[id][name]
			change := Change{Key: name, Broker: &id, Kind: KindDynamic, From: show(r.Broker, "the value of the cluster"), To: want}
			switch {
			case set && (r.Broker == nil || !same(key, *r.Broker, want)):
				d.broker(id).set(name, want)
				d.changes = append(d.changes, change)
			case !set && had && r.Broker != nil:
				d.broker(id).Delete = append(d.broker(id).Delete, name)
				change.To = "the value of the cluster"
				d.changes = append(d.changes, change)
			}
		}
	}
	d.heapChanges(in)
	d.loggingChanges(in)
	d.warnings = append(d.warnings, in.foreignValues()...)
	return d
}

// loggingChanges compares the limits of the Kafka logs to apply with the stored ones.
func (d *diff) loggingChanges(in input) {
	from, to := nodes.LogLimits(in.stored), nodes.LogLimits(&store.KafkaConfiguration{Logging: in.desired.Logging})
	if !in.managed || from == to {
		return
	}
	d.logging = true
	if from.MaxAgeDays != to.MaxAgeDays {
		d.changes = append(d.changes, Change{Key: "logging.maxAgeDays", From: strconv.Itoa(int(from.MaxAgeDays)),
			To: strconv.Itoa(int(to.MaxAgeDays)), Kind: KindLogging, Note: loggingNote})
	}
	if from.MaxFiles != to.MaxFiles {
		d.changes = append(d.changes, Change{Key: "logging.maxFiles", From: strconv.Itoa(int(from.MaxFiles)),
			To: strconv.Itoa(int(to.MaxFiles)), Kind: KindLogging, Note: loggingNote})
	}
}

// splitLogging sorts the nodes for a change of the limits of the Kafka logs: nodes on Kafka 4
// restart, nodes on Kafka 3 only get their configuration written, and agents before 0.5.0 keep
// the logging configuration of their release.
func (d *diff) splitLogging(c *store.Cluster, rendered []*store.Node) {
	if !d.logging {
		return
	}
	for _, n := range rendered {
		switch {
		case nodes.RequireCapability(n, agentcaps.Logging) != nil:
			d.warnings = append(d.warnings, n.Name+" runs an agent before 0.5.0, which keeps the logging configuration of the Kafka release")
		case nodes.LogLimitsNeedRestart(c, n):
			d.logRestart = append(d.logRestart, *n.KafkaNodeID)
		default:
			d.logWrite = append(d.logWrite, n)
		}
	}
}

func sameLogging(a, b *store.LogLimits) bool {
	return nodes.LogLimits(&store.KafkaConfiguration{Logging: a}) == nodes.LogLimits(&store.KafkaConfiguration{Logging: b})
}

// alreadyRuns notes a static value that the configuration now sets while the brokers already run it.
const alreadyRuns = "the brokers already run this value"

// staleStatic lists the live brokers that started with a value of a key in server.properties.
func (in input) staleStatic(name string) []string {
	var out []string
	for _, id := range in.alive {
		if in.state.brokers[id][name].Static != nil {
			out = append(out, strconv.Itoa(int(id)))
		}
	}
	return out
}

// heapChanges restarts the nodes of a role whose heap changes.
func (d *diff) heapChanges(in input) {
	roles := [2]string{nodes.RoleBroker, nodes.RoleController}
	for i, want := range [2]string{in.desired.BrokerHeap, in.desired.ControllerHeap} {
		effective := want
		if effective == "" {
			effective = nodes.DefaultHeap(in.provider, roles[i])
		}
		if !in.managed || sameHeap(effective, in.heaps[i]) {
			continue
		}
		d.changes = append(d.changes, Change{Key: [2]string{"brokerHeap", "controllerHeap"}[i], From: in.heaps[i], To: effective, Kind: KindHeap})
		if i == 0 {
			d.restartBrokers = true
		} else {
			d.restartControllers = true
		}
	}
}

// target is the value a key gets: the configured value, else the default of Brokerium, else the
// default of Kafka on clusters Brokerium runs. Without one the brokers use their own configuration.
func (in input) target(name string, key kafkaconfig.Key, known bool, want string, set bool) (string, bool) {
	switch {
	case set:
		return want, true
	case !in.managed:
		return "", false
	}
	if d, ok := in.defaults[name]; ok {
		return d.Value, true
	}
	if known && key.Default != nil {
		return *key.Default, true
	}
	return "", false
}

// current describes the value of a static key on the live brokers and reports whether a broker
// runs another value than target; without a target, whether a broker has a value from
// server.properties.
func (in input) current(name string, key kafkaconfig.Key, target string, hasTarget bool) (string, bool) {
	differs := false
	for _, id := range in.alive {
		r, ok := in.state.brokers[id][name]
		switch {
		case !ok:
		case !hasTarget:
			differs = differs || r.Static != nil
		case r.Value == nil:
			differs = true
		default:
			differs = differs || !same(key, *r.Value, target)
		}
	}
	return in.describe(name), differs
}

// fallbackIs reports whether every live broker without a value of its own uses value without
// dynamic values for the whole cluster: from server.properties or as the default of Kafka.
func (in input) fallbackIs(name string, key kafkaconfig.Key, value string) bool {
	checked := false
	for _, id := range in.alive {
		r, ok := in.state.brokers[id][name]
		if !ok {
			return false
		}
		if r.Broker != nil {
			continue
		}
		if f := r.fallback(); f == nil || !same(key, *f, value) {
			return false
		}
		checked = true
	}
	return checked
}

// describe sums up the values the live brokers report for a key: one value, with "(default)" for
// the default of Kafka, or the values of the brokers when they differ.
func (in input) describe(name string) string {
	byValue := map[string][]string{}
	var order []string
	for _, id := range in.alive {
		r, ok := in.state.brokers[id][name]
		if !ok {
			continue
		}
		v := show(r.Value, "none")
		if r.Source == kmsg.ConfigSourceDefaultConfig {
			v += " (default)"
		}
		if _, seen := byValue[v]; !seen {
			order = append(order, v)
		}
		byValue[v] = append(byValue[v], strconv.Itoa(int(id)))
	}
	switch len(order) {
	case 0:
		return "not reported"
	case 1:
		return order[0]
	}
	parts := make([]string, 0, len(order))
	for _, v := range order {
		parts = append(parts, fmt.Sprintf("%s on %s", v, strings.Join(byValue[v], ", ")))
	}
	return strings.Join(parts, "; ")
}

// foreignValues warns about values of single brokers that the configuration does not manage for
// keys it sets for the whole cluster: the value of the cluster does not apply to these brokers.
func (in input) foreignValues() []string {
	var out []string
	for _, name := range slices.Sorted(maps.Keys(in.desired.Cluster)) {
		for _, id := range in.alive {
			r := in.state.brokers[id][name]
			_, managed := in.desired.Brokers[id][name]
			_, stored := in.stored.Brokers[id][name]
			if r.Broker != nil && !managed && !stored {
				out = append(out, fmt.Sprintf("broker %d has its own value %s of %s, set outside the configuration; the value of the cluster does not apply to it",
					id, *r.Broker, name))
			}
		}
	}
	return out
}

// label names the value a key gets in a plan.
func label(want string, set bool, target string, d nodes.Default) string {
	switch {
	case set:
		return want
	case d.Value != "" && d.Value == target:
		return fmt.Sprintf("%s (default of Brokerium)", target)
	case target != "":
		return fmt.Sprintf("%s (default)", target)
	}
	return "the default"
}

func show(v *string, none string) string {
	if v == nil {
		return none
	}
	return *v
}

// same reports whether two values of a key are equal in the form Kafka reports them.
func same(key kafkaconfig.Key, a, b string) bool {
	if a == b {
		return true
	}
	na, errA := normalize(key, a)
	nb, errB := normalize(key, b)
	return errA == nil && errB == nil && na == nb
}

func union(a, b map[string]string) []string {
	keys := slices.Collect(maps.Keys(a))
	for k := range b {
		if _, ok := a[k]; !ok {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	return keys
}

func unionIDs(a, b map[int32]map[string]string) []int32 {
	ids := slices.Collect(maps.Keys(a))
	for id := range b {
		if _, ok := a[id]; !ok {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

func sameBrokers(a, b map[int32]map[string]string) bool {
	return maps.EqualFunc(nonEmpty(a), nonEmpty(b), func(x, y map[string]string) bool { return maps.Equal(x, y) })
}

func nonEmpty(m map[int32]map[string]string) map[int32]map[string]string {
	out := map[int32]map[string]string{}
	for id, values := range m {
		if len(values) > 0 {
			out[id] = values
		}
	}
	return out
}

// planApply plans apply-configuration.
func (s *Service) planApply(ctx context.Context, p *ops.Planner, raw json.RawMessage) (*ops.Planned, error) {
	var params ApplyParams
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&params); err != nil {
		return nil, fmt.Errorf("invalid parameters: %w", err)
	}
	if p.View.Snapshot == nil {
		return nil, errors.New("the cluster is unreachable")
	}
	c := p.Cluster
	stored, err := s.Store.GetKafkaConfiguration(ctx, c.ID)
	if err != nil {
		return nil, err
	}
	if params.Revision != nil && *params.Revision != stored.Revision {
		return nil, fmt.Errorf("%w since you loaded it: it was revision %d and is revision %d now; load it again", ErrChanged,
			*params.Revision, stored.Revision)
	}
	cat, rel, err := releaseOf(c, p.View)
	if err != nil {
		return nil, err
	}
	list, err := s.Store.ListNodes(ctx, c.ID)
	if err != nil {
		return nil, err
	}
	rendered, staticErr := nodes.Rendered(c, list, p.View.Snapshot.Brokers)
	desired := storedDesired(stored, c)
	if params.Configuration != nil {
		desired = *params.Configuration
	}
	chk := newChecker(c, cat, p.View, staticErr)
	chk.logging, chk.stored = stored.Logging, stored
	desired, problems := chk.check(desired)
	if len(problems) > 0 {
		return nil, &InvalidError{Problems: problems}
	}
	alive := aliveBrokers(p.View)
	st, err := readState(ctx, p.Client.Adm, alive)
	if err != nil {
		return nil, err
	}
	brokerHeap, controllerHeap := nodes.Heaps(c)
	in := input{provider: c.Provider, catalog: cat, managed: staticErr == nil, defaults: nodes.Defaults(c), stored: stored,
		desired: desired, settingsHeaps: chk.heaps, heaps: [2]string{brokerHeap, controllerHeap}, state: st, alive: alive}
	d := compute(in)
	d.splitLogging(c, rendered)
	if len(d.offline) > 0 {
		return nil, fmt.Errorf("broker(s) %v do not serve: the values of single brokers change only while they serve", d.offline)
	}
	if err := validateAlterations(ctx, p.Client.Adm, d); err != nil {
		return nil, err
	}
	steps, restarted, err := d.steps(p, stored, desired, rendered)
	if err != nil {
		return nil, err
	}
	doc := ops.PlanDoc{Summary: d.summary(restarted), Warnings: d.warnings,
		Details: map[string]any{"changes": d.changes, "release": rel, "revision": stored.Revision}}
	if rel.Note != "" {
		doc.Warnings = append([]string{rel.Note}, doc.Warnings...)
	}
	if len(restarted) > 0 {
		names := make([]string, 0, len(restarted))
		for _, n := range restarted {
			names = append(names, n.Name)
		}
		doc.Details["restart"] = names
		if !p.View.Capabilities.RestartNodes {
			return nil, errors.New("the change restarts nodes, which this cluster cannot do now: " + strings.Join(p.View.Capabilities.Notes, " "))
		}
	}
	if c.Provider == store.ProviderStrimzi && (!d.cluster.empty() || len(d.brokers) > 0) {
		doc.Warnings = append(doc.Warnings, "Strimzi applies spec.kafka.config of the Kafka resource and may revert dynamic values it does not have")
	}
	return &ops.Planned{Doc: doc, Steps: steps}, nil
}

// steps turns a diff into the steps of apply-configuration: the health gate, saving the
// configuration, the dynamic changes for the cluster and for single brokers, then a rolling restart
// for static keys and the heap, or writing server.properties when only rendered values change.
func (d diff) steps(p *ops.Planner, stored *store.KafkaConfiguration, desired Desired, rendered []*store.Node) ([]ops.StepSpec, []*store.Node, error) {
	steps := []ops.StepSpec{{Name: "Check cluster health", Kind: ops.KindHealthGate, Args: ops.HealthGateArgs{}}}
	if d.save {
		steps = append(steps, ops.StepSpec{Name: fmt.Sprintf("Save the configuration (revision %d)", stored.Revision+1), Kind: KindSave,
			Args: saveArgs{Configuration: desired, Revision: stored.Revision}})
	}
	if !d.cluster.empty() {
		steps = append(steps, ops.StepSpec{Name: "Change " + strings.Join(d.cluster.keys(), ", ") + " for the whole cluster",
			Kind: KindAlter, Args: d.cluster})
	}
	for _, id := range slices.Sorted(maps.Keys(d.brokers)) {
		a := *d.brokers[id]
		steps = append(steps, ops.StepSpec{Name: fmt.Sprintf("Change %s on broker %d", strings.Join(a.keys(), ", "), id),
			Kind: KindAlter, Args: a})
	}
	var restarted []*store.Node
	switch {
	case d.restart || d.restartBrokers || d.restartControllers || len(d.logRestart) > 0:
		var only []int32
		if !d.restart {
			for _, n := range rendered {
				broker := n.Role == nodes.RoleBroker || n.Role == nodes.RoleCombined
				if (d.restartBrokers && broker) || (d.restartControllers && n.Role == nodes.RoleController) ||
					slices.Contains(d.logRestart, *n.KafkaNodeID) {
					only = append(only, *n.KafkaNodeID)
				}
			}
		}
		restart, nodesRestarted, err := nodes.RollingRestart(p, rendered, only)
		if err != nil {
			return nil, nil, err
		}
		steps, restarted = append(steps, restart...), nodesRestarted
		var write []*store.Node
		for _, n := range d.logWrite {
			if !slices.Contains(restarted, n) {
				write = append(write, n)
			}
		}
		steps = append(steps, nodes.WriteConfiguration(p, write)...)
	case d.write || d.logging:
		steps = append(steps, nodes.WriteConfiguration(p, rendered)...)
	}
	if len(steps) == 1 {
		return nil, nil, nil
	}
	steps = append(steps, ops.StepSpec{Name: "Read the configuration of the brokers again", Kind: KindRefresh})
	return steps, restarted, nil
}

// summary sums up a diff for the plan.
func (d diff) summary(restarted []*store.Node) string {
	counts := map[string]int{}
	for _, c := range d.changes {
		if c.Note != alreadyRuns {
			counts[c.Kind]++
		}
	}
	var parts []string
	if n := counts[KindDynamic]; n > 0 {
		parts = append(parts, fmt.Sprintf("%d dynamic change(s) without a restart", n))
	}
	static, logs := counts[KindStatic]+counts[KindHeap], counts[KindLogging]
	var restartFor []string
	if static > 0 {
		restartFor = append(restartFor, fmt.Sprintf("%d static change(s)", static))
	}
	if logs > 0 && len(restarted) > 0 {
		restartFor = append(restartFor, fmt.Sprintf("%d change(s) of the log limits", logs))
	}
	if len(restartFor) > 0 {
		parts = append(parts, fmt.Sprintf("%s with a rolling restart of %d node(s)", strings.Join(restartFor, " and "), len(restarted)))
	}
	if logs > 0 && len(restarted) == 0 {
		parts = append(parts, fmt.Sprintf("%d change(s) of the log limits, which the agents apply without a restart", logs))
	}
	switch {
	case len(parts) > 0:
		return "Apply the configuration: " + strings.Join(parts, " and ")
	case d.save:
		return "Save the configuration; the brokers already run it"
	}
	return "The cluster already runs this configuration; nothing to change"
}

// validateAlterations asks the brokers to validate the dynamic changes without making them.
func validateAlterations(ctx context.Context, adm *kadm.Client, d diff) error {
	all := []alteration{d.cluster}
	for _, id := range slices.Sorted(maps.Keys(d.brokers)) {
		all = append(all, *d.brokers[id])
	}
	for _, a := range all {
		if a.empty() {
			continue
		}
		if err := a.send(ctx, adm, true); err != nil {
			return fmt.Errorf("the brokers refuse the change: %w", err)
		}
	}
	return nil
}

// newChecker returns the checker of the configuration of a cluster.
func newChecker(c *store.Cluster, cat *kafkaconfig.Catalog, v *cluster.View, static error) checker {
	brokers := map[int32]bool{}
	if v.Snapshot != nil {
		for _, b := range v.Snapshot.Brokers {
			brokers[b.ID] = true
		}
	}
	return checker{catalog: cat, static: static, brokers: brokers, defaults: nodes.Defaults(c), heaps: settingsHeaps(c)}
}

// settingsHeaps are the heap options the settings of a cluster name, empty when they name none.
func settingsHeaps(c *store.Cluster) [2]string {
	broker, _ := c.Settings["brokerHeap"].(string)
	controller, _ := c.Settings["controllerHeap"].(string)
	return [2]string{broker, controller}
}

// storedDesired is the stored configuration of a cluster with the heaps of its settings.
func storedDesired(cfg *store.KafkaConfiguration, c *store.Cluster) Desired {
	heaps := settingsHeaps(c)
	d := Desired{Cluster: maps.Clone(cfg.Cluster), Brokers: cloneBrokers(cfg.Brokers), BrokerHeap: heaps[0], ControllerHeap: heaps[1]}
	if cfg.Logging != nil {
		l := *cfg.Logging
		d.Logging = &l
	}
	return d
}

func cloneBrokers(m map[int32]map[string]string) map[int32]map[string]string {
	out := make(map[int32]map[string]string, len(m))
	for id, values := range m {
		out[id] = maps.Clone(values)
	}
	return out
}

// aliveBrokers are the ids of the brokers that serve.
func aliveBrokers(v *cluster.View) []int32 {
	var out []int32
	for _, b := range v.Snapshot.Brokers {
		if b.Alive && !b.Fenced {
			out = append(out, b.ID)
		}
	}
	slices.Sort(out)
	return out
}
