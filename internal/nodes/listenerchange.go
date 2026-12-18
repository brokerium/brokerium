// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/brokerium/brokerium/internal/agentcaps"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// change-listeners (ADR 0026) moves a running cluster to other listeners through states in which
// the old and the new listeners exist next to each other. Each state is stored as the listeners of
// the cluster before the nodes restart with it, so that a cancelled change leaves listeners that
// every operation renders and that the nodes reach each other on.

// PhaseResume restarts every node with the listeners that a cancelled change-listeners left, so
// that the next phases start from nodes that all have them.
const PhaseResume = "resume"

// MinControllerMoveVersion is the first Kafka release on which change-listeners moves the
// controller listener. In the lab, voters of Kafka 3.9 and 4.0 did not all announce their new
// listener to the quorum leader after a restart (UpdateRaftVoter, KIP-853), and the leader failed
// once the nodes connected to it on the new listener; from Kafka 4.1 on every voter did.
const MinControllerMoveVersion = "4.1.0"

// ListenerPhase is a phase of change-listeners: the listeners and security that the nodes get,
// and the nodes whose server.properties change with them.
type ListenerPhase struct {
	Phase     string
	Listeners Listeners
	Security  Security
	Restart   []*store.Node
}

// ListenerChange is the plan of change-listeners for a cluster.
type ListenerChange struct {
	Phases []ListenerPhase
	// To and Security are the listeners and security that the cluster ends with.
	To       Listeners
	Security Security
	// Registration describes the listener Brokerium connects to in the end.
	Registration string
	// Controller is the new controller listener; empty when it stays.
	Controller string
	// Leaving are the client listeners that the last phase removes.
	Leaving []string
	// Added, Changed and Removed are the PLAIN users that change.
	Added, Changed, Removed []string
	Warnings                []string
}

// listenerState is a state that change-listeners moves a cluster through.
type listenerState struct {
	phase     string
	listeners Listeners
	security  Security
	// passwords stand for the passwords of the users, so that renderings with new passwords differ.
	passwords map[string]string
}

// listenerPlan are the states of change-listeners after the current listeners of a cluster.
type listenerPlan struct {
	states []listenerState
	// moves is set when the controller listener moves.
	moves                   bool
	leaving                 []string
	added, changed, removed []string
}

func passwordsOf(users []string, pending map[string]bool) map[string]string {
	out := map[string]string{}
	for _, u := range users {
		out[u] = "current"
		if pending[u] {
			out[u] = "uploaded"
		}
	}
	return out
}

// sameListener reports whether two listeners are rendered alike.
func sameListener(a, b Listener) bool {
	return a.Name == b.Name && a.Port == b.Port && a.Protocol == b.Protocol && slices.Equal(a.Mechanisms, b.Mechanisms) &&
		a.clientAuth() == b.clientAuth()
}

// clientAuthRank orders client authentication from the most to the least permissive.
func clientAuthRank(l Listener) int {
	return slices.Index([]string{ClientAuthNone, ClientAuthRequested, ClientAuthRequired}, l.clientAuth())
}

// widen is a listener that clients of both old and new can use: the mechanisms of both and the more
// permissive client authentication.
func widen(old, next Listener) Listener {
	out := next
	out.Mechanisms = union(old.Mechanisms, next.Mechanisms)
	if clientAuthRank(old) < clientAuthRank(next) {
		out.ClientAuth = old.ClientAuth
	}
	return out
}

// mergeClients are the client listeners of the first phase: the current ones, widened where the
// new listeners keep them, followed by the new ones. leaving are those that the new ones drop.
func mergeClients(cur, next []Listener) (out []Listener, leaving []string, err error) {
	wanted := map[string]Listener{}
	for _, l := range next {
		wanted[l.Name] = l
	}
	have := map[string]bool{}
	for _, l := range cur {
		have[l.Name] = true
		w, ok := wanted[l.Name]
		if !ok {
			out, leaving = append(out, l), append(leaving, l.Name)
			continue
		}
		if w.Port != l.Port || w.Protocol != l.Protocol {
			return nil, nil, fmt.Errorf("listeners: %s changes its port or protocol; add the new listener under another name and port and "+
				"leave %s out: change-listeners keeps it until its clients have moved and removes it then", l.Name, l.Name)
		}
		out = append(out, widen(l, w))
	}
	for _, l := range next {
		if !have[l.Name] {
			out = append(out, l)
		}
	}
	return out, leaving, nil
}

// checkUnion checks that the listeners of a state can exist next to each other on the nodes.
func checkUnion(ls Listeners, leaving []string) error {
	ports := map[int]string{}
	for _, l := range append(slices.Clone(ls.Clients), ls.controllers()...) {
		if other, ok := ports[l.Port]; ok {
			kept := other
			if !slices.Contains(leaving, kept) && slices.Contains(leaving, l.Name) {
				kept = l.Name
			}
			return fmt.Errorf("listeners: %s and %s would both listen on port %d while change-listeners keeps %s for its clients; "+
				"give the new listener another port", other, l.Name, l.Port, kept)
		}
		ports[l.Port] = l.Name
	}
	return nil
}

// checkStep checks that nodes with listeners a and nodes with listeners b reach each other, as they
// must while the nodes restart one at a time.
func checkStep(a, b Listeners) error {
	for _, pair := range [][2]Listeners{{a, b}, {b, a}} {
		from, to := pair[0], pair[1]
		ib := from.interBroker()
		l, ok := to.client(ib.Name)
		if !ok || l.Protocol != ib.Protocol || (ib.sasl() && !slices.Contains(l.Mechanisms, ib.mechanism())) {
			what := ib.Name
			if ib.sasl() {
				what += " with " + ib.mechanism()
			}
			return fmt.Errorf("listeners: brokers log in to each other on %s, which some brokers would not offer while they "+
				"restart one by one; keep the mechanisms of the inter-broker listener, or make another listener the inter-broker listener", what)
		}
		if !slices.ContainsFunc(to.controllers(), func(c Listener) bool {
			return c.Name == from.Controller.Name && c.Port == from.Controller.Port && c.Protocol == from.Controller.Protocol
		}) {
			return fmt.Errorf("listeners: nodes connect to the controllers on %s, which some controllers would not offer while they "+
				"restart one by one", from.Controller.Name)
		}
	}
	return nil
}

// planListenerStates plans the states from the current listeners cur of a cluster to the listeners
// to: add the new listeners next to the old ones; switch the inter-broker and the controller
// listener; switch the connection of Brokerium when register is set; remove the old listeners.
// pending are the users with uploaded passwords.
func planListenerStates(cur Listeners, curSec Security, to Listeners, toSec Security, pending map[string]bool,
	register bool) (listenerPlan, error) {
	var plan listenerPlan
	canCur, canTo := curSec.Certificates != CertificatesNodes, toSec.Certificates != CertificatesNodes
	var second *Listener
	if t := cur.Transition; t != nil {
		second = t.Controller
		if t.Partial {
			plan.states = append(plan.states, listenerState{phase: PhaseResume, listeners: cur, security: curSec,
				passwords: passwordsOf(curSec.Users, nil)})
		}
	}
	clients, leaving, err := mergeClients(cur.Clients, to.Clients)
	if err != nil {
		return plan, err
	}
	plan.leaving = leaving
	changes := fmt.Errorf("listeners.controller: %s changes; a new controller listener needs a name and a port of its own, "+
		"because the controllers listen on the old one until the nodes have switched", to.Controller.Name)
	other := second
	switch {
	case to.Controller.Name == cur.Controller.Name:
		if !sameListener(to.Controller, cur.Controller) {
			return plan, changes
		}
	case second != nil && to.Controller.Name == second.Name:
		if !sameListener(to.Controller, *second) {
			return plan, changes
		}
		plan.moves = true
	case second != nil:
		return plan, fmt.Errorf("listeners.controller: the controllers listen on %s and %s already; move to one of them first",
			cur.Controller.Name, second.Name)
	default:
		next := to.Controller
		other, plan.moves = &next, true
	}
	for _, u := range toSec.Users {
		switch {
		case !slices.Contains(curSec.Users, u):
			plan.added = append(plan.added, u)
		case pending[u]:
			plan.changed = append(plan.changed, u)
		}
	}
	for _, u := range curSec.Users {
		if !slices.Contains(toSec.Users, u) {
			plan.removed = append(plan.removed, u)
		}
	}
	passwords := passwordsOf(toSec.Users, pending)
	sec := Security{Certificates: toSec.Certificates, AllowEveryoneIfNoACL: curSec.AllowEveryoneIfNoACL || toSec.AllowEveryoneIfNoACL,
		Users: toSec.Users}
	curReg, _ := cur.registration(canCur)
	reg, _ := to.registration(canTo)
	tr := Transition{Phase: PhaseAdd, Leaving: leaving, Controller: other, Registration: curReg.Name,
		SuperUsers: union(cur.superUsers(canCur), to.superUsers(canTo))}
	add := Listeners{Clients: clients, InterBroker: cur.InterBroker, Controller: cur.Controller, Bind: to.Bind, Transition: &tr}
	if err := checkUnion(add, leaving); err != nil {
		return plan, err
	}
	plan.states = append(plan.states, listenerState{phase: PhaseAdd, listeners: add, security: sec, passwords: passwords})
	last := add
	if cur.InterBroker != to.InterBroker || cur.Controller.Name != to.Controller.Name {
		sw := withPhase(last, PhaseSwitch)
		sw.InterBroker = to.InterBroker
		if sw.Controller.Name != to.Controller.Name {
			old := sw.Controller
			sw.Controller, sw.Transition.Controller = *sw.Transition.Controller, &old
		}
		plan.states = append(plan.states, listenerState{phase: PhaseSwitch, listeners: sw, security: sec, passwords: passwords})
		last = sw
	}
	if register {
		rg := withPhase(last, PhaseRegister)
		rg.Transition.Registration = reg.Name
		plan.states = append(plan.states, listenerState{phase: PhaseRegister, listeners: rg, security: sec, passwords: passwords})
	}
	final := to
	final.Transition = &Transition{Phase: PhaseRemove}
	plan.states = append(plan.states, listenerState{phase: PhaseRemove, listeners: final, security: toSec, passwords: passwords})
	prev := cur
	for _, st := range plan.states {
		if err := checkStep(prev, st.listeners); err != nil {
			return plan, err
		}
		prev = st.listeners
	}
	return plan, nil
}

// withPhase copies listeners in a transition for the next phase.
func withPhase(ls Listeners, phase string) Listeners {
	t := *ls.Transition
	t.Phase = phase
	ls.Clients = slices.Clone(ls.Clients)
	ls.Transition = &t
	return ls
}

// offersPlain reports whether a client listener checks PLAIN passwords.
func (ls Listeners) offersPlain() bool {
	return slices.ContainsFunc(ls.Clients, func(l Listener) bool { return l.sasl() && slices.Contains(l.Mechanisms, MechanismPlain) })
}

// listenerNodes returns the nodes of a cluster whose server.properties Brokerium renders, refusing
// clusters with nodes it does not render.
func listenerNodes(list []*store.Node, brokers []kafka.Broker) ([]*store.Node, error) {
	mn := classify(list)
	var out []*store.Node
	for _, n := range mn.nodes {
		if n.KafkaNodeID == nil || n.Role == "" {
			continue
		}
		if adopted(n) {
			return nil, fmt.Errorf("%s keeps the server.properties of its operator (adopted node), so Brokerium cannot change its listeners", n.Name)
		}
		out = append(out, n)
	}
	for _, b := range brokers {
		if !slices.ContainsFunc(mn.brokers, func(n *store.Node) bool { return *n.KafkaNodeID == b.ID }) {
			return nil, fmt.Errorf("broker %d does not run on a node of Brokerium, so Brokerium cannot change its listeners", b.ID)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("the cluster has no nodes yet")
	}
	return out, nil
}

// renderState renders the server.properties of node n in a state, with stand-ins for what does not
// change between states, such as directories and secrets.
func renderState(c *store.Cluster, n *store.Node, st listenerState) (props, secret map[string]string) {
	docker := c.Provider == store.ProviderDocker
	s := settingsOf(c)
	s.Listeners, s.Security = &st.listeners, &st.security
	var rs *renderSecurity
	if st.listeners.usesTLS() || st.listeners.usesSASL() {
		rs = &renderSecurity{tlsDir: tlsDir, adminPassword: "admin", brokerPassword: "broker", users: maps.Clone(st.passwords),
			nodePrincipals: []string{"User:node"}, adminPrincipal: "User:admin"}
	}
	bind := ""
	if !docker {
		bind = st.listeners.Bind[n.ID]
	}
	return renderServer(nodeRender{settings: s, docker: docker, role: n.Role, host: hostOf(docker, n), bind: bind,
		dirs: nodeDirs{data: []string{defaultDataDir}}, id: *n.KafkaNodeID, quorumKind: s.Quorum,
		quorum: fmt.Sprint(controllerPortOf(s, docker)), security: rs})
}

// changedNodes returns the nodes whose server.properties differ between two states.
func changedNodes(c *store.Cluster, nodes []*store.Node, from, to listenerState) []*store.Node {
	var out []*store.Node
	for _, n := range nodes {
		fp, fs := renderState(c, n, from)
		tp, ts := renderState(c, n, to)
		if !maps.Equal(fp, tp) || !maps.Equal(fs, ts) {
			out = append(out, n)
		}
	}
	return out
}

// PlanListenerChange plans change-listeners: moving a running cluster whose nodes Brokerium runs
// to the listeners to and the security sec in phases, each followed by a rolling restart of the
// nodes whose server.properties change (ADR 0026). It refuses what the nodes cannot do while they
// run.
func (m *Manager) PlanListenerChange(ctx context.Context, p *ops.Planner, to Listeners, sec Security) (*ListenerChange, error) {
	c := p.Cluster
	docker := c.Provider == store.ProviderDocker
	if !docker && c.Provider != store.ProviderAgent {
		return nil, errors.New("the nodes of this cluster are not run by Brokerium, so it cannot change their listeners")
	}
	if p.View.Snapshot == nil {
		return nil, errors.New("the cluster is unreachable")
	}
	list, err := m.Store.ListNodes(ctx, c.ID)
	if err != nil {
		return nil, err
	}
	nodes, err := listenerNodes(list, p.View.Snapshot.Brokers)
	if err != nil {
		return nil, err
	}
	s := settingsOf(c)
	cur, curSec := listenersOf(s, docker), securityOf(s)
	if to.Transition != nil {
		return nil, errors.New("listeners.transition: change-listeners sets it while it moves a cluster")
	}
	if to.Controller.Name == "" {
		to.Controller.Name = ControllerListener
	}
	if sec.Certificates == "" {
		sec.Certificates = CertificatesBrokerium
	}
	if err := ValidateListeners(to, docker); err != nil {
		return nil, err
	}
	if err := validateSecurity(to, sec, docker); err != nil {
		return nil, err
	}
	if docker {
		if err := checkPublishedPorts(to, s.PortBase); err != nil {
			return nil, err
		}
	}
	if cur.usesTLS() && sec.Certificates != curSec.Certificates {
		return nil, fmt.Errorf("security.certificates: the certificates of the TLS listeners come from %s while the cluster has TLS listeners",
			curSec.Certificates)
	}
	mat, err := m.LoadSecurity(ctx, c.ID)
	if err != nil {
		return nil, err
	}
	pending := map[string]bool{}
	for u := range mat.Secrets.PendingUsers {
		pending[u] = true
	}
	for _, u := range sec.Users {
		if _, ok := mat.Secrets.Users[u]; !ok && !pending[u] {
			return nil, fmt.Errorf("security.users: upload the password of %s first", u)
		}
	}
	mn := classify(list)
	register, err := m.connectionMoves(c, mn, to, sec)
	if err != nil {
		return nil, err
	}
	plan, err := planListenerStates(cur, curSec, to, sec, pending, register)
	if err != nil {
		return nil, err
	}
	if len(plan.added) > 0 && !to.offersPlain() {
		return nil, fmt.Errorf("security.users: on a running cluster these are the PLAIN users, and no client listener offers PLAIN for %s; "+
			"add SCRAM users in the Security tab", strings.Join(plan.added, ", "))
	}
	if plan.moves {
		if err := checkControllerMove(p, docker && !m.Cfg.ServerInContainer, s, mn); err != nil {
			return nil, err
		}
	}
	if err := m.checkListenerNodes(ctx, c, to, sec, plan, nodes); err != nil {
		return nil, err
	}
	return m.listenerChange(c, nodes, cur, curSec, to, sec, plan)
}

// connectionMoves reports whether the connection of Brokerium to cluster c differs from the one on
// listeners to: another registration listener, protocol, mechanism or client certificate, or other
// controller addresses or security.
func (m *Manager) connectionMoves(c *store.Cluster, mn managed, to Listeners, sec Security) (bool, error) {
	canIssue := sec.Certificates != CertificatesNodes
	reg, _ := to.registration(canIssue)
	if RegistrationListener(c) != reg.Name || cmp.Or(c.Security.Protocol, kafka.ProtocolPlaintext) != reg.Protocol ||
		c.Security.SASLMechanism != reg.mechanism() {
		return true, nil
	}
	var secrets store.Secrets
	if len(c.SecretsSealed) > 0 {
		if err := m.Box.OpenJSON(c.SecretsSealed, &secrets); err != nil {
			return false, fmt.Errorf("the credentials of the cluster: %w", err)
		}
	}
	if (secrets.TLSClientCertPEM != "") != to.adminCertificate(canIssue) {
		return true, nil
	}
	docker := c.Provider == store.ProviderDocker
	s := settingsOf(c)
	next := s
	next.Listeners = &to
	var want []string
	for _, n := range mn.controllers {
		if n.KafkaNodeID != nil {
			want = append(want, m.controllerAddress(next, docker, n.Role, hostOf(docker, n), *n.KafkaNodeID))
		}
	}
	if !slices.Equal(want, s.ControllerBootstrapServers) {
		return true, nil
	}
	var cs *ControllerSecurity
	if ctl := to.Controller; ctl.Protocol != reg.Protocol || (ctl.sasl() && reg.mechanism() != MechanismPlain) {
		cs = &ControllerSecurity{Protocol: ctl.Protocol}
		if ctl.sasl() {
			cs.SASLMechanism = MechanismPlain
		}
	}
	return (cs == nil) != (s.ControllerSecurity == nil) || (cs != nil && *cs != *s.ControllerSecurity), nil
}

// checkControllerMove refuses to move the controller listener where the quorum or Brokerium
// cannot follow; published tells that Brokerium reaches the controllers through the ports that
// Docker nodes publish on localhost.
func checkControllerMove(p *ops.Planner, published bool, s Settings, mn managed) error {
	switch {
	case published:
		return errors.New("listeners.controller: the nodes of Docker clusters publish the controller listener on localhost at the port " +
			"they were created with, which Brokerium reaches them on from outside the lab network, so it stays; create the cluster " +
			"with the controller listener you want")
	case s.Quorum == "static":
		return errors.New("listeners.controller: the voters of a static quorum and their addresses are fixed in controller.quorum.voters " +
			"of every node; migrate the quorum to a dynamic one first (Migrate to dynamic quorum), then move the controller listener")
	}
	if older := olderNodes(p, mn, MinControllerMoveVersion); len(older) > 0 {
		return fmt.Errorf("listeners.controller: moving the controller listener needs Kafka 4.1 or later, but %s: on Kafka 3.9 and 4.0 "+
			"the voters do not all announce a new listener to the quorum (UpdateRaftVoter, KIP-853), and the quorum loses its leader "+
			"when the nodes switch to it; upgrade the cluster first", strings.Join(older, ", "))
	}
	return nil
}

// checkListenerNodes checks the nodes of a cluster against the states of a change: their agents
// write certificates and secrets, they report the addresses to bind to, and the operator uploaded
// what the certificates come from.
func (m *Manager) checkListenerNodes(ctx context.Context, c *store.Cluster, to Listeners, sec Security, plan listenerPlan,
	nodes []*store.Node) error {
	tls := slices.ContainsFunc(plan.states, func(st listenerState) bool { return st.listeners.usesTLS() })
	sasl := slices.ContainsFunc(plan.states, func(st listenerState) bool { return st.listeners.usesSASL() })
	ids := map[string]*store.Node{}
	for _, n := range nodes {
		ids[n.ID] = n
		if tls {
			if err := RequireCapability(n, agentcaps.SealedFiles); err != nil {
				return err
			}
		}
		if sasl {
			if err := RequireCapability(n, agentcaps.SealedConfig); err != nil {
				return err
			}
		}
	}
	for id, addr := range to.Bind {
		n, ok := ids[id]
		if !ok {
			return fmt.Errorf("listeners.bind: %s is not a node of the cluster", id)
		}
		if !slices.Contains(hostAddresses(n), addr) {
			return fmt.Errorf("listeners.bind: the agent of %s does not report the address %s; it reports %s", n.Name, addr,
				strings.Join(cmpOr(hostAddresses(n), []string{"none"}), ", "))
		}
	}
	if !to.usesTLS() || sec.Certificates == CertificatesBrokerium {
		return nil
	}
	up, err := m.uploaded(ctx, c.ID)
	if err != nil {
		return err
	}
	members := make([]member, 0, len(nodes))
	for _, n := range nodes {
		members = append(members, member{name: n.Name, node: n})
	}
	return checkMaterial(to, Security{Certificates: sec.Certificates}, up, members)
}

// listenerChange turns the states of a plan into phases with the nodes they restart and explains
// the change.
func (m *Manager) listenerChange(c *store.Cluster, nodes []*store.Node, cur Listeners, curSec Security, to Listeners, sec Security,
	plan listenerPlan) (*ListenerChange, error) {
	canIssue := sec.Certificates != CertificatesNodes
	reg, _ := to.registration(canIssue)
	out := &ListenerChange{To: to, Security: sec, Registration: describeListener(reg), Leaving: plan.leaving, Added: plan.added,
		Changed: plan.changed, Removed: plan.removed}
	if plan.moves {
		out.Controller = to.Controller.Name
	}
	prev := listenerState{listeners: cur, security: curSec, passwords: passwordsOf(curSec.Users, nil)}
	restarts := 0
	for _, st := range plan.states {
		ph := ListenerPhase{Phase: st.phase, Listeners: st.listeners, Security: st.security}
		if st.phase == PhaseResume {
			ph.Restart = nodes
		} else {
			ph.Restart = changedNodes(c, nodes, prev, st)
		}
		prev = st
		if st.phase == PhaseAdd && len(ph.Restart) == 0 && len(plan.added)+len(plan.changed)+len(plan.removed) == 0 {
			continue
		}
		restarts += len(ph.Restart)
		out.Phases = append(out.Phases, ph)
	}
	if restarts == 0 && len(out.Phases) == 1 && cur.Transition == nil {
		return nil, errors.New("nothing to change: the cluster has these listeners and users already")
	}
	out.Warnings = listenerChangeWarnings(cur, curSec, to, sec, plan, c.Provider == store.ProviderDocker)
	return out, nil
}

// listenerChangeWarnings explain what the operator and the clients of a cluster do during a change.
func listenerChangeWarnings(cur Listeners, curSec Security, to Listeners, sec Security, plan listenerPlan, docker bool) []string {
	var out []string
	if len(plan.leaving) > 0 {
		out = append(out, fmt.Sprintf("clients outside Brokerium move to the new listeners between the first and the last phase: "+
			"%s stay until the last phase removes them", strings.Join(plan.leaving, ", ")))
	}
	canIssue, curIssue := sec.Certificates != CertificatesNodes, curSec.Certificates != CertificatesNodes
	if slices.Contains(cur.superUsers(curIssue), superAnonymous) && !slices.Contains(to.superUsers(canIssue), superAnonymous) {
		out = append(out, "User:ANONYMOUS stays a super user until the last phase, so that clients without authentication keep working "+
			"until they have moved; after it, clients authenticate and need ACLs")
	}
	if len(plan.changed) > 0 {
		out = append(out, fmt.Sprintf("%s log in with their new passwords on the brokers that have restarted and with the old ones "+
			"on the others, until every broker has restarted", strings.Join(plan.changed, ", ")))
	}
	if len(to.scramMechanisms()) > 0 {
		out = append(out, "Brokerium creates SCRAM credentials for itself and the brokers; add the SCRAM users of clients in the Security tab")
	}
	if plan.moves {
		out = append(out, fmt.Sprintf("the voters announce %s to the quorum when they restart (UpdateRaftVoter, KIP-853); the nodes switch "+
			"to it only after every voter has", to.Controller.Name))
	}
	if docker && !sameListener(cur.published(curIssue), to.published(canIssue)) {
		out = append(out, "Docker nodes publish the listener Brokerium connects to as EXTERNAL on localhost: it gets the security of the "+
			"new listener when Brokerium switches, and Brokerium reaches each broker again once it has restarted")
	}
	return append(out, securityWarnings(to, sec)...)
}
