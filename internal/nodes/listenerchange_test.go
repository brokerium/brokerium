// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"slices"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/store"
)

// secureTarget is where a PLAINTEXT Docker cluster moves to: SASL_SSL with SCRAM for clients and
// TLS with client certificates between the brokers.
func secureTarget() Listeners {
	return Listeners{
		Clients: []Listener{
			{Name: "CLIENT", Port: 9094, Protocol: "SASL_SSL", Mechanisms: []string{MechanismScramSHA512}},
			{Name: "BROKERS", Port: 9095, Protocol: "SSL", ClientAuth: ClientAuthRequired},
		},
		InterBroker: "BROKERS",
		Controller:  Listener{Name: ControllerListener, Port: 9093, Protocol: "PLAINTEXT"},
	}
}

func phasesOf(plan listenerPlan) []string {
	var out []string
	for _, st := range plan.states {
		out = append(out, st.phase)
	}
	return out
}

func TestListenerChangePhases(t *testing.T) {
	t.Parallel()
	brokerium := Security{Certificates: CertificatesBrokerium}
	plain := DefaultListeners(true)
	withPlain := func(ls Listeners) Listeners {
		ls.Clients = append([]Listener{{Name: "INTERNAL", Port: 9092, Protocol: "PLAINTEXT"}}, ls.Clients...)
		return ls
	}
	tlsController := secureTarget()
	tlsController.Controller = Listener{Name: "CONTROLLER_TLS", Port: 9096, Protocol: "SSL", ClientAuth: ClientAuthRequired}
	tests := []struct {
		name     string
		cur, to  Listeners
		register bool
		want     []string
		check    func(t *testing.T, plan listenerPlan)
	}{
		{name: "PLAINTEXT to SASL_SSL with TLS between brokers", cur: plain, to: secureTarget(), register: true,
			want: []string{PhaseAdd, PhaseSwitch, PhaseRegister, PhaseRemove},
			check: func(t *testing.T, plan listenerPlan) {
				add := plan.states[0].listeners
				if got := []string{add.Clients[0].Name, add.Clients[1].Name, add.Clients[2].Name}; !slices.Equal(got, []string{"INTERNAL", "CLIENT", "BROKERS"}) {
					t.Errorf("first phase listeners %v", got)
				}
				if add.InterBroker != "INTERNAL" || add.Transition.Registration != "INTERNAL" || !slices.Equal(add.Transition.Leaving, []string{"INTERNAL"}) {
					t.Errorf("first phase %+v %+v", add.InterBroker, add.Transition)
				}
				if !slices.Equal(add.Transition.SuperUsers, []string{superAnonymous, superAdmin, superNodeCertificates}) {
					t.Errorf("super users %v keep the principals of before and after", add.Transition.SuperUsers)
				}
				if sw := plan.states[1].listeners; sw.InterBroker != "BROKERS" || sw.Transition.Registration != "INTERNAL" {
					t.Errorf("switch %s, registration %s", sw.InterBroker, sw.Transition.Registration)
				}
				if rg := plan.states[2].listeners; rg.Transition.Registration != "CLIENT" || len(rg.Clients) != 3 {
					t.Errorf("register %+v", rg.Transition)
				}
				if final := plan.states[3].listeners; len(final.Clients) != 2 || final.Transition.Phase != PhaseRemove || final.Transition.Controller != nil {
					t.Errorf("remove %+v", final)
				}
				if !slices.Equal(plan.leaving, []string{"INTERNAL"}) || plan.moves {
					t.Errorf("leaving %v, moves %v", plan.leaving, plan.moves)
				}
			}},
		{name: "a new listener next to the old one", cur: plain, to: withPlain(Listeners{Clients: []Listener{secureTarget().Clients[0]},
			InterBroker: "INTERNAL", Controller: plain.Controller}), register: true,
			want: []string{PhaseAdd, PhaseRegister, PhaseRemove}},
		{name: "only removing a listener", cur: withPlain(secureTarget()), to: secureTarget(),
			want: []string{PhaseAdd, PhaseRemove},
			check: func(t *testing.T, plan listenerPlan) {
				if len(plan.states[0].listeners.Clients) != 3 || len(plan.states[1].listeners.Clients) != 2 {
					t.Error("the old listener stays until the last phase")
				}
			}},
		{name: "mechanisms widen first and narrow last", cur: withPlain(Listeners{Clients: []Listener{{Name: "CLIENT", Port: 9094,
			Protocol: "SASL_SSL", Mechanisms: []string{MechanismPlain}}}, InterBroker: "INTERNAL", Controller: plain.Controller}),
			to: withPlain(Listeners{Clients: []Listener{{Name: "CLIENT", Port: 9094, Protocol: "SASL_SSL", Mechanisms: []string{MechanismScramSHA512},
				ClientAuth: ClientAuthRequired}}, InterBroker: "INTERNAL", Controller: plain.Controller}),
			want: []string{PhaseAdd, PhaseRemove},
			check: func(t *testing.T, plan listenerPlan) {
				first, last := plan.states[0].listeners.Clients[1], plan.states[1].listeners.Clients[1]
				if !slices.Equal(first.Mechanisms, []string{MechanismPlain, MechanismScramSHA512}) || first.clientAuth() != ClientAuthNone {
					t.Errorf("first phase %+v", first)
				}
				if !slices.Equal(last.Mechanisms, []string{MechanismScramSHA512}) || last.clientAuth() != ClientAuthRequired {
					t.Errorf("last phase %+v", last)
				}
			}},
		{name: "controller listener moves", cur: withPlain(secureTarget()), to: tlsController, register: true,
			want: []string{PhaseAdd, PhaseSwitch, PhaseRegister, PhaseRemove},
			check: func(t *testing.T, plan listenerPlan) {
				add, sw := plan.states[0].listeners, plan.states[1].listeners
				if add.Controller.Name != ControllerListener || add.Transition.Controller.Name != "CONTROLLER_TLS" {
					t.Errorf("first phase controllers %s, %+v", add.Controller.Name, add.Transition.Controller)
				}
				if sw.Controller.Name != "CONTROLLER_TLS" || sw.Transition.Controller.Name != ControllerListener {
					t.Errorf("switch controllers %s, %+v", sw.Controller.Name, sw.Transition.Controller)
				}
				if !plan.moves || plan.states[3].listeners.Transition.Controller != nil {
					t.Error("the old controller listener goes in the last phase")
				}
			}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			plan, err := planListenerStates(tt.cur, brokerium, tt.to, brokerium, nil, tt.register)
			if err != nil {
				t.Fatal(err)
			}
			if got := phasesOf(plan); !slices.Equal(got, tt.want) {
				t.Fatalf("phases %v, want %v", got, tt.want)
			}
			if tt.check != nil {
				tt.check(t, plan)
			}
		})
	}
}

func TestListenerChangeWidensFirst(t *testing.T) {
	t.Parallel()
	cur := Listener{Name: "CLIENT", Port: 9092, Protocol: "SASL_SSL", Mechanisms: []string{MechanismPlain}}
	next := Listener{Name: "CLIENT", Port: 9092, Protocol: "SASL_SSL", Mechanisms: []string{MechanismScramSHA512}, ClientAuth: ClientAuthRequired}
	w := widen(cur, next)
	if !slices.Equal(w.Mechanisms, []string{MechanismPlain, MechanismScramSHA512}) || w.clientAuth() != ClientAuthNone {
		t.Errorf("widened %+v", w)
	}
	if w := widen(next, cur); w.clientAuth() != ClientAuthNone {
		t.Errorf("loosening client authentication applies at once: %+v", w)
	}
}

func TestListenerChangeUsers(t *testing.T) {
	t.Parallel()
	ls := Listeners{Clients: []Listener{{Name: "CLIENT", Port: 9092, Protocol: "SASL_SSL", Mechanisms: []string{MechanismPlain}}},
		InterBroker: "CLIENT", Controller: DefaultListeners(false).Controller}
	cur := Security{Certificates: CertificatesBrokerium, Users: []string{"alice", "bob"}}
	to := Security{Certificates: CertificatesBrokerium, Users: []string{"alice", "carol"}}
	plan, err := planListenerStates(ls, cur, ls, to, map[string]bool{"alice": true, "carol": true}, false)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(plan.added, []string{"carol"}) || !slices.Equal(plan.changed, []string{"alice"}) || !slices.Equal(plan.removed, []string{"bob"}) {
		t.Errorf("added %v, changed %v, removed %v", plan.added, plan.changed, plan.removed)
	}
	if got := phasesOf(plan); !slices.Equal(got, []string{PhaseAdd, PhaseRemove}) {
		t.Errorf("phases %v", got)
	}
	if p := plan.states[0].passwords; p["alice"] == passwordsOf(cur.Users, nil)["alice"] || p["carol"] == "" {
		t.Errorf("new passwords render differently: %v", p)
	}
}

func TestListenerChangeRefusals(t *testing.T) {
	t.Parallel()
	brokerium := Security{Certificates: CertificatesBrokerium}
	plain := DefaultListeners(false)
	moved := func(f func(*Listeners)) Listeners {
		ls := secureTarget()
		ls.Clients = append(ls.Clients, Listener{Name: "PLAINTEXT", Port: 9092, Protocol: "PLAINTEXT"})
		f(&ls)
		return ls
	}
	inTransition := secureTarget()
	inTransition.Transition = &Transition{Phase: PhaseAdd, Controller: &Listener{Name: "CONTROLLER_TLS", Port: 9096, Protocol: "SSL",
		ClientAuth: ClientAuthRequired}}
	scram256 := Listeners{Clients: []Listener{{Name: "CLIENT", Port: 9092, Protocol: "SASL_SSL", Mechanisms: []string{MechanismScramSHA256}}},
		InterBroker: "CLIENT", Controller: plain.Controller}
	scram512 := scram256
	scram512.Clients = []Listener{{Name: "CLIENT", Port: 9092, Protocol: "SASL_SSL", Mechanisms: []string{MechanismScramSHA512}}}
	tests := []struct {
		name    string
		cur, to Listeners
		want    string
	}{
		{"a listener changes its port in place", plain, moved(func(ls *Listeners) { ls.Clients[2].Port = 9097 }), "changes its port or protocol"},
		{"a listener changes its protocol in place", plain, moved(func(ls *Listeners) { ls.Clients[2].Protocol = "SSL" }), "changes its port or protocol"},
		{"the controller listener changes in place", plain, moved(func(ls *Listeners) { ls.Controller.Protocol = "SASL_PLAINTEXT" }),
			"needs a name and a port of its own"},
		{"a new listener on the port of a leaving one", plain, moved(func(ls *Listeners) {
			ls.Clients = ls.Clients[:2]
			ls.Clients[0].Port = 9092
		}), "would both listen on port 9092"},
		{"a third controller listener", inTransition, moved(func(ls *Listeners) {
			ls.Controller = Listener{Name: "CONTROLLER_SASL", Port: 9098, Protocol: "SASL_PLAINTEXT", Mechanisms: []string{MechanismPlain}}
		}), "move to one of them first"},
		{"the brokers' mechanism changes before every broker offers it", scram256, scram512, "brokers log in to each other on CLIENT with SCRAM-SHA-512"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := planListenerStates(tt.cur, brokerium, tt.to, brokerium, nil, false)
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %v, want %q", err, tt.want)
			}
		})
	}
}

func TestControllerMoveNeeds(t *testing.T) {
	t.Parallel()
	c := agentCluster()
	tests := []struct {
		name     string
		docker   bool
		quorum   string
		versions []string
		want     string
	}{
		{"dynamic quorum on Kafka 4.1", false, "dynamic", []string{"4.1.2", "4.4.0"}, ""},
		{"Docker clusters", true, "dynamic", []string{"4.4.0"}, "publish the controller listener"},
		{"static quorums", false, "static", []string{"4.4.0"}, "migrate the quorum to a dynamic one first"},
		{"Kafka 4.0 brokers", false, "dynamic", []string{"4.0.2", "4.4.0"}, "needs Kafka 4.1 or later, but broker 101 runs 4.0.2"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			snap := &kafka.Snapshot{Mode: kafka.ModeKRaft}
			for i, v := range tt.versions {
				snap.Brokers = append(snap.Brokers, kafka.Broker{ID: int32(101 + i), Version: v, Alive: true})
			}
			s := settingsOf(c)
			s.Quorum = tt.quorum
			err := checkControllerMove(plannerFor(c, snap), tt.docker, s, managed{})
			if tt.want == "" && err != nil || tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)) {
				t.Errorf("error %v, want %q", err, tt.want)
			}
		})
	}
}

// TestRenderListenerTransition pins the server.properties of nodes between phases: the second
// controller listener on controllers and combined nodes, the controller listener the nodes connect
// to first, and the super users of before and after.
func TestRenderListenerTransition(t *testing.T) {
	t.Parallel()
	ls := secureListeners()
	next := Listener{Name: "CONTROLLER_TLS", Port: 9096, Protocol: "SSL", ClientAuth: ClientAuthRequired}
	ls.Transition = &Transition{Phase: PhaseAdd, Controller: &next, Registration: "CLIENT",
		SuperUsers: []string{superAnonymous, superAdmin, superBroker, superNodeCertificates}}
	s := Settings{KafkaVersion: "4.4.0", Listeners: &ls, Security: &Security{Certificates: CertificatesBrokerium}}
	render := func(role string, id int32) (map[string]string, map[string]string) {
		return renderServer(nodeRender{settings: s, role: role, host: "n1.example.com", bind: "10.0.0.7",
			dirs: nodeDirs{data: []string{defaultDataDir}}, id: id, quorumKind: "dynamic", quorum: "n1.example.com:9095", security: testMaterial()})
	}
	ctl, ctlSecret := render(RoleController, 1)
	for k, want := range map[string]string{
		"controller.listener.names":                          "CONTROLLER,CONTROLLER_TLS",
		"listeners":                                          "CONTROLLER://10.0.0.7:9095,CONTROLLER_TLS://10.0.0.7:9096",
		"advertised.listeners":                               "CONTROLLER://n1.example.com:9095,CONTROLLER_TLS://n1.example.com:9096",
		"listener.security.protocol.map":                     "CONTROLLER:SASL_SSL,CONTROLLER_TLS:SSL",
		"listener.name.controller_tls.ssl.client.auth":       "required",
		"sasl.mechanism.controller.protocol":                 "PLAIN",
		"super.users":                                        "User:ANONYMOUS;User:brokerium-admin;User:brokerium-broker;User:CN=kafka-node,OU=orders,O=Brokerium",
		"listener.name.controller_tls.ssl.keystore.location": "/var/lib/brokerium-agent/kafka/tls/node.pem",
	} {
		if ctl[k] != want {
			t.Errorf("controller %s = %q, want %q", k, ctl[k], want)
		}
	}
	if jaas := ctlSecret["listener.name.controller.plain.sasl.jaas.config"]; strings.Contains(jaas, "alice") || !strings.Contains(jaas, `username="brokerium-broker"`) {
		t.Errorf("controller listeners check the nodes and Brokerium only: %s", jaas)
	}
	combined, _ := render(RoleCombined, 2)
	if got := combined["listeners"]; !strings.HasSuffix(got, ",CONTROLLER://10.0.0.7:9095,CONTROLLER_TLS://10.0.0.7:9096") {
		t.Errorf("combined listeners %s", got)
	}
	broker, _ := render(RoleBroker, 101)
	if broker["controller.listener.names"] != "CONTROLLER,CONTROLLER_TLS" || strings.Contains(broker["listeners"], "CONTROLLER") ||
		!strings.HasPrefix(broker["listener.security.protocol.map"], "CONTROLLER:SASL_SSL,CONTROLLER_TLS:SSL,") {
		t.Errorf("broker %s / %s / %s", broker["controller.listener.names"], broker["listeners"], broker["listener.security.protocol.map"])
	}
	old := secureListeners().Controller
	ls.Controller, ls.Transition.Controller = next, &old
	if got, _ := render(RoleController, 1); got["controller.listener.names"] != "CONTROLLER_TLS,CONTROLLER" || controllerPortOf(s, false) != 9096 {
		t.Errorf("after the switch the nodes connect to %s first on port %d", got["controller.listener.names"], controllerPortOf(s, false))
	}
}

// TestDockerRegistrationFollowsThePin checks that Docker nodes publish the listener Brokerium is
// registered on during a change, not the best one.
func TestDockerRegistrationFollowsThePin(t *testing.T) {
	t.Parallel()
	plan, err := planListenerStates(DefaultListeners(true), Security{Certificates: CertificatesBrokerium}, secureTarget(),
		Security{Certificates: CertificatesBrokerium}, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []string{"EXTERNAL:PLAINTEXT", "EXTERNAL:PLAINTEXT", "EXTERNAL:SASL_SSL", "EXTERNAL:SASL_SSL"} {
		s := Settings{KafkaVersion: "4.4.0", PortBase: 21000, Listeners: &plan.states[i].listeners, Security: &plan.states[i].security}
		p, _ := renderServer(nodeRender{settings: s, docker: true, role: RoleBroker, host: "lab-broker-1", dirs: nodeDirs{data: []string{defaultDataDir}},
			id: 1, quorumKind: "dynamic", quorum: "lab-controller-1:9093", security: testMaterial()})
		if !strings.Contains(p["listener.security.protocol.map"], want) {
			t.Errorf("phase %s: %s, want %s", plan.states[i].phase, p["listener.security.protocol.map"], want)
		}
	}
}

func TestListenerChangeRestarts(t *testing.T) {
	t.Parallel()
	c := dockerCluster()
	nodes := []*store.Node{
		host("n1", "lab-controller-1", runs("c1", RoleController, 1)),
		host("n2", "lab-broker-2", runs("c1", RoleBroker, 2)),
		host("n3", "lab-broker-3", runs("c1", RoleBroker, 3)),
	}
	brokerium := Security{Certificates: CertificatesBrokerium}
	plan, err := planListenerStates(DefaultListeners(true), brokerium, secureTarget(), brokerium, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	prev := listenerState{listeners: DefaultListeners(true), security: brokerium, passwords: map[string]string{}}
	want := [][]string{{"lab-controller-1", "lab-broker-2", "lab-broker-3"}, {"lab-broker-2", "lab-broker-3"},
		{"lab-broker-2", "lab-broker-3"}, {"lab-broker-2", "lab-broker-3"}}
	for i, st := range plan.states {
		var got []string
		for _, n := range changedNodes(c, nodes, prev, st) {
			got = append(got, n.Name)
		}
		if !slices.Equal(got, want[i]) {
			t.Errorf("phase %s restarts %v, want %v", st.phase, got, want[i])
		}
		prev = st
	}
}
