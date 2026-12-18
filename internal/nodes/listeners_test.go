// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"context"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/edition"
	"github.com/brokerium/brokerium/internal/store"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// renderProperties renders the server.properties of a node of a cluster without security
// material, as clusters with the default listeners are.
func renderProperties(s Settings, docker bool, role, host string, dirs nodeDirs, id int32, rack, quorumKind, quorum string) map[string]string {
	props, _ := renderServer(nodeRender{settings: s, docker: docker, role: role, host: host, dirs: dirs, id: id, rack: rack,
		quorumKind: quorumKind, quorum: quorum})
	return props
}

// listenerKeys are the keys of the listeners, their security and the authorizer in properties.
func listenerKeys(p map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range p {
		if _, ok := Owned(k); (ok && k != "node.id" && k != "broker.id" && !strings.HasPrefix(k, "log.") &&
			!strings.HasPrefix(k, "controller.quorum.") && k != "metadata.log.dir") || strings.HasPrefix(k, "sasl.") {
			out[k] = v
		}
	}
	return out
}

// TestDefaultListenersRenderAsBefore pins what clusters without listeners of their own render:
// exactly the listeners of the releases before ADR 0026, and the same with the default listeners
// written into their settings.
func TestDefaultListenersRenderAsBefore(t *testing.T) {
	t.Parallel()
	authorizer := map[string]string{"authorizer.class.name": "org.apache.kafka.metadata.authorizer.StandardAuthorizer",
		"allow.everyone.if.no.acl.found": "true", "super.users": "User:ANONYMOUS", "controller.listener.names": "CONTROLLER"}
	tests := []struct {
		name   string
		docker bool
		role   string
		host   string
		id     int32
		want   map[string]string
	}{
		{"agent controller", false, RoleController, "kafka-c1.example.net", 1, map[string]string{
			"process.roles": "controller", "listeners": "CONTROLLER://0.0.0.0:9093", "advertised.listeners": "CONTROLLER://kafka-c1.example.net:9093",
			"listener.security.protocol.map": "CONTROLLER:PLAINTEXT"}},
		{"agent broker", false, RoleBroker, "kafka-1.example.net", 101, map[string]string{
			"process.roles": "broker", "listeners": "PLAINTEXT://0.0.0.0:9092", "advertised.listeners": "PLAINTEXT://kafka-1.example.net:9092",
			"listener.security.protocol.map": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT", "inter.broker.listener.name": "PLAINTEXT",
			"broker.rack": "r1"}},
		{"agent combined", false, RoleCombined, "kafka-1.example.net", 1, map[string]string{
			"process.roles": "broker,controller", "listeners": "PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093",
			"advertised.listeners":           "PLAINTEXT://kafka-1.example.net:9092,CONTROLLER://kafka-1.example.net:9093",
			"listener.security.protocol.map": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT", "inter.broker.listener.name": "PLAINTEXT",
			"broker.rack": "r1"}},
		{"Docker controller", true, RoleController, "lab-c1", 1, map[string]string{
			"process.roles": "controller", "listeners": "CONTROLLER://lab-c1:9093", "advertised.listeners": "CONTROLLER://lab-c1:9093",
			"listener.security.protocol.map": "CONTROLLER:PLAINTEXT"}},
		{"Docker broker", true, RoleBroker, "lab-b101", 101, map[string]string{
			"process.roles": "broker", "listeners": "INTERNAL://0.0.0.0:9092,EXTERNAL://0.0.0.0:21101",
			"advertised.listeners":           "INTERNAL://lab-b101:9092,EXTERNAL://localhost:21101",
			"listener.security.protocol.map": "CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT",
			"inter.broker.listener.name":     "INTERNAL", "broker.rack": "r1"}},
		{"Docker combined", true, RoleCombined, "lab-cb2", 2, map[string]string{
			"process.roles": "broker,controller", "listeners": "INTERNAL://0.0.0.0:9092,EXTERNAL://0.0.0.0:21002,CONTROLLER://lab-cb2:9093",
			"advertised.listeners":           "INTERNAL://lab-cb2:9092,EXTERNAL://localhost:21002,CONTROLLER://lab-cb2:9093",
			"listener.security.protocol.map": "CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT",
			"inter.broker.listener.name":     "INTERNAL", "broker.rack": "r1"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			s := settingsOf(&store.Cluster{Settings: Settings{PortBase: 21000, ReplicationFactor: 3, MinISR: 2}.toMap()})
			want := with(authorizer, tt.want)
			implicit := renderProperties(s, tt.docker, tt.role, tt.host, defaultDirs, tt.id, "r1", "dynamic", "kafka-c1.example.net:9093")
			if got := listenerKeys(implicit); !maps.Equal(got, want) {
				t.Errorf("listener keys\n got %v\nwant %v", got, want)
			}
			explicit := DefaultListeners(tt.docker)
			s.Listeners = &explicit
			written, secret := renderServer(nodeRender{settings: s, docker: tt.docker, role: tt.role, host: tt.host, dirs: defaultDirs,
				id: tt.id, rack: "r1", quorumKind: "dynamic", quorum: "kafka-c1.example.net:9093", security: &renderSecurity{}})
			if !maps.Equal(written, implicit) || len(secret) != 0 {
				t.Errorf("with the default listeners in the settings\n got %v (secret %v)\nwant %v", written, secret, implicit)
			}
		})
	}
}

// secureListeners are a SASL_SSL client listener with SCRAM and PLAIN, a TLS inter-broker
// listener with client certificates and a controller listener with PLAIN over TLS.
func secureListeners() Listeners {
	return Listeners{
		Clients: []Listener{
			{Name: "CLIENT", Port: 9092, Protocol: "SASL_SSL", Mechanisms: []string{MechanismScramSHA512, MechanismPlain}},
			{Name: "INTERNAL", Port: 9094, Protocol: "SSL", ClientAuth: ClientAuthRequired},
		},
		InterBroker: "INTERNAL",
		Controller:  Listener{Name: ControllerListener, Port: 9095, Protocol: "SASL_SSL", Mechanisms: []string{MechanismPlain}},
		Bind:        map[string]string{"n1": "10.0.0.7"},
	}
}

func testMaterial() *renderSecurity {
	return &renderSecurity{tlsDir: "/var/lib/brokerium-agent/kafka/tls", adminPassword: "admin-pw-123", brokerPassword: "broker-pw-456",
		users: map[string]string{"alice": "alice-pw-789"}, nodePrincipals: []string{"User:CN=kafka-node,OU=orders,O=Brokerium"}}
}

func TestRenderSecureListeners(t *testing.T) {
	t.Parallel()
	ls := secureListeners()
	s := Settings{PortBase: 21000, ReplicationFactor: 3, MinISR: 2, Listeners: &ls, Security: &Security{Users: []string{"alice"}}}
	render := func(role string, docker bool) (map[string]string, map[string]string) {
		host := "kafka-1.example.com"
		if docker {
			host = "orders-b101"
		}
		bind := "10.0.0.7"
		if docker {
			bind = ""
		}
		return renderServer(nodeRender{settings: s, docker: docker, role: role, host: host, bind: bind, dirs: defaultDirs, id: 101,
			quorumKind: "dynamic", quorum: "kafka-c1.example.com:9095", security: testMaterial()})
	}

	broker, secret := render(RoleBroker, false)
	tls := "/var/lib/brokerium-agent/kafka/tls/"
	want := map[string]string{
		"listeners":                          "CLIENT://10.0.0.7:9092,INTERNAL://10.0.0.7:9094",
		"advertised.listeners":               "CLIENT://kafka-1.example.com:9092,INTERNAL://kafka-1.example.com:9094",
		"listener.security.protocol.map":     "CONTROLLER:SASL_SSL,CLIENT:SASL_SSL,INTERNAL:SSL",
		"inter.broker.listener.name":         "INTERNAL",
		"controller.listener.names":          "CONTROLLER",
		"process.roles":                      "broker",
		"sasl.mechanism.controller.protocol": "PLAIN",
		"authorizer.class.name":              "org.apache.kafka.metadata.authorizer.StandardAuthorizer",
		"allow.everyone.if.no.acl.found":     "false",
		"super.users":                        "User:brokerium-admin;User:brokerium-broker;User:CN=kafka-node,OU=orders,O=Brokerium",
	}
	for _, l := range []string{"client", "internal", "controller"} {
		auth := ClientAuthNone
		if l == "internal" {
			auth = ClientAuthRequired
		}
		maps.Copy(want, map[string]string{"listener.name." + l + ".ssl.keystore.type": "PEM",
			"listener.name." + l + ".ssl.keystore.location": tls + "node.pem", "listener.name." + l + ".ssl.truststore.type": "PEM",
			"listener.name." + l + ".ssl.truststore.location": tls + "ca.pem", "listener.name." + l + ".ssl.client.auth": auth})
	}
	want["listener.name.client.sasl.enabled.mechanisms"] = "SCRAM-SHA-512,PLAIN"
	want["listener.name.controller.sasl.enabled.mechanisms"] = "PLAIN"
	if got := listenerKeys(broker); !maps.Equal(got, want) {
		for _, k := range union(slices.Collect(maps.Keys(got)), slices.Collect(maps.Keys(want))) {
			if got[k] != want[k] {
				t.Errorf("%s = %q, want %q", k, got[k], want[k])
			}
		}
	}
	wantSecret := map[string]string{
		"listener.name.client.scram-sha-512.sasl.jaas.config": "org.apache.kafka.common.security.scram.ScramLoginModule required;",
		"listener.name.client.plain.sasl.jaas.config": `org.apache.kafka.common.security.plain.PlainLoginModule required ` +
			`user_alice="alice-pw-789" user_brokerium-admin="admin-pw-123";`,
		"listener.name.controller.plain.sasl.jaas.config": `org.apache.kafka.common.security.plain.PlainLoginModule required ` +
			`username="brokerium-broker" password="broker-pw-456" user_brokerium-admin="admin-pw-123" user_brokerium-broker="broker-pw-456";`,
	}
	if !maps.Equal(secret, wantSecret) {
		t.Errorf("secret keys\n got %v\nwant %v", secret, wantSecret)
	}
	for k, v := range broker {
		if strings.Contains(v, "-pw-") {
			t.Errorf("%s holds a password outside the sealed keys", k)
		}
	}

	ctrl, ctrlSecret := render(RoleController, false)
	if ctrl["listeners"] != "CONTROLLER://10.0.0.7:9095" || ctrl["listener.security.protocol.map"] != "CONTROLLER:SASL_SSL" ||
		ctrl["listener.name.client.ssl.keystore.location"] != "" || ctrl["inter.broker.listener.name"] != "" {
		t.Errorf("controller renders %v", listenerKeys(ctrl))
	}
	if !slices.Equal(slices.Sorted(maps.Keys(ctrlSecret)), []string{"listener.name.controller.plain.sasl.jaas.config"}) {
		t.Errorf("a controller gets the secrets %v, want only those of the controller listener", slices.Sorted(maps.Keys(ctrlSecret)))
	}

	docker, dockerSecret := render(RoleBroker, true)
	if docker["listeners"] != "CLIENT://0.0.0.0:9092,INTERNAL://0.0.0.0:9094,EXTERNAL://0.0.0.0:21101" ||
		docker["advertised.listeners"] != "CLIENT://orders-b101:9092,INTERNAL://orders-b101:9094,EXTERNAL://localhost:21101" ||
		docker["listener.security.protocol.map"] != "CONTROLLER:SASL_SSL,CLIENT:SASL_SSL,INTERNAL:SSL,EXTERNAL:SASL_SSL" ||
		docker["listener.name.external.sasl.enabled.mechanisms"] != "SCRAM-SHA-512,PLAIN" ||
		docker["listener.name.external.ssl.keystore.location"] != tls+"node.pem" {
		t.Errorf("Docker broker renders %v", listenerKeys(docker))
	}
	if dockerSecret["listener.name.external.plain.sasl.jaas.config"] != wantSecret["listener.name.client.plain.sasl.jaas.config"] {
		t.Errorf("EXTERNAL does not check the users of CLIENT: %q", dockerSecret["listener.name.external.plain.sasl.jaas.config"])
	}
}

func TestRenderAuthorization(t *testing.T) {
	t.Parallel()
	scram := Listener{Name: "CLIENT", Port: 9092, Protocol: "SASL_SSL", Mechanisms: []string{MechanismScramSHA256}}
	plaintext := Listener{Name: "PLAIN", Port: 9094, Protocol: "PLAINTEXT"}
	ctl := Listener{Name: ControllerListener, Port: 9093, Protocol: "PLAINTEXT"}
	tests := []struct {
		name          string
		ls            Listeners
		sec           Security
		admin         string
		supers, allow string
		interBroker   string
	}{
		{"SCRAM between the brokers and a PLAINTEXT controller listener",
			Listeners{Clients: []Listener{scram}, InterBroker: "CLIENT", Controller: ctl}, Security{}, "",
			"User:ANONYMOUS;User:brokerium-admin;User:brokerium-broker", "false", "SCRAM-SHA-256"},
		{"the operator keeps resources without ACLs open",
			Listeners{Clients: []Listener{scram, plaintext}, InterBroker: "CLIENT", Controller: ctl}, Security{AllowEveryoneIfNoACL: true}, "",
			"User:ANONYMOUS;User:brokerium-admin;User:brokerium-broker", "true", "SCRAM-SHA-256"},
		{"TLS without authentication of clients",
			Listeners{Clients: []Listener{{Name: "TLS", Port: 9092, Protocol: "SSL"}}, InterBroker: "TLS",
				Controller: Listener{Name: ControllerListener, Port: 9093, Protocol: "SSL", ClientAuth: ClientAuthRequired}}, Security{},
			"User:CN=brokerium-admin,OU=orders,O=Brokerium",
			"User:ANONYMOUS;User:CN=brokerium-admin,OU=orders,O=Brokerium;User:CN=kafka-node,OU=orders,O=Brokerium", "true", ""},
	}
	for _, tt := range tests {
		s := Settings{ReplicationFactor: 3, MinISR: 2, Listeners: &tt.ls, Security: &tt.sec}
		m := testMaterial()
		m.adminPrincipal = tt.admin
		p, _ := renderServer(nodeRender{settings: s, role: RoleBroker, host: "kafka-1", dirs: defaultDirs, id: 101, quorumKind: "dynamic",
			quorum: "kafka-c1:9093", security: m})
		if p["super.users"] != tt.supers || p["allow.everyone.if.no.acl.found"] != tt.allow ||
			p["sasl.mechanism.inter.broker.protocol"] != tt.interBroker {
			t.Errorf("%s: super.users %q, allow.everyone.if.no.acl.found %q, sasl.mechanism.inter.broker.protocol %q", tt.name,
				p["super.users"], p["allow.everyone.if.no.acl.found"], p["sasl.mechanism.inter.broker.protocol"])
		}
	}
}

func TestValidateListeners(t *testing.T) {
	t.Parallel()
	if err := ValidateListeners(secureListeners(), false); err != nil {
		t.Fatalf("the secure listeners: %v", err)
	}
	if err := ValidateListeners(DefaultListeners(true), true); err != nil {
		t.Fatalf("the default listeners of Docker clusters: %v", err)
	}
	refused := []struct {
		name   string
		change func(*Listeners)
		docker bool
		want   string
	}{
		{"SCRAM on the controller listener", func(l *Listeners) { l.Controller.Mechanisms = []string{MechanismScramSHA512} }, false, "KAFKA-15513"},
		{"TLS on the controller listener without client certificates", func(l *Listeners) {
			l.Controller = Listener{Name: ControllerListener, Port: 9095, Protocol: "SSL"}
		}, false, "requires client certificates"},
		{"two listeners on one port", func(l *Listeners) { l.Clients[1].Port = 9092 }, false, "port 9092"},
		{"the controller on a client port", func(l *Listeners) { l.Controller.Port = 9094 }, false, "port 9094"},
		{"a lower-case name", func(l *Listeners) { l.Clients[0].Name = "client" }, false, "capital letters"},
		{"a client listener called CONTROLLER", func(l *Listeners) { l.Clients[0].Name = ControllerListener }, false, "controller listener"},
		{"EXTERNAL on Docker", func(l *Listeners) { l.Clients[0].Name = "EXTERNAL"; l.Bind = nil }, true, "publish on localhost"},
		{"mechanisms without SASL", func(l *Listeners) { l.Clients[1].Mechanisms = []string{MechanismPlain} }, false, "need SASL_PLAINTEXT"},
		{"SASL without mechanisms", func(l *Listeners) { l.Clients[0].Mechanisms = nil }, false, "needs SASL mechanisms"},
		{"an unknown mechanism", func(l *Listeners) { l.Clients[0].Mechanisms = []string{"GSSAPI"} }, false, "SASL mechanism"},
		{"client certificates without TLS", func(l *Listeners) {
			l.Clients[0] = Listener{Name: "CLIENT", Port: 9092, Protocol: "PLAINTEXT", ClientAuth: ClientAuthRequired}
		}, false, "need TLS"},
		{"an unknown inter-broker listener", func(l *Listeners) { l.InterBroker = "REPLICATION" }, false, "none of the client listeners"},
		{"a privileged port", func(l *Listeners) { l.Clients[0].Port = 443 }, false, "use 1024"},
		{"a bind address on Docker", func(l *Listeners) {}, true, "Docker clusters bind"},
		{"a loopback bind address", func(l *Listeners) { l.Bind["n1"] = "127.0.0.1" }, false, "no address a listener can bind to"},
		{"no client listener", func(l *Listeners) { l.Clients = nil }, false, "client listeners"},
	}
	for _, r := range refused {
		ls := secureListeners()
		r.change(&ls)
		if err := ValidateListeners(ls, r.docker); err == nil || !strings.Contains(err.Error(), r.want) {
			t.Errorf("%s: %v, want an error with %q", r.name, err, r.want)
		}
	}
}

func TestRegistrationListener(t *testing.T) {
	t.Parallel()
	plaintext := Listener{Name: "PLAINTEXT", Port: 9092, Protocol: "PLAINTEXT"}
	tlsOnly := Listener{Name: "TLS", Port: 9093, Protocol: "SSL"}
	mtls := Listener{Name: "MTLS", Port: 9094, Protocol: "SSL", ClientAuth: ClientAuthRequired}
	saslPlain := Listener{Name: "SASL", Port: 9095, Protocol: "SASL_PLAINTEXT", Mechanisms: []string{MechanismPlain}}
	saslSCRAM := Listener{Name: "SCRAM", Port: 9096, Protocol: "SASL_PLAINTEXT", Mechanisms: []string{MechanismPlain, MechanismScramSHA256}}
	saslTLS := Listener{Name: "SECURE", Port: 9097, Protocol: "SASL_SSL", Mechanisms: []string{MechanismPlain}}
	tests := []struct {
		name     string
		clients  []Listener
		canIssue bool
		want     string
		cert     bool
	}{
		{"without authentication the first listener with TLS", []Listener{plaintext, tlsOnly}, true, "TLS", false},
		{"SASL with TLS before a client certificate", []Listener{mtls, saslTLS}, true, "SECURE", false},
		{"a client certificate before SASL without TLS", []Listener{saslSCRAM, mtls}, true, "MTLS", true},
		{"SCRAM before PLAIN", []Listener{saslPlain, saslSCRAM}, true, "SCRAM", false},
		{"no client certificate from uploaded certificates", []Listener{mtls, saslPlain}, false, "SASL", false},
		{"no listener without authentication once one authenticates", []Listener{plaintext, mtls}, false, "", false},
	}
	for _, tt := range tests {
		ls := Listeners{Clients: tt.clients, InterBroker: tt.clients[0].Name, Controller: DefaultListeners(false).Controller}
		reg, ok := ls.registration(tt.canIssue)
		if reg.Name != tt.want || ok != (tt.want != "") || ls.adminCertificate(tt.canIssue) != tt.cert {
			t.Errorf("%s: %q (%v), certificate %v; want %q, certificate %v", tt.name, reg.Name, ok, ls.adminCertificate(tt.canIssue),
				tt.want, tt.cert)
		}
	}
}

func TestScramCredentialsOfNewClusters(t *testing.T) {
	t.Parallel()
	ls := Listeners{Clients: []Listener{
		{Name: "CLIENT", Port: 9092, Protocol: "SASL_SSL", Mechanisms: []string{MechanismScramSHA512, MechanismScramSHA256, MechanismPlain}},
		{Name: "INTERNAL", Port: 9094, Protocol: "SASL_SSL", Mechanisms: []string{MechanismScramSHA512}},
	}, InterBroker: "INTERNAL", Controller: DefaultListeners(false).Controller}
	mat := &SecurityMaterial{Secrets: ClusterSecrets{AdminPassword: "admin-pw-123", BrokerPassword: "broker-pw-456",
		Users: map[string]string{"alice": "alice-pw-789", "bob": "bob-pw-0123"}}}
	creds, err := scramCredentials(ls, Security{Users: []string{"alice"}}, mat)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, c := range creds {
		got = append(got, c.GetMechanism()+" "+c.GetName()+" "+c.GetPassword())
	}
	want := []string{"SCRAM-SHA-256 brokerium-admin admin-pw-123", "SCRAM-SHA-256 alice alice-pw-789",
		"SCRAM-SHA-512 brokerium-admin admin-pw-123", "SCRAM-SHA-512 alice alice-pw-789", "SCRAM-SHA-512 brokerium-broker broker-pw-456"}
	if !slices.Equal(got, want) {
		t.Errorf("credentials %q, want %q", got, want)
	}
	if _, err := scramCredentials(ls, Security{Users: []string{"carol"}}, mat); err == nil {
		t.Error("a user without a password got a credential")
	}
}

// fakeLicense allows the Enterprise features it lists.
type fakeLicense map[string]bool

func (f fakeLicense) Allows(feature string) bool { return f[feature] }
func (f fakeLicense) Info() *edition.LicenseInfo { return nil }
func (f fakeLicense) Set(context.Context, string, string) (*edition.LicenseInfo, error) {
	return nil, nil
}
func (f fakeLicense) Clear(context.Context, string) error { return nil }

// TestBootstrapWithListeners plans clusters with listeners of their own, which need the Enterprise
// feature security. It installs a license manager, so it does not run in parallel.
func TestBootstrapWithListeners(t *testing.T) {
	ls := Listeners{Clients: []Listener{{Name: "CLIENT", Port: 9092, Protocol: "SASL_SSL", Mechanisms: []string{MechanismScramSHA512}},
		{Name: "INTERNAL", Port: 9094, Protocol: "SSL", ClientAuth: ClientAuthRequired}},
		InterBroker: "INTERNAL", Controller: Listener{Port: 9093, Protocol: "SSL", ClientAuth: ClientAuthRequired}}
	docker := plannerFor(&store.Cluster{ID: "c1", Name: "orders", Provider: store.ProviderDocker}, nil)
	params := bootstrapParams{Controllers: 1, Brokers: 2, Listeners: &ls}
	if _, err := (&Manager{}).bootstrapPlan(t.Context(), docker, fleet{}, params, nil); err == nil ||
		!strings.Contains(err.Error(), "Security is a feature of Brokerium Enterprise") {
		t.Fatalf("without a license: %v", err)
	}
	edition.SetManager(fakeLicense{edition.Security: true})
	t.Cleanup(func() { edition.SetManager(nil) })

	planned, err := (&Manager{}).bootstrapPlan(t.Context(), docker, fleet{}, params, nil)
	if err != nil {
		t.Fatal(err)
	}
	save := stepsOf(KindSetSettings, planned.Steps)[0].Args.(NodeArgs)
	if !save.Register || save.Settings.Listeners == nil || save.Settings.Listeners.Controller.Name != ControllerListener ||
		save.Settings.Security.Certificates != CertificatesBrokerium {
		t.Errorf("saved settings %+v, register %v", save.Settings, save.Register)
	}
	if !slices.Equal(save.BootstrapServers, []string{"localhost:21101", "localhost:21102"}) {
		t.Errorf("bootstrap servers %v", save.BootstrapServers)
	}
	for _, s := range stepsOf(KindFormat, planned.Steps) {
		a := s.Args.(NodeArgs)
		if a.Scram != (a.Role == RoleController) {
			t.Errorf("%s formats with SCRAM users: %v", a.Name, a.Scram)
		}
		if a.Role == RoleController && !strings.Contains(a.InitialControllers, "orders-c1:9093:") {
			t.Errorf("initial controllers %q", a.InitialControllers)
		}
	}
	if reg := planned.Doc.Details["registration"]; reg != "CLIENT on port 9092 (SASL_SSL SCRAM-SHA-512)" {
		t.Errorf("registration %v", reg)
	}
	raw, _ := json.Marshal(save.Settings.toMap())
	if !strings.Contains(string(raw), `"interBroker":"INTERNAL"`) || !strings.Contains(string(raw), `"security":{"certificates":"brokerium"}`) {
		t.Errorf("settings %s", raw)
	}

	clash := ls
	clash.Clients = []Listener{{Name: "CLIENT", Port: 21101, Protocol: "SASL_SSL", Mechanisms: []string{MechanismScramSHA512}}, ls.Clients[1]}
	if _, err := (&Manager{}).bootstrapPlan(t.Context(), docker, fleet{}, bootstrapParams{Controllers: 1, Brokers: 1, Listeners: &clash},
		map[int]bool{}); err == nil || !strings.Contains(err.Error(), "publish on localhost") {
		t.Errorf("a port in the published range: %v", err)
	}

	withFacts := func(addrs ...string) func(*store.Node) {
		return func(n *store.Node) {
			n.Capabilities = []string{"sealed-files", "sealed-config"}
			n.HostFacts, _ = json.Marshal(map[string]any{"addresses": addrs})
		}
	}
	f := fleetOf(host("n1", "kafka-1", withFacts("10.0.0.7")), host("n2", "kafka-2", withFacts("10.0.0.8")))
	agent := plannerFor(&store.Cluster{ID: "c2", Name: "payments", Provider: store.ProviderAgent}, nil)
	bound := ls
	bound.Bind = map[string]string{"n1": "10.0.0.7"}
	nodes := []hostChoice{{Node: "n1", Role: RoleCombined}, {Node: "n2", Role: RoleBroker}}
	planned, err = (&Manager{}).bootstrapPlan(t.Context(), agent, f, bootstrapParams{Nodes: nodes, Listeners: &bound}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := stepsOf(KindSetSettings, planned.Steps)[0].Args.(NodeArgs).BootstrapServers; !slices.Equal(got,
		[]string{"kafka-1.example.com:9092", "kafka-2.example.com:9092"}) {
		t.Errorf("bootstrap servers %v", got)
	}
	bound.Bind = map[string]string{"n2": "10.0.0.9"}
	if _, err := (&Manager{}).bootstrapPlan(t.Context(), agent, f, bootstrapParams{Nodes: nodes, Listeners: &bound}, nil); err == nil ||
		!strings.Contains(err.Error(), "does not report the address 10.0.0.9") {
		t.Errorf("an address the agent does not report: %v", err)
	}
	old := fleetOf(host("n1", "kafka-1"), host("n2", "kafka-2"))
	if _, err := (&Manager{}).bootstrapPlan(t.Context(), agent, old, bootstrapParams{Nodes: nodes, Listeners: &ls}, nil); err == nil ||
		!strings.Contains(err.Error(), "capability sealed-files") {
		t.Errorf("agents before 0.5.0: %v", err)
	}
}

func TestCheckMaterial(t *testing.T) {
	t.Parallel()
	ls := secureListeners()
	members := []member{{name: "kafka-1", node: &store.Node{ID: "n1"}}}
	full := material{users: map[string]bool{"alice": true}, ca: true, trust: true, nodes: map[string]bool{"n1": true}}
	for _, sec := range []Security{{Certificates: CertificatesBrokerium, Users: []string{"alice"}}, {Certificates: CertificatesCA},
		{Certificates: CertificatesNodes}} {
		if err := checkMaterial(ls, sec, full, members); err != nil {
			t.Errorf("%+v: %v", sec, err)
		}
	}
	missing := []struct {
		sec  Security
		mat  material
		want string
	}{
		{Security{Certificates: CertificatesBrokerium, Users: []string{"bob"}}, full, "password of bob"},
		{Security{Certificates: CertificatesCA}, material{}, "key of your CA"},
		{Security{Certificates: CertificatesNodes}, material{trust: true}, "certificate and the key of kafka-1"},
		{Security{Certificates: CertificatesNodes}, material{}, "CA certificates"},
	}
	for _, m := range missing {
		if err := checkMaterial(ls, m.sec, m.mat, members); err == nil || !strings.Contains(err.Error(), m.want) {
			t.Errorf("%+v: %v, want %q", m.sec, err, m.want)
		}
	}
}

func TestSealedSecretsOfCommands(t *testing.T) {
	t.Parallel()
	n, key := agentNode(t)
	sealed, err := SealProperties(n, map[string]string{"listener.name.client.plain.sasl.jaas.config": "x"})
	if err != nil {
		t.Fatal(err)
	}
	plain, err := key.Open(n.ID, sealed)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(sealed), "jaas") || !strings.Contains(string(plain), "jaas") {
		t.Errorf("sealed %q, opened %q", sealed, plain)
	}
	if _, err := SealScram(&store.Node{ID: "n2", Name: "old", Capabilities: []string{"sealed-files"}},
		[]*agentv1.ScramCredential{{Name: "a"}}); err == nil || !strings.Contains(err.Error(), "sealed-config") {
		t.Errorf("an agent without sealed-config: %v", err)
	}
}
