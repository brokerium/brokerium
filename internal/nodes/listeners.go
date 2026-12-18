// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"errors"
	"fmt"
	"net"
	"regexp"
	"slices"
	"strings"

	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/store"
)

// The listeners of the clusters Brokerium runs (ADR 0026) are data of both editions, like their
// configuration (ADR 0025): Brokerium renders them, their certificates and their SASL users into
// server.properties whatever the license, so that a cluster keeps them. Choosing them when a
// cluster is created is the Enterprise feature security.

// Listener names and the ports of Apache Kafka.
const (
	// ControllerListener is the name of the controller listener.
	ControllerListener = "CONTROLLER"
	// externalListener is the listener that the nodes of Docker clusters publish on localhost.
	externalListener      = "EXTERNAL"
	DefaultClientPort     = 9092
	DefaultControllerPort = 9093
)

// SASL mechanisms of listeners.
const (
	MechanismPlain       = "PLAIN"
	MechanismScramSHA256 = agentcfg.ScramSHA256
	MechanismScramSHA512 = agentcfg.ScramSHA512
)

// Client authentication of TLS listeners, as in ssl.client.auth.
const (
	ClientAuthNone      = "none"
	ClientAuthRequested = "requested"
	ClientAuthRequired  = "required"
)

// Sources of the certificates of TLS listeners.
const (
	// CertificatesBrokerium: the Kafka CA of the installation issues them.
	CertificatesBrokerium = "brokerium"
	// CertificatesCA: a CA that the operator uploaded with its key issues them.
	CertificatesCA = "ca"
	// CertificatesNodes: the operator uploaded a certificate and key for every node.
	CertificatesNodes = "nodes"
)

// SASL users that Brokerium creates in clusters with SASL listeners: its own and the one the
// nodes authenticate to each other with.
const (
	AdminUser  = "brokerium-admin"
	BrokerUser = "brokerium-broker"
)

// Listener is a listener of the nodes of a cluster.
type Listener struct {
	Name     string `json:"name"`
	Port     int    `json:"port"`
	Protocol string `json:"protocol"`
	// Mechanisms are the SASL mechanisms of SASL_PLAINTEXT and SASL_SSL listeners.
	Mechanisms []string `json:"mechanisms,omitempty"`
	// ClientAuth tells TLS listeners whether clients present certificates: none (the default),
	// requested or required.
	ClientAuth string `json:"clientAuth,omitempty"`
}

// Listeners are the listeners of the nodes of a cluster.
type Listeners struct {
	// Clients are the listeners of brokers and combined nodes; Docker nodes also publish the
	// listener Brokerium registers on as EXTERNAL on localhost.
	Clients []Listener `json:"clients"`
	// InterBroker names the client listener that brokers connect to each other on.
	InterBroker string `json:"interBroker"`
	// Controller is the listener of controllers and combined nodes, CONTROLLER unless the cluster
	// moved to another one.
	Controller Listener `json:"controller"`
	// Bind maps the ids of agent nodes to the address their listeners bind to instead of 0.0.0.0.
	Bind map[string]string `json:"bind,omitempty"`
	// Transition is set while change-listeners moves the cluster to other listeners.
	Transition *Transition `json:"transition,omitempty"`
}

// Phases of change-listeners, in their order.
const (
	PhaseAdd      = "add"
	PhaseSwitch   = "switch"
	PhaseRegister = "register"
	PhaseRemove   = "remove"
)

// Transition describes listeners between two phases of change-listeners: the old and the new
// listeners next to each other, so that nodes and clients of either keep working.
type Transition struct {
	// Phase is the last phase that the listeners come from.
	Phase string `json:"phase"`
	// Partial tells that not every node has restarted with these listeners yet.
	Partial bool `json:"partial,omitempty"`
	// Leaving are the client listeners that the cluster keeps until their clients have moved.
	Leaving []string `json:"leaving,omitempty"`
	// Controller is a second controller listener that the controllers listen on: the new one
	// until the nodes switch to it, the old one after that.
	Controller *Listener `json:"controller,omitempty"`
	// Registration names the client listener Brokerium connects to while the listeners change.
	Registration string `json:"registration,omitempty"`
	// SuperUsers are the kinds of principals that stay super users while the listeners change:
	// those of the listeners before and after the change.
	SuperUsers []string `json:"superUsers,omitempty"`
}

// Kinds of principals that are super users of a cluster with listeners.
const (
	superAnonymous        = "anonymous"
	superAdmin            = "admin"
	superBroker           = "broker"
	superAdminCertificate = "adminCertificate"
	superNodeCertificates = "nodeCertificates"
)

// Security are the choices of a cluster about certificates and authorization; the passwords of
// its users and the keys are sealed in its security material.
type Security struct {
	// Certificates is where the certificates of TLS listeners come from: brokerium, ca or nodes.
	Certificates string `json:"certificates,omitempty"`
	// AllowEveryoneIfNoACL keeps allow.everyone.if.no.acl.found=true with authentication.
	AllowEveryoneIfNoACL bool `json:"allowEveryoneIfNoAcl,omitempty"`
	// Users are the SASL users that the cluster is created with besides those of Brokerium.
	Users []string `json:"users,omitempty"`
}

// DefaultListeners are the listeners of clusters whose settings name none: those of Apache Kafka,
// PLAINTEXT on 9092 for clients and brokers and on 9093 for controllers. Docker clusters call
// their client listener INTERNAL, apart from EXTERNAL on localhost.
func DefaultListeners(docker bool) Listeners {
	name := kafka.ProtocolPlaintext
	if docker {
		name = "INTERNAL"
	}
	return Listeners{
		Clients:     []Listener{{Name: name, Port: DefaultClientPort, Protocol: kafka.ProtocolPlaintext}},
		InterBroker: name,
		Controller:  Listener{Name: ControllerListener, Port: DefaultControllerPort, Protocol: kafka.ProtocolPlaintext},
	}
}

// ClusterListeners returns the listeners and security of a cluster whose nodes Brokerium runs,
// and whether they were chosen when it was created instead of being the defaults.
func ClusterListeners(c *store.Cluster) (Listeners, Security, bool) {
	s := settingsOf(c)
	return listenersOf(s, c.Provider == store.ProviderDocker), securityOf(s), s.Listeners != nil
}

// RegistrationListener names the client listener whose addresses are the connection of a
// cluster; the nodes of Docker clusters publish it on localhost as EXTERNAL.
func RegistrationListener(c *store.Cluster) string {
	ls, sec, _ := ClusterListeners(c)
	reg, _ := ls.registration(sec.Certificates != CertificatesNodes)
	return reg.Name
}

// listenersOf returns the listeners of a cluster from its settings.
func listenersOf(s Settings, docker bool) Listeners {
	if s.Listeners == nil {
		return DefaultListeners(docker)
	}
	return *s.Listeners
}

// securityOf returns the security choices of a cluster with the default source of certificates.
func securityOf(s Settings) Security {
	out := Security{}
	if s.Security != nil {
		out = *s.Security
	}
	if out.Certificates == "" {
		out.Certificates = CertificatesBrokerium
	}
	return out
}

func (l Listener) tls() bool {
	return l.Protocol == kafka.ProtocolSSL || l.Protocol == kafka.ProtocolSASLSSL
}

func (l Listener) sasl() bool {
	return l.Protocol == kafka.ProtocolSASLPlaintext || l.Protocol == kafka.ProtocolSASLSSL
}

func (l Listener) clientAuth() string {
	if l.ClientAuth == "" || !l.tls() {
		return ClientAuthNone
	}
	return l.ClientAuth
}

// authenticatesClients reports whether every client of the listener has a principal of its own.
func (l Listener) authenticatesClients() bool {
	return l.sasl() || l.clientAuth() == ClientAuthRequired
}

// authenticatesNodes reports whether nodes, which present their certificates whenever they are
// asked to, have a principal of their own on the listener.
func (l Listener) authenticatesNodes() bool {
	return l.sasl() || l.clientAuth() != ClientAuthNone
}

// mechanism is the SASL mechanism that clients with a choice use on the listener: the strongest one.
func (l Listener) mechanism() string {
	for _, m := range []string{MechanismScramSHA512, MechanismScramSHA256, MechanismPlain} {
		if slices.Contains(l.Mechanisms, m) {
			return m
		}
	}
	return ""
}

// interBroker returns the inter-broker listener.
func (ls Listeners) interBroker() Listener {
	l, _ := ls.client(ls.InterBroker)
	return l
}

// client returns the client listener called name.
func (ls Listeners) client(name string) (Listener, bool) {
	for _, l := range ls.Clients {
		if l.Name == name {
			return l, true
		}
	}
	return Listener{}, false
}

// controllers are the controller listeners: the one the nodes connect to first, then the second
// one of a transition.
func (ls Listeners) controllers() []Listener {
	out := []Listener{ls.Controller}
	if t := ls.Transition; t != nil && t.Controller != nil {
		out = append(out, *t.Controller)
	}
	return out
}

// isController reports whether name is a controller listener.
func (ls Listeners) isController(name string) bool {
	return slices.ContainsFunc(ls.controllers(), func(l Listener) bool { return l.Name == name })
}

// superUsers are the kinds of principals that the listeners make super users: User:ANONYMOUS
// while the nodes connect to each other without authentication, the users of Brokerium and of the
// brokers, and the certificates of Brokerium and of the nodes where they authenticate with them.
func (ls Listeners) superUsers(canIssue bool) []string {
	kinds := map[string]bool{
		superAnonymous:        !ls.authenticated() || !ls.interBroker().authenticatesNodes() || !ls.Controller.authenticatesNodes(),
		superAdmin:            ls.usesSASL(),
		superBroker:           ls.brokerUser(),
		superAdminCertificate: ls.adminCertificate(canIssue),
		superNodeCertificates: ls.nodeCertificates(),
	}
	if ls.Transition != nil {
		for _, k := range ls.Transition.SuperUsers {
			kinds[k] = true
		}
	}
	var out []string
	for _, k := range []string{superAnonymous, superAdmin, superBroker, superAdminCertificate, superNodeCertificates} {
		if kinds[k] {
			out = append(out, k)
		}
	}
	return out
}

// HasTLS reports whether a listener has TLS, so that the nodes have certificates.
func (ls Listeners) HasTLS() bool { return ls.usesTLS() }

// usesTLS reports whether a listener has TLS, so that the nodes need certificates.
func (ls Listeners) usesTLS() bool {
	return slices.ContainsFunc(ls.controllers(), Listener.tls) || slices.ContainsFunc(ls.Clients, Listener.tls)
}

// usesSASL reports whether a listener has SASL.
func (ls Listeners) usesSASL() bool {
	return slices.ContainsFunc(ls.controllers(), Listener.sasl) || slices.ContainsFunc(ls.Clients, Listener.sasl)
}

// authenticated reports whether a client listener authenticates its clients, which turns on
// authorization.
func (ls Listeners) authenticated() bool {
	return slices.ContainsFunc(ls.Clients, Listener.authenticatesClients)
}

// nodeCertificates reports whether nodes authenticate to each other with their certificates.
func (ls Listeners) nodeCertificates() bool {
	ib := ls.interBroker()
	return (ib.tls() && ib.clientAuth() != ClientAuthNone) || (ls.Controller.tls() && ls.Controller.clientAuth() != ClientAuthNone)
}

// brokerUser reports whether nodes authenticate to each other as BrokerUser.
func (ls Listeners) brokerUser() bool {
	return ls.interBroker().sasl() || slices.ContainsFunc(ls.controllers(), Listener.sasl)
}

// scramMechanisms are the SCRAM mechanisms of the client listeners.
func (ls Listeners) scramMechanisms() []string {
	var out []string
	for _, l := range ls.Clients {
		if !l.sasl() {
			continue
		}
		for _, m := range l.Mechanisms {
			if m != MechanismPlain && !slices.Contains(out, m) {
				out = append(out, m)
			}
		}
	}
	slices.Sort(out)
	return out
}

// registration is the client listener Brokerium connects to: the one of a transition, else the
// first one with the highest registrationRank; false when it can use none.
func (ls Listeners) registration(canIssue bool) (Listener, bool) {
	if t := ls.Transition; t != nil && t.Registration != "" {
		if l, ok := ls.client(t.Registration); ok {
			return l, true
		}
	}
	authenticated := ls.authenticated()
	best, bestRank := Listener{}, 0
	for _, l := range ls.Clients {
		if rank := registrationRank(l, canIssue, authenticated); rank > bestRank {
			best, bestRank = l, rank
		}
	}
	return best, bestRank > 0
}

// registrationRank orders the listeners Brokerium can connect to: SASL with TLS, TLS with a
// client certificate (when Brokerium issues the certificates), SASL without TLS, SCRAM before
// PLAIN; listeners without authentication only when no listener authenticates, since Brokerium
// is no super user there otherwise. 0 for listeners Brokerium cannot use.
func registrationRank(l Listener, canIssue, authenticated bool) int {
	if l.clientAuth() == ClientAuthRequired && !canIssue {
		return 0
	}
	scram := 0
	if l.sasl() && l.mechanism() != MechanismPlain {
		scram = 1
	}
	switch {
	case l.sasl() && l.tls():
		return 7 + scram
	case l.tls() && l.clientAuth() != ClientAuthNone && canIssue:
		return 6
	case l.sasl():
		return 4 + scram
	case authenticated:
		return 0
	case l.tls():
		return 3
	}
	return 2
}

// adminCertificate reports whether Brokerium needs a client certificate: to connect to its
// registration listener or to the controllers.
func (ls Listeners) adminCertificate(canIssue bool) bool {
	if !canIssue {
		return false
	}
	reg, _ := ls.registration(canIssue)
	byCertificate := reg.clientAuth() == ClientAuthRequired || (!reg.sasl() && reg.clientAuth() == ClientAuthRequested)
	return (reg.tls() && byCertificate) || ls.Controller.tls()
}

// published is the listener that the nodes of a Docker cluster publish on localhost: the
// registration listener under the name EXTERNAL.
func (ls Listeners) published(canIssue bool) Listener {
	reg, _ := ls.registration(canIssue)
	reg.Name = externalListener
	return reg
}

// node returns the listeners of a node of a role, the controller listeners last. Brokers have the
// controller listeners too: they connect to the controllers through them.
func (ls Listeners) node(role string, docker, canIssue bool) []Listener {
	var out []Listener
	if runsBroker(role) {
		out = append(out, ls.Clients...)
		if docker {
			out = append(out, ls.published(canIssue))
		}
	}
	return append(out, ls.controllers()...)
}

var listenerNameRe = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,31}$`)

// Ports that listeners may use; Kafka runs as an account that cannot bind lower ports.
const (
	minListenerPort = 1024
	maxListeners    = 8
)

var protocols = []string{kafka.ProtocolPlaintext, kafka.ProtocolSSL, kafka.ProtocolSASLPlaintext, kafka.ProtocolSASLSSL}

// ValidateListeners checks the listeners of a cluster of a provider; bind addresses are checked
// against the hosts when a cluster is planned.
func ValidateListeners(ls Listeners, docker bool) error {
	if len(ls.Clients) == 0 || len(ls.Clients) > maxListeners {
		return fmt.Errorf("listeners: give 1 to %d client listeners", maxListeners)
	}
	ports := map[int]string{}
	for i, l := range append(slices.Clone(ls.Clients), ls.Controller) {
		field := fmt.Sprintf("listeners.clients[%d]", i)
		if i == len(ls.Clients) {
			field = "listeners.controller"
		}
		if err := validateListener(l, i == len(ls.Clients), docker); err != nil {
			return fmt.Errorf("%s: %w", field, err)
		}
		if other, ok := ports[l.Port]; ok {
			return fmt.Errorf("%s: port %d is the port of %s too", field, l.Port, other)
		}
		ports[l.Port] = l.Name
	}
	names := map[string]bool{}
	for _, l := range ls.Clients {
		if names[l.Name] {
			return fmt.Errorf("listeners: two client listeners are called %s", l.Name)
		}
		names[l.Name] = true
	}
	if names[ls.Controller.Name] {
		return fmt.Errorf("listeners.controller: %s is the name of a client listener", ls.Controller.Name)
	}
	if !names[ls.InterBroker] {
		return fmt.Errorf("listeners.interBroker: %q is none of the client listeners", ls.InterBroker)
	}
	if docker && len(ls.Bind) > 0 {
		return errors.New("listeners.bind: the nodes of Docker clusters bind to all addresses of their containers")
	}
	for node, addr := range ls.Bind {
		if ip := net.ParseIP(addr); ip == nil || ip.IsLoopback() || ip.IsLinkLocalUnicast() {
			return fmt.Errorf("listeners.bind.%s: %q is no address a listener can bind to; leave it out for 0.0.0.0", node, addr)
		}
	}
	return nil
}

func validateListener(l Listener, controller, docker bool) error {
	switch {
	case !listenerNameRe.MatchString(l.Name):
		return fmt.Errorf("name %q: use 1 to 32 capital letters, digits and '_', starting with a letter", l.Name)
	case !controller && l.Name == ControllerListener:
		return fmt.Errorf("%s is the name of the controller listener", ControllerListener)
	case docker && l.Name == externalListener:
		return fmt.Errorf("%s is the listener that Docker nodes publish on localhost", externalListener)
	case l.Port < minListenerPort || l.Port > 65535:
		return fmt.Errorf("port %d: use %d to 65535", l.Port, minListenerPort)
	case !slices.Contains(protocols, l.Protocol):
		return fmt.Errorf("protocol %q: use %s", l.Protocol, strings.Join(protocols, ", "))
	case !slices.Contains([]string{"", ClientAuthNone, ClientAuthRequested, ClientAuthRequired}, l.ClientAuth):
		return fmt.Errorf("clientAuth %q: use none, requested or required", l.ClientAuth)
	case !l.tls() && l.ClientAuth != "" && l.ClientAuth != ClientAuthNone:
		return errors.New("client certificates need TLS: use SSL or SASL_SSL")
	}
	if l.sasl() != (len(l.Mechanisms) > 0) {
		if l.sasl() {
			return fmt.Errorf("%s needs SASL mechanisms", l.Protocol)
		}
		return fmt.Errorf("SASL mechanisms need SASL_PLAINTEXT or SASL_SSL, not %s", l.Protocol)
	}
	seen := map[string]bool{}
	for _, m := range l.Mechanisms {
		switch {
		case m != MechanismPlain && m != MechanismScramSHA256 && m != MechanismScramSHA512:
			return fmt.Errorf("SASL mechanism %q: use PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512", m)
		case seen[m]:
			return fmt.Errorf("SASL mechanism %s is listed twice", m)
		case controller && m != MechanismPlain:
			return errors.New("the controller listener offers PLAIN only: controllers cannot check SCRAM credentials, " +
				"which live in the metadata log they have not read yet when they connect to each other (KAFKA-15513)")
		}
		seen[m] = true
	}
	if controller && l.Protocol == kafka.ProtocolSSL && l.clientAuth() != ClientAuthRequired {
		return errors.New("TLS on the controller listener requires client certificates (clientAuth required), " +
			"so that the nodes authenticate to each other")
	}
	return nil
}

// validateSecurity checks the security choices of a cluster with listeners ls.
func validateSecurity(ls Listeners, sec Security, docker bool) error {
	switch sec.Certificates {
	case CertificatesBrokerium, CertificatesCA:
	case CertificatesNodes:
		if docker {
			return errors.New("security.certificates: Docker clusters get certificates from a CA, Brokerium's or yours; " +
				"certificates of single nodes are for agent clusters")
		}
	default:
		return fmt.Errorf("security.certificates %q: use brokerium, ca or nodes", sec.Certificates)
	}
	if sec.Certificates != CertificatesBrokerium && !ls.usesTLS() {
		return errors.New("security.certificates: no listener has TLS, so the cluster needs no certificates")
	}
	seen := map[string]bool{}
	for _, u := range sec.Users {
		if err := agentcfg.ValidateUser(u); err != nil {
			return fmt.Errorf("security.users: %w", err)
		}
		if strings.HasPrefix(u, "brokerium-") {
			return fmt.Errorf("security.users: names starting with brokerium- belong to Brokerium, not %s", u)
		}
		if seen[u] {
			return fmt.Errorf("security.users: %s is listed twice", u)
		}
		seen[u] = true
	}
	if len(sec.Users) > 0 && !slices.ContainsFunc(ls.Clients, Listener.sasl) {
		return errors.New("security.users: users authenticate with SASL, but no client listener has SASL")
	}
	if ls.authenticated() {
		if _, ok := ls.registration(sec.Certificates != CertificatesNodes); !ok {
			return errors.New("listeners: Brokerium cannot authenticate on any client listener: add a SASL listener, " +
				"or let Brokerium issue the certificates so that it gets a client certificate")
		}
	}
	return nil
}

// securityWarnings explain the consequences of the listeners and security of a new cluster.
func securityWarnings(ls Listeners, sec Security) []string {
	var out []string
	if ls.authenticated() && (!ls.interBroker().authenticatesNodes() || !ls.Controller.authenticatesNodes()) {
		out = append(out, "the nodes connect to each other without authentication on the inter-broker or the controller listener, "+
			"so User:ANONYMOUS stays a super user: whoever reaches a listener without authentication can do anything there")
	}
	if !ls.authenticated() {
		out = append(out, "no client listener authenticates its clients: every client connects as User:ANONYMOUS, which is a super user, "+
			"and ACLs do not restrict them")
	} else if sec.AllowEveryoneIfNoACL {
		out = append(out, "allow.everyone.if.no.acl.found stays true: resources without ACLs are open to every authenticated client")
	}
	for _, l := range append(slices.Clone(ls.Clients), ls.Controller) {
		if l.Protocol == kafka.ProtocolSASLPlaintext && slices.Contains(l.Mechanisms, MechanismPlain) {
			out = append(out, fmt.Sprintf("%s sends PLAIN passwords without TLS; anyone on the network can read them", l.Name))
		}
	}
	if sec.Certificates == CertificatesNodes && ls.usesTLS() {
		out = append(out, "Brokerium does not renew certificates you uploaded for the nodes: upload new ones before they expire; "+
			"running nodes load them without a restart")
	}
	return out
}
