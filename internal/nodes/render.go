// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/store"
)

// Roles of managed nodes. Combined nodes run broker and controller in one process.
const (
	RoleBroker     = "broker"
	RoleController = "controller"
	RoleCombined   = "combined"
)

// runsController reports whether nodes of the role are voters of the quorum: controllers and
// combined nodes.
func runsController(role string) bool { return role == RoleController || role == RoleCombined }

// runsBroker reports whether nodes of the role host partitions: brokers and combined nodes.
func runsBroker(role string) bool { return role == RoleBroker || role == RoleCombined }

// DefaultKafkaVersion is the Kafka release of new clusters when the plan names none.
const DefaultKafkaVersion = "4.4.0"

// unrecordedKafkaVersion is the Kafka version of clusters whose settings record none, for
// example clusters with adopted nodes. It stays what Brokerium assumed for them before, so that
// new nodes of such a cluster get the release its nodes run.
const unrecordedKafkaVersion = "4.3.1"

// defaultDataDir is the Kafka data directory of Docker nodes and of agents that do not report
// theirs.
const defaultDataDir = "/var/lib/kafka/data"

// dockerSecondDataDir is the second data volume of Docker nodes, which their agents report and
// log.dirs leaves out until move-log-dirs adds it.
const dockerSecondDataDir = "/var/lib/kafka/data-2"

// Settings of a cluster whose nodes Brokerium manages, stored in clusters.settings.
type Settings struct {
	KafkaVersion      string   `json:"kafkaVersion"`
	Quorum            string   `json:"quorum"`
	KafkaClusterID    string   `json:"kafkaClusterId"`
	PortBase          int      `json:"portBase"`
	Racks             []string `json:"racks"`
	ReplicationFactor int      `json:"replicationFactor"`
	MinISR            int      `json:"minIsr"`
	BrokerHeap        string   `json:"brokerHeap"`
	ControllerHeap    string   `json:"controllerHeap"`
	Image             string   `json:"image"`
	// ControllerBootstrapServers lets the server read the quorum when no broker answers.
	ControllerBootstrapServers []string `json:"controllerBootstrapServers,omitempty"`
	// ControllerSecurity is how the server connects to the controller listener when it differs
	// from the connection of the cluster.
	ControllerSecurity *ControllerSecurity `json:"controllerSecurity,omitempty"`
	// Listeners are the listeners of the nodes; none for DefaultListeners (ADR 0026).
	Listeners *Listeners `json:"listeners,omitempty"`
	// Security are the choices about certificates and authorization of clusters with listeners.
	Security *Security `json:"security,omitempty"`
}

// ControllerSecurity is the security protocol and the SASL mechanism of the controller listener.
type ControllerSecurity struct {
	Protocol      string `json:"protocol"`
	SASLMechanism string `json:"saslMechanism,omitempty"`
}

func settingsOf(c *store.Cluster) Settings {
	s := Settings{}
	raw, _ := json.Marshal(c.Settings)
	_ = json.Unmarshal(raw, &s)
	if s.KafkaVersion == "" {
		s.KafkaVersion = unrecordedKafkaVersion
	}
	if s.Quorum == "" {
		s.Quorum = "dynamic"
	}
	if s.ReplicationFactor == 0 {
		s.ReplicationFactor = 3
	}
	if s.MinISR == 0 {
		s.MinISR = min(2, s.ReplicationFactor)
	}
	if s.BrokerHeap == "" {
		s.BrokerHeap = DefaultHeap(c.Provider, RoleBroker)
	}
	if s.ControllerHeap == "" {
		s.ControllerHeap = DefaultHeap(c.Provider, RoleController)
	}
	if s.KafkaClusterID == "" {
		s.KafkaClusterID = c.KafkaClusterID
	}
	return s
}

func (s Settings) toMap() map[string]any {
	raw, _ := json.Marshal(s)
	var m map[string]any
	_ = json.Unmarshal(raw, &m)
	return m
}

// Port bases of Docker clusters: their nodes publish ports from the base up to base + 999.
const (
	minPortBase = 1024
	maxPortBase = 65535 - 999
)

// ValidateSettings checks the keys of cluster settings that Brokerium reads and keeps the others
// as they are. Saved settings hold portBase 0 for clusters without published ports and racks
// null for none.
func ValidateSettings(settings map[string]any) error {
	for _, key := range []string{"brokerHeap", "controllerHeap"} {
		v, ok := settings[key]
		if !ok {
			continue
		}
		heap, isString := v.(string)
		if !isString {
			return fmt.Errorf("settings.%s: must be a string such as \"-Xms1g -Xmx1g\"", key)
		}
		if err := agentcfg.ValidateHeap(heap); err != nil {
			return fmt.Errorf("settings.%s: %w", key, err)
		}
	}
	if v, ok := settings["kafkaVersion"]; ok {
		if version, _ := v.(string); !versionRe.MatchString(version) {
			return fmt.Errorf("settings.kafkaVersion: must be a Kafka release such as %s", DefaultKafkaVersion)
		}
	}
	if v, ok := settings["quorum"]; ok && v != "static" && v != "dynamic" {
		return errors.New("settings.quorum: must be static or dynamic")
	}
	rf, err := countSetting(settings, "replicationFactor")
	if err != nil {
		return err
	}
	minISR, err := countSetting(settings, "minIsr")
	if err != nil {
		return err
	}
	if rf == 0 {
		rf = settingsOf(&store.Cluster{}).ReplicationFactor
	}
	if minISR > rf {
		return fmt.Errorf("settings.minIsr: %d is more than the replication factor %d", minISR, rf)
	}
	if v, ok := settings["racks"]; ok && v != nil {
		racks, isList := v.([]any)
		if !isList {
			return errors.New("settings.racks: must be a list of rack names")
		}
		for i, r := range racks {
			rack, isString := r.(string)
			if !isString || rack == "" {
				return fmt.Errorf("settings.racks[%d]: must be a rack name", i)
			}
			if err := agentcfg.ValidateRack(rack); err != nil {
				return fmt.Errorf("settings.racks[%d]: %w", i, err)
			}
		}
	}
	if v, ok := settings["portBase"]; ok {
		if base, isInt := wholeNumber(v); !isInt || (base != 0 && (base < minPortBase || base > maxPortBase)) {
			return fmt.Errorf("settings.portBase: must be 0 or from %d to %d", minPortBase, maxPortBase)
		}
	}
	return nil
}

// countSetting reads a setting that counts replicas; it is 0 when the key is absent.
func countSetting(settings map[string]any, key string) (int, error) {
	v, ok := settings[key]
	if !ok {
		return 0, nil
	}
	n, isInt := wholeNumber(v)
	if !isInt || n < 1 {
		return 0, fmt.Errorf("settings.%s: must be a whole number of at least 1", key)
	}
	return n, nil
}

// wholeNumber reads an integer from a decoded JSON value.
func wholeNumber(v any) (int, bool) {
	switch n := v.(type) {
	case float64:
		if n != math.Trunc(n) || math.Abs(n) > math.MaxInt32 {
			return 0, false
		}
		return int(n), true
	case int:
		return n, true
	}
	return 0, false
}

// NodeName is the container name of a node of a Docker cluster: <cluster>-c<id> for a
// controller, <cluster>-cb<id> for a combined node and <cluster>-b<id> for a broker.
func NodeName(cluster, role string, id int32) string {
	switch role {
	case RoleController:
		return fmt.Sprintf("%s-c%d", cluster, id)
	case RoleCombined:
		return fmt.Sprintf("%s-cb%d", cluster, id)
	}
	return fmt.Sprintf("%s-b%d", cluster, id)
}

// RandomUUID returns a Kafka-style UUID string. Like Kafka's Uuid.randomUuid, it never starts
// with "-", which command-line parsers read as an option.
func RandomUUID() string {
	b := make([]byte, 16)
	for {
		_, _ = rand.Read(b)
		if s := base64.RawURLEncoding.EncodeToString(b); !strings.HasPrefix(s, "-") {
			return s
		}
	}
}

// managed are the nodes of a cluster. controllers are the voters, controller and combined nodes,
// and brokers the broker and combined nodes, so a combined node is in both.
type managed struct {
	nodes       []*store.Node
	controllers []*store.Node
	brokers     []*store.Node
}

func (m *Manager) managedNodes(ctx context.Context, clusterID string) (managed, error) {
	nodes, err := m.Store.ListNodes(ctx, clusterID)
	if err != nil {
		return managed{}, err
	}
	return classify(nodes), nil
}

// classify sorts the nodes of a cluster into controllers and brokers, each ordered by node id.
func classify(nodes []*store.Node) managed {
	out := managed{nodes: nodes}
	for _, n := range nodes {
		if n.KafkaNodeID == nil {
			continue
		}
		if runsController(n.Role) {
			out.controllers = append(out.controllers, n)
		}
		if runsBroker(n.Role) {
			out.brokers = append(out.brokers, n)
		}
	}
	byID := func(ns []*store.Node) {
		sort.Slice(ns, func(i, j int) bool { return *ns[i].KafkaNodeID < *ns[j].KafkaNodeID })
	}
	byID(out.controllers)
	byID(out.brokers)
	return out
}

// quorumBootstrap lists controller endpoints for controller.quorum.bootstrap.servers.
func quorumBootstrap(hosts []string, port int) string {
	var parts []string
	for _, h := range hosts {
		parts = append(parts, net.JoinHostPort(h, strconv.Itoa(port)))
	}
	return strings.Join(parts, ",")
}

// controllerPortOf is the port of the controller listener of a cluster.
func controllerPortOf(s Settings, docker bool) int {
	return listenersOf(s, docker).Controller.Port
}

// brokerAddress is how the server reaches a managed broker on the listener it registers on:
// Docker lab nodes publish that listener on localhost, and a server in a container on the lab
// network reaches it by container name; agent nodes are reached at their advertised host.
func (m *Manager) brokerAddress(s Settings, docker bool, host string, id int32) string {
	if docker && !m.Cfg.ServerInContainer {
		return fmt.Sprintf("localhost:%d", s.PortBase+int(id))
	}
	reg, _ := listenersOf(s, docker).registration(securityOf(s).Certificates != CertificatesNodes)
	return net.JoinHostPort(host, strconv.Itoa(reg.Port))
}

// controllerAddress is how the server reaches the controller of a managed controller or combined
// node directly.
func (m *Manager) controllerAddress(s Settings, docker bool, role, host string, id int32) string {
	if docker && !m.Cfg.ServerInContainer {
		return fmt.Sprintf("localhost:%d", controllerPort(s, role, id))
	}
	return net.JoinHostPort(host, strconv.Itoa(controllerPortOf(s, docker)))
}

// controllerPort is the port on localhost that publishes the controller listener of a node of a
// Docker cluster. A combined node publishes its client listener at port base + node id, as
// brokers do, so its controller listener moves 900 ports up, past the ids brokers get.
func controllerPort(s Settings, role string, id int32) int {
	if role == RoleCombined {
		return s.PortBase + 900 + int(id)
	}
	return s.PortBase + int(id)
}

// nodeDirs are the directories in the configuration of a node: log.dirs, metadata.log.dir and
// LOG_DIR.
type nodeDirs struct {
	data []string
	// metadata is empty when the metadata log lives in the first data directory.
	metadata string
	// logs is LOG_DIR; empty leaves it to the agent.
	logs string
}

// defaultDirs are the directories of Docker nodes and of agents that report none.
var defaultDirs = nodeDirs{data: []string{defaultDataDir}}

// ReportedPaths are the Kafka directories that the agent of node n reports; false for agents
// before 0.5.0.
func ReportedPaths(n *store.Node) (agentcfg.HostPaths, bool) {
	var st struct {
		Paths *agentcfg.HostPaths `json:"paths"`
	}
	if json.Unmarshal(n.Status, &st) != nil || st.Paths == nil {
		return agentcfg.HostPaths{}, false
	}
	return *st.Paths, true
}

// dirsOf returns the directories of node n from what its agent reports: all of them from agents
// from 0.5.0, the data directory from agents from 0.3.2, else defaultDirs. Docker nodes keep their
// data volume at defaultDataDir. log.dirs lists the data directories that move-log-dirs chose
// among the reported ones when it chose some.
func dirsOf(docker bool, n *store.Node) (nodeDirs, error) {
	var st struct {
		KafkaDataDir string `json:"kafkaDataDir"`
	}
	reported, hasPaths := ReportedPaths(n)
	d := nodeDirs{}
	switch {
	case len(n.LogDirs) > 0:
		for _, dir := range n.LogDirs {
			if !slices.Contains(reported.DataDirs, dir) {
				return nodeDirs{}, fmt.Errorf("log.dirs of %s lists %s, which its agent no longer reports as a data directory: "+
					"give the host that directory again (BROKERIUM_AGENT_KAFKA_DATA_DIRS of the install script) or move the replicas off it",
					n.Name, dir)
			}
		}
		d.data = slices.Clone(n.LogDirs)
		if !docker {
			d.metadata, d.logs = reported.MetadataDir, reported.LogDir
		}
	case docker || json.Unmarshal(n.Status, &st) != nil:
		return defaultDirs, nil
	case hasPaths && len(reported.DataDirs) > 0:
		d = nodeDirs{data: reported.DataDirs, metadata: reported.MetadataDir, logs: reported.LogDir}
	case st.KafkaDataDir != "":
		d.data = []string{st.KafkaDataDir}
	default:
		return defaultDirs, nil
	}
	for _, dir := range append(slices.Clone(d.data), d.metadata, d.logs) {
		if dir == "" {
			continue
		}
		if err := agentcfg.ValidateDataDir(dir); err != nil {
			return nodeDirs{}, fmt.Errorf("the agent of %s reports a directory Brokerium cannot configure: %w", n.Name, err)
		}
	}
	return d, nil
}

// nodeRender is what renderServer needs to know about a node.
type nodeRender struct {
	settings Settings
	docker   bool
	role     string
	// host is the container name of a Docker node and the advertised host of an agent node.
	host string
	// bind is the address the listeners of an agent node bind to; empty for 0.0.0.0.
	bind       string
	dirs       nodeDirs
	id         int32
	rack       string
	quorumKind string
	// quorum is either a bootstrap server list (dynamic) or a voters string (static).
	quorum string
	// security is the material of clusters with TLS or SASL listeners; nil for the others.
	security *renderSecurity
}

// renderSecurity is the security material that the server.properties of a node refer to.
type renderSecurity struct {
	// tlsDir is the directory of node.pem and ca.pem on the node.
	tlsDir string
	// adminPassword and brokerPassword are the passwords of AdminUser and BrokerUser, users the
	// passwords of the users of the cluster.
	adminPassword, brokerPassword string
	users                         map[string]string
	// nodePrincipals are the principals of the certificates of the nodes, adminPrincipal the one
	// of the client certificate of Brokerium; empty without one.
	nodePrincipals []string
	adminPrincipal string
}

// Names of the PEM files of TLS listeners in the managed directory of an agent: the key with the
// certificate and its chain, and the CA certificates the listeners trust.
const (
	tlsDir         = "tls"
	keystoreFile   = "node.pem"
	truststoreFile = "ca.pem"
)

// renderServer builds server.properties for a node before the configuration of its cluster is
// applied (see configure): the keys Brokerium owns and its defaults. It returns the keys that hold
// secrets apart. Docker lab nodes publish the listener Brokerium registers on a second time, as
// EXTERNAL on localhost; agent nodes advertise their listeners on their host. Combined nodes have
// the client listeners of a broker and the controller listener of a controller.
func renderServer(r nodeRender) (props, secret map[string]string) {
	s, dirs := r.settings, r.dirs
	p := map[string]string{
		"node.id":  strconv.Itoa(int(r.id)),
		"log.dirs": strings.Join(dirs.data, ","),
		// ACLs are enforced once defined; without authentication access stays open, and the
		// PLAINTEXT principal remains a super user.
		"authorizer.class.name":          "org.apache.kafka.metadata.authorizer.StandardAuthorizer",
		"allow.everyone.if.no.acl.found": "true",
		"super.users":                    "User:ANONYMOUS",
	}
	if dirs.metadata != "" {
		p["metadata.log.dir"] = dirs.metadata
	}
	for k, d := range defaultsFor(s, r.docker, r.role) {
		p[k] = d.Value
	}
	if r.quorumKind == "static" {
		p["controller.quorum.voters"] = r.quorum
	} else {
		p["controller.quorum.bootstrap.servers"] = r.quorum
	}
	if r.rack != "" && runsBroker(r.role) {
		p["broker.rack"] = r.rack
	}
	ls, sec := listenersOf(s, r.docker), securityOf(s)
	canIssue := sec.Certificates != CertificatesNodes
	bind := cmp.Or(r.bind, "0.0.0.0")
	ctlBind := bind
	if r.docker {
		ctlBind = r.host
	}
	var names, controller, controllerBind, protocolMap []string
	for _, ctl := range ls.controllers() {
		port := strconv.Itoa(ctl.Port)
		names = append(names, ctl.Name)
		controller = append(controller, ctl.Name+"://"+net.JoinHostPort(r.host, port))
		controllerBind = append(controllerBind, ctl.Name+"://"+net.JoinHostPort(ctlBind, port))
		protocolMap = append(protocolMap, ctl.Name+":"+ctl.Protocol)
	}
	p["controller.listener.names"] = strings.Join(names, ",")
	if r.role == RoleController {
		p["process.roles"] = "controller"
		p["listeners"] = strings.Join(controllerBind, ",")
		p["advertised.listeners"] = strings.Join(controller, ",")
	} else {
		var listeners, advertised []string
		for _, l := range ls.Clients {
			port := strconv.Itoa(l.Port)
			listeners = append(listeners, l.Name+"://"+net.JoinHostPort(bind, port))
			advertised = append(advertised, l.Name+"://"+net.JoinHostPort(r.host, port))
			protocolMap = append(protocolMap, l.Name+":"+l.Protocol)
		}
		if r.docker {
			port := s.PortBase + int(r.id)
			listeners = append(listeners, fmt.Sprintf("%s://0.0.0.0:%d", externalListener, port))
			advertised = append(advertised, fmt.Sprintf("%s://localhost:%d", externalListener, port))
			protocolMap = append(protocolMap, externalListener+":"+ls.published(canIssue).Protocol)
		}
		p["process.roles"] = "broker"
		if r.role == RoleCombined {
			p["process.roles"] = "broker,controller"
			listeners = append(listeners, controllerBind...)
			advertised = append(advertised, controller...)
		}
		p["listeners"] = strings.Join(listeners, ",")
		p["advertised.listeners"] = strings.Join(advertised, ",")
		p["inter.broker.listener.name"] = ls.InterBroker
	}
	p["listener.security.protocol.map"] = strings.Join(protocolMap, ",")
	secret = map[string]string{}
	if r.security != nil {
		renderSecurityKeys(p, secret, r, ls, sec)
	}
	return p, secret
}

// renderSecurityKeys sets the TLS, SASL and authorization keys of the listeners of a node.
func renderSecurityKeys(p, secret map[string]string, r nodeRender, ls Listeners, sec Security) {
	m := r.security
	canIssue := sec.Certificates != CertificatesNodes
	ib := ls.interBroker()
	for _, l := range ls.node(r.role, r.docker, canIssue) {
		prefix := "listener.name." + strings.ToLower(l.Name) + "."
		if l.tls() {
			p[prefix+"ssl.keystore.type"] = "PEM"
			p[prefix+"ssl.keystore.location"] = path.Join(m.tlsDir, keystoreFile)
			p[prefix+"ssl.truststore.type"] = "PEM"
			p[prefix+"ssl.truststore.location"] = path.Join(m.tlsDir, truststoreFile)
			p[prefix+"ssl.client.auth"] = l.clientAuth()
		}
		if !l.sasl() {
			continue
		}
		p[prefix+"sasl.enabled.mechanisms"] = strings.Join(l.Mechanisms, ",")
		for _, mech := range l.Mechanisms {
			// The nodes log in on the inter-broker listener with its mechanism and on the
			// controller listener with PLAIN.
			controller := ls.isController(l.Name)
			client := (l.Name == ib.Name && mech == ib.mechanism()) || controller
			secret[prefix+strings.ToLower(mech)+".sasl.jaas.config"] = jaas(mech, client, controller, m)
		}
	}
	if ib.sasl() && runsBroker(r.role) {
		p["sasl.mechanism.inter.broker.protocol"] = ib.mechanism()
	}
	if ls.Controller.sasl() {
		p["sasl.mechanism.controller.protocol"] = MechanismPlain
	}
	if !ls.usesSASL() && !ls.nodeCertificates() && !ls.authenticated() && ls.Transition == nil {
		return
	}
	var supers []string
	for _, kind := range ls.superUsers(canIssue) {
		switch kind {
		case superAnonymous:
			supers = append(supers, "User:ANONYMOUS")
		case superAdmin:
			supers = append(supers, "User:"+AdminUser)
		case superBroker:
			supers = append(supers, "User:"+BrokerUser)
		case superAdminCertificate:
			if m.adminPrincipal != "" {
				supers = append(supers, m.adminPrincipal)
			}
		case superNodeCertificates:
			supers = append(supers, m.nodePrincipals...)
		}
	}
	p["super.users"] = strings.Join(slices.Compact(supers), ";")
	if ls.authenticated() && !sec.AllowEveryoneIfNoACL {
		p["allow.everyone.if.no.acl.found"] = "false"
	}
}

// jaas is the JAAS configuration of a SASL mechanism of a listener. PLAIN checks the passwords of
// its users: Brokerium and the users of the cluster on client listeners, Brokerium and the nodes on
// controller listeners. client adds the credentials the nodes log in with.
func jaas(mech string, client, controller bool, m *renderSecurity) string {
	var b strings.Builder
	if mech == MechanismPlain {
		b.WriteString("org.apache.kafka.common.security.plain.PlainLoginModule required")
	} else {
		b.WriteString("org.apache.kafka.common.security.scram.ScramLoginModule required")
	}
	if client {
		fmt.Fprintf(&b, ` username="%s" password="%s"`, BrokerUser, m.brokerPassword)
	}
	if mech == MechanismPlain {
		users := map[string]string{AdminUser: m.adminPassword}
		if client {
			users[BrokerUser] = m.brokerPassword
		}
		if !controller {
			maps.Copy(users, m.users)
		}
		for _, u := range slices.Sorted(maps.Keys(users)) {
			fmt.Fprintf(&b, ` user_%s="%s"`, u, users[u])
		}
	}
	b.WriteString(";")
	return b.String()
}
