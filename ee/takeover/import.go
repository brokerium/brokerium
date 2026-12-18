// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package takeover

import (
	"cmp"
	"fmt"
	"maps"
	"net"
	"path"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/kafkaconfig"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/store"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// candidate is an adopted node to take over with what its agent found.
type candidate struct {
	node *store.Node
	in   *agentv1.KafkaInspection
}

// importInput is what the import of adopted nodes starts from.
type importInput struct {
	cluster *store.Cluster
	// list holds every node of the cluster; managed are those Brokerium runs already.
	list     []*store.Node
	taking   []candidate
	stored   *store.KafkaConfiguration
	exporter *store.JMXExporter
}

// imported is the result of the import: what the takeover saves before it switches the nodes.
type imported struct {
	settings nodes.Settings
	// changed are the keys of the settings that the takeover saves.
	changed map[string]any
	config  *store.KafkaConfiguration
	// hosts are the advertised hosts of the nodes that change, by agent node id.
	hosts map[string]string
	// exporter is the JMX exporter that the cluster gets; nil keeps the one it has.
	exporter *store.JMXExporter
	version  string
	warnings []string
}

// Kafka defaults that the import needs when a file sets no value.
const (
	defaultInterBrokerProtocol = "PLAINTEXT"
	defaultHeap                = "-Xmx1G -Xms1G"
)

// defaultProtocolMap is listener.security.protocol.map of Kafka.
var defaultProtocolMap = map[string]string{"PLAINTEXT": "PLAINTEXT", "SSL": "SSL", "SASL_PLAINTEXT": "SASL_PLAINTEXT", "SASL_SSL": "SASL_SSL"}

// performanceDefaults are KAFKA_JVM_PERFORMANCE_OPTS of kafka-run-class.sh, which
// brokerium-kafka.service starts Kafka with.
var performanceDefaults = []string{"-server", "-XX:+UseG1GC", "-XX:MaxGCPauseMillis=20", "-XX:InitiatingHeapOccupancyPercent=35",
	"-XX:+ExplicitGCInvokesConcurrent", "-XX:MaxInlineLevel=15", "-Djava.awt.headless=true"}

var (
	versionRe  = regexp.MustCompile(`^\d+\.\d+\.\d+$`)
	exporterRe = regexp.MustCompile(`^-javaagent:(\S*/)?jmx_prometheus_javaagent[^/]*\.jar=(.+)$`)
)

// endpoint is an entry of listeners or advertised.listeners.
type endpoint struct {
	name, host string
	port       int
}

// parseEndpoints reads NAME://host:port entries; names are upper case as Kafka normalises them.
func parseEndpoints(list string) ([]endpoint, error) {
	var out []endpoint
	for _, e := range strings.Split(list, ",") {
		e = strings.TrimSpace(e)
		if e == "" {
			continue
		}
		name, addr, ok := strings.Cut(e, "://")
		if !ok {
			return nil, fmt.Errorf("listener %q has no NAME://host:port", e)
		}
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("listener %q: %w", e, err)
		}
		p, err := strconv.Atoi(port)
		if err != nil {
			return nil, fmt.Errorf("listener %q: port %q", e, port)
		}
		out = append(out, endpoint{name: strings.ToUpper(name), host: host, port: p})
	}
	return out, nil
}

// protocolMap reads listener.security.protocol.map.
func protocolMap(raw string) map[string]string {
	if strings.TrimSpace(raw) == "" {
		return maps.Clone(defaultProtocolMap)
	}
	out := map[string]string{}
	for _, e := range strings.Split(raw, ",") {
		if name, proto, ok := strings.Cut(strings.TrimSpace(e), ":"); ok {
			out[strings.ToUpper(name)] = strings.ToUpper(proto)
		}
	}
	return out
}

// nodeListeners is what the configuration of one node says about the listener model.
type nodeListeners struct {
	clients     []nodes.Listener
	interBroker string
	// controllerPort is the port of CONTROLLER on controllers and combined nodes, else 0.
	controllerPort int
	bind           string
	host           string
}

// listenersOf maps the listeners of a node to the listener model (ADR 0026): PLAINTEXT client
// listeners, the inter-broker listener and the controller listener CONTROLLER, the address they
// bind to and the host they advertise.
func listenersOf(n *store.Node, props map[string]string, warn func(string)) (nodeListeners, error) {
	var out nodeListeners
	listeners, err := parseEndpoints(props["listeners"])
	if err != nil {
		return out, err
	}
	if len(listeners) == 0 {
		return out, fmt.Errorf("%s sets no listeners", n.Name)
	}
	advertised, err := parseEndpoints(props["advertised.listeners"])
	if err != nil {
		return out, err
	}
	protocols := protocolMap(props["listener.security.protocol.map"])
	controllers := strings.Split(strings.ToUpper(strings.ReplaceAll(props["controller.listener.names"], " ", "")), ",")
	if len(controllers) != 1 || controllers[0] != nodes.ControllerListener {
		return out, fmt.Errorf("the controller listener of %s is %q; Brokerium calls it %s, so rename it first", n.Name,
			props["controller.listener.names"], nodes.ControllerListener)
	}
	out.interBroker = strings.ToUpper(cmp.Or(props["inter.broker.listener.name"], props["security.inter.broker.protocol"], defaultInterBrokerProtocol))
	var binds, hosts []string
	for _, l := range listeners {
		proto, ok := protocols[l.name]
		switch {
		case !ok:
			return out, fmt.Errorf("listener %s of %s is not in listener.security.protocol.map", l.name, n.Name)
		case proto != kafka.ProtocolPlaintext:
			return out, fmt.Errorf("listener %s of %s uses %s: a takeover keeps PLAINTEXT listeners only, since the certificates and users of TLS "+
				"and SASL do not move into Brokerium yet", l.name, n.Name, proto)
		}
		if l.name == nodes.ControllerListener {
			out.controllerPort = l.port
		} else {
			out.clients = append(out.clients, nodes.Listener{Name: l.name, Port: l.port, Protocol: proto})
		}
		binds = append(binds, l.host)
		host := l.host
		if i := slices.IndexFunc(advertised, func(a endpoint) bool { return a.name == l.name }); i >= 0 {
			host = advertised[i].host
		} else if len(advertised) > 0 {
			if l.name != nodes.ControllerListener {
				warn(fmt.Sprintf("%s does not advertise its listener %s; it advertises every listener once it is taken over", n.Name, l.name))
			}
			continue
		}
		if (l.name != nodes.ControllerListener || n.Role == nodes.RoleController) && host != "" && host != "0.0.0.0" {
			hosts = append(hosts, host)
		}
	}
	if out.bind, err = bindOf(n, binds, warn); err != nil {
		return out, err
	}
	slices.Sort(hosts)
	if hosts = slices.Compact(hosts); len(hosts) > 1 {
		return out, fmt.Errorf("%s advertises its listeners on several hosts (%s); Brokerium advertises one host per node", n.Name, strings.Join(hosts, ", "))
	}
	if len(hosts) == 1 {
		out.host = hosts[0]
	}
	return out, nil
}

// bindOf is the address the listeners of node n bind to in the model: empty for 0.0.0.0, or one of
// the addresses its agent reports.
func bindOf(n *store.Node, binds []string, warn func(string)) (string, error) {
	slices.Sort(binds)
	binds = slices.Compact(binds)
	bind := binds[0]
	if len(binds) > 1 {
		warn(fmt.Sprintf("the listeners of %s bind to %s; they all bind to %s once it is taken over", n.Name, strings.Join(binds, ", "), cmp.Or(bind, "0.0.0.0")))
	}
	switch {
	case bind == "" || bind == "0.0.0.0":
		return "", nil
	case slices.Contains(addressesOf(n), bind):
		return bind, nil
	}
	warn(fmt.Sprintf("the listeners of %s bind to %s, which is no address its agent reports; they bind to 0.0.0.0 once it is taken over", n.Name, bind))
	return "", nil
}

// addressesOf are the addresses in the host facts of a node.
func addressesOf(n *store.Node) []string {
	var facts struct {
		Addresses []string `json:"addresses"`
	}
	_ = jsonUnmarshal(n.HostFacts, &facts)
	return facts.Addresses
}

// quorum is the quorum configuration of one node.
type quorum struct {
	kind   string
	voters map[int32]string
	port   int
}

// quorumOf reads controller.quorum.voters (static) or controller.quorum.bootstrap.servers.
func quorumOf(n *store.Node, props map[string]string) (quorum, error) {
	q := quorum{kind: "dynamic", voters: map[int32]string{}}
	entries := props["controller.quorum.bootstrap.servers"]
	if v := strings.TrimSpace(props["controller.quorum.voters"]); v != "" {
		q.kind, entries = "static", v
	}
	for _, e := range strings.Split(entries, ",") {
		e = strings.TrimSpace(e)
		if e == "" {
			continue
		}
		addr := e
		if q.kind == "static" {
			id, rest, ok := strings.Cut(e, "@")
			v, err := strconv.ParseInt(id, 10, 32)
			if !ok || err != nil {
				return q, fmt.Errorf("controller.quorum.voters of %s: %q is no id@host:port", n.Name, e)
			}
			addr = rest
			host, _, _ := net.SplitHostPort(rest)
			q.voters[int32(v)] = host
		}
		_, port, err := net.SplitHostPort(addr)
		if err != nil {
			return q, fmt.Errorf("the quorum of %s: %w", n.Name, err)
		}
		p, _ := strconv.Atoi(port)
		if q.port != 0 && q.port != p {
			return q, fmt.Errorf("the controllers of %s listen on several ports", n.Name)
		}
		q.port = p
	}
	if q.port == 0 {
		return q, fmt.Errorf("%s sets neither controller.quorum.voters nor controller.quorum.bootstrap.servers", n.Name)
	}
	return q, nil
}

// exporterOf maps the JMX exporter javaagent of a node to the exporter of a cluster (ADR 0024).
func exporterOf(n *store.Node, agents []string, warn func(string)) *store.JMXExporter {
	var out *store.JMXExporter
	for _, a := range agents {
		m := exporterRe.FindStringSubmatch(a)
		if m == nil {
			warn(fmt.Sprintf("the javaagent %s of %s is not kept: Brokerium runs only the Prometheus JMX exporter", a, n.Name))
			continue
		}
		parts := strings.Split(m[2], ":")
		if len(parts) < 2 {
			warn(fmt.Sprintf("the JMX exporter of %s has no port in %s and is not kept", n.Name, a))
			continue
		}
		host, port := "", parts[0]
		if len(parts) >= 3 {
			host, port = parts[0], parts[1]
		}
		p, err := strconv.Atoi(port)
		if err != nil {
			warn(fmt.Sprintf("the JMX exporter of %s has no port in %s and is not kept", n.Name, a))
			continue
		}
		e := &store.JMXExporter{ClusterID: ptrValue(n.ClusterID), Version: nodes.JMXExporter.Version, Port: p, Bind: store.ExporterBindAll}
		if host != "" && host != "0.0.0.0" {
			e.Bind = store.ExporterBindNode
		}
		out = e
		warn(fmt.Sprintf("%s runs the JMX exporter %s on port %d with its own rules; once taken over, it runs the exporter %s of Brokerium "+
			"on that port with the rules of Brokerium, so metric names may change", n.Name, path.Base(strings.SplitN(a, "=", 2)[0]), p, e.Version))
	}
	return out
}

func ptrValue(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// heapOf keeps the -Xms and -Xmx options of KAFKA_HEAP_OPTS.
func heapOf(n *store.Node, opts string, warn func(string)) string {
	var keep, drop []string
	for _, f := range strings.Fields(opts) {
		if agentcfg.ValidateHeap(f) == nil {
			keep = append(keep, f)
		} else {
			drop = append(drop, f)
		}
	}
	if len(drop) > 0 {
		warn(fmt.Sprintf("KAFKA_HEAP_OPTS of %s keeps %s; %s are not kept", n.Name, cmp.Or(strings.Join(keep, " "), "the default heap"), strings.Join(drop, " ")))
	}
	return cmp.Or(strings.Join(keep, " "), defaultHeap)
}

// jvmWarnings name the options of the Kafka process that brokerium-kafka.service does not start it
// with: other KAFKA_OPTS than the exporter, other performance options and remote JMX.
func jvmWarnings(n *store.Node, jvm *agentv1.JvmOptions, warn func(string)) {
	var opts []string
	for _, f := range strings.Fields(jvm.GetKafkaOpts()) {
		if !strings.HasPrefix(f, "-javaagent:") {
			opts = append(opts, f)
		}
	}
	if len(opts) > 0 {
		warn(fmt.Sprintf("KAFKA_OPTS %s of %s are not kept", strings.Join(opts, " "), n.Name))
	}
	var perf []string
	for _, f := range strings.Fields(jvm.GetPerformanceOpts()) {
		if !slices.Contains(performanceDefaults, f) {
			perf = append(perf, f)
		}
	}
	if len(perf) > 0 {
		warn(fmt.Sprintf("KAFKA_JVM_PERFORMANCE_OPTS %s of %s are not kept: brokerium-kafka.service starts Kafka with those of kafka-run-class.sh",
			strings.Join(perf, " "), n.Name))
	}
	if slices.ContainsFunc(jvm.GetOther(), func(o string) bool { return strings.HasPrefix(o, "-Dcom.sun.management.jmxremote.port=") }) {
		warn(fmt.Sprintf("remote JMX of %s is not kept; the JMX exporter serves its metrics", n.Name))
	}
}

// generic are the entries of a node file that the configuration of the cluster holds: neither keys
// Brokerium owns nor secrets.
func generic(props map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range props {
		if _, owned := nodes.Owned(k); !owned {
			out[k] = v
		}
	}
	return out
}

// importNodes turns what the agents of adopted nodes found into the settings, the listener model
// and the configuration of the cluster (ADR 0028), keeping every key of their files.
func importNodes(in importInput) (*imported, error) {
	out := &imported{hosts: map[string]string{}}
	warn := func(w string) {
		if !slices.Contains(out.warnings, w) {
			out.warnings = append(out.warnings, w)
		}
	}
	taking := map[string]bool{}
	for _, c := range in.taking {
		taking[c.node.ID] = true
	}
	var managed []*store.Node
	for _, n := range in.list {
		if n.KafkaNodeID != nil && n.Role != "" && !nodes.Adopted(n) && !taking[n.ID] {
			managed = append(managed, n)
		}
	}
	s := nodes.ClusterSettings(in.cluster)
	_, _, chosen := nodes.ClusterListeners(in.cluster)
	first := len(managed) == 0
	var model *nodes.Listeners
	if chosen || !first {
		ls, _, _ := nodes.ClusterListeners(in.cluster)
		model = &ls
	}
	var q *quorum
	heaps := map[string]string{}
	values := map[string]map[string]string{}
	for _, c := range in.taking {
		n, ins := c.node, c.in
		props := ins.GetProperties()
		if err := checkNode(n, ins, props); err != nil {
			return nil, err
		}
		if out.version == "" {
			out.version = ins.GetKafkaVersion()
		} else if out.version != ins.GetKafkaVersion() {
			return nil, fmt.Errorf("%s runs Kafka %s and others %s: run one release on every node first", n.Name, ins.GetKafkaVersion(), out.version)
		}
		nl, err := listenersOf(n, props, warn)
		if err != nil {
			return nil, err
		}
		nq, err := quorumOf(n, props)
		if err != nil {
			return nil, err
		}
		if q == nil {
			q = &nq
		} else if q.kind != nq.kind {
			return nil, fmt.Errorf("%s has a %s quorum and other nodes a %s one", n.Name, nq.kind, q.kind)
		}
		if nl.controllerPort != 0 && nl.controllerPort != nq.port {
			return nil, fmt.Errorf("the controller listener of %s is on port %d, its quorum on %d", n.Name, nl.controllerPort, nq.port)
		}
		model, err = mergeListeners(model, n, nl, nq.port)
		if err != nil {
			return nil, err
		}
		host := nl.host
		if host == "" && n.Role == nodes.RoleController {
			host = nq.voters[*n.KafkaNodeID]
		}
		if host != "" && host != nodes.HostOf(n) {
			if err := agentcfg.ValidateHost(host); err != nil {
				return nil, fmt.Errorf("the advertised host of %s: %w", n.Name, err)
			}
			out.hosts[n.ID] = host
		}
		role := nodes.RoleBroker
		if n.Role == nodes.RoleController {
			role = nodes.RoleController
		}
		heap := heapOf(n, ins.GetJvm().GetHeapOpts(), warn)
		if h, ok := heaps[role]; !ok {
			heaps[role] = heap
		} else if h != heap {
			warn(fmt.Sprintf("%s ran with the heap %s; nodes of its role get %s, the heap of the first of them", n.Name, heap, h))
		}
		jvmWarnings(n, ins.GetJvm(), warn)
		if e := exporterOf(n, ins.GetJvm().GetJavaAgents(), warn); e != nil {
			switch {
			case in.exporter != nil && in.exporter.Port != e.Port:
				warn(fmt.Sprintf("%s ran the JMX exporter on port %d; the exporter of the cluster runs on port %d", n.Name, e.Port, in.exporter.Port))
			case in.exporter == nil && out.exporter == nil:
				e.ClusterID = in.cluster.ID
				out.exporter = e
			case in.exporter == nil && out.exporter.Port != e.Port:
				warn(fmt.Sprintf("%s ran the JMX exporter on port %d; the exporter of the cluster runs on port %d", n.Name, e.Port, out.exporter.Port))
			}
		} else if in.exporter != nil {
			warn(fmt.Sprintf("%s gets the JMX exporter of the cluster on port %d", n.Name, in.exporter.Port))
		}
		var inert []string
		for _, k := range ins.GetSecretKeys() {
			if _, owned := nodes.Owned(k); owned {
				inert = append(inert, k)
			}
		}
		if len(inert) > 0 {
			warn(fmt.Sprintf("%s of %s belong to TLS and SASL, which its listeners do not use, and are not kept", strings.Join(inert, ", "), n.Name))
		}
		values[n.ID] = generic(props)
		if err := agentcfg.Validate(values[n.ID], ""); err != nil {
			return nil, fmt.Errorf("the server.properties of %s: %w", n.Name, err)
		}
	}
	if err := checkVoters(in.list, q); err != nil {
		return nil, err
	}
	changed := map[string]any{}
	if first {
		s.KafkaVersion, s.Quorum = out.version, q.kind
		changed["kafkaVersion"], changed["quorum"] = s.KafkaVersion, s.Quorum
		if id := clusterIDOf(in.taking); id != "" {
			s.KafkaClusterID, changed["kafkaClusterId"] = id, id
		}
		for role, key := range map[string]string{nodes.RoleBroker: "brokerHeap", nodes.RoleController: "controllerHeap"} {
			if h, ok := heaps[role]; ok {
				changed[key] = h
				if role == nodes.RoleBroker {
					s.BrokerHeap = h
				} else {
					s.ControllerHeap = h
				}
			}
		}
		rf, minISR := replicationOf(in.taking)
		s.ReplicationFactor, s.MinISR = rf, minISR
		changed["replicationFactor"], changed["minIsr"] = rf, minISR
	} else {
		if s.Quorum != q.kind {
			return nil, fmt.Errorf("the cluster has a %s quorum and the nodes to take over a %s one", s.Quorum, q.kind)
		}
		if s.KafkaVersion != out.version {
			warn(fmt.Sprintf("the nodes run Kafka %s and the cluster is recorded with %s", out.version, s.KafkaVersion))
		}
	}
	if model != nil && (!first || !sameListeners(*model, nodes.DefaultListeners(false)) || len(model.Bind) > 0) {
		s.Listeners = model
		changed["listeners"] = model
	}
	out.settings, out.changed = s, changed
	cat, exact := kafkaconfig.For(out.version)
	if !exact {
		warn(fmt.Sprintf("Brokerium has no catalog of the configuration of Kafka %s; the defaults of %s fill in the keys the files do not set", out.version, cat.Version))
	}
	out.config = configurationOf(in, out, values, cat, first, warn)
	return out, nil
}

// checkNode refuses an adopted node that a takeover cannot move as it runs.
func checkNode(n *store.Node, ins *agentv1.KafkaInspection, props map[string]string) error {
	id := strconv.Itoa(int(*n.KafkaNodeID))
	role, _ := adoptedRole(props["process.roles"])
	switch {
	case ins.GetProcess().GetPid() == 0:
		return fmt.Errorf("no Kafka runs on %s", n.Name)
	case !ins.GetAgentUnit() && ins.GetTakeoverUnit() == "":
		return fmt.Errorf("the install script did not let the agent of %s stop the operator's unit: run it again with "+
			"BROKERIUM_AGENT_TAKEOVER_UNIT set to the unit that runs Kafka, such as kafka.service", n.Name)
	case !ins.GetAgentUnit() && ins.GetUnit().GetMainPid() == 0:
		return fmt.Errorf("the Kafka of %s does not run under %s", n.Name, ins.GetTakeoverUnit())
	case !versionRe.MatchString(ins.GetKafkaVersion()):
		return fmt.Errorf("the agent of %s finds no Kafka release in %s", n.Name, cmp.Or(ins.GetKafkaHome(), "the installation of the process"))
	case ins.GetProcess().GetMixedVersions():
		return fmt.Errorf("the class path of Kafka on %s holds jars of several Kafka releases", n.Name)
	case props["zookeeper.connect"] != "":
		return fmt.Errorf("%s runs with ZooKeeper; a takeover needs KRaft", n.Name)
	case cmp.Or(props["node.id"], props["broker.id"]) != id:
		return fmt.Errorf("%s runs node %s, but Brokerium knows it as node %s", n.Name, cmp.Or(props["node.id"], props["broker.id"]), id)
	case role != n.Role:
		return fmt.Errorf("%s runs process.roles=%s, but Brokerium knows it as %s", n.Name, props["process.roles"], n.Role)
	case !ins.GetAgentUnit() && ins.GetProcess().GetUser() != "" && ins.GetProcess().GetUser() != ins.GetKafkaUser():
		return fmt.Errorf("the Kafka of %s runs as %s, while brokerium-kafka.service runs it as %s: run it as %s first, which must own its data directories",
			n.Name, ins.GetProcess().GetUser(), ins.GetKafkaUser(), ins.GetKafkaUser())
	}
	if want := reportedDirs(n); len(want) > 0 && !slices.Equal(want, ins.GetDataDirs()) {
		return fmt.Errorf("the Kafka of %s runs with %s, whose data directories %s are not those of the configuration the agent adopted (%s): "+
			"set BROKERIUM_AGENT_KAFKA_CONFIG=%s and run the install script again", n.Name, ins.GetConfigPath(),
			strings.Join(ins.GetDataDirs(), ","), strings.Join(want, ","), ins.GetConfigPath())
	}
	return nil
}

// adoptedRole maps process.roles to a role of Brokerium.
func adoptedRole(roles string) (string, bool) {
	parts := strings.Split(strings.ReplaceAll(roles, " ", ""), ",")
	slices.Sort(parts)
	switch strings.Join(parts, ",") {
	case "broker":
		return nodes.RoleBroker, true
	case "controller":
		return nodes.RoleController, true
	case "broker,controller":
		return nodes.RoleCombined, true
	}
	return "", false
}

// reportedDirs are the data directories that the agent of node n reports.
func reportedDirs(n *store.Node) []string {
	var st struct {
		Paths struct {
			DataDirs []string `json:"dataDirs"`
		} `json:"paths"`
	}
	_ = jsonUnmarshal(n.Status, &st)
	return st.Paths.DataDirs
}

// mergeListeners adds the listeners of one node to the model of the cluster; all nodes must agree.
func mergeListeners(model *nodes.Listeners, n *store.Node, nl nodeListeners, controllerPort int) (*nodes.Listeners, error) {
	if model == nil {
		model = &nodes.Listeners{Controller: nodes.Listener{Name: nodes.ControllerListener, Port: controllerPort, Protocol: kafka.ProtocolPlaintext}}
	}
	if model.Controller.Port != controllerPort {
		return nil, fmt.Errorf("the controllers of %s listen on port %d, those of the cluster on %d", n.Name, controllerPort, model.Controller.Port)
	}
	if n.Role != nodes.RoleController {
		if model.Clients == nil {
			model.Clients, model.InterBroker = nl.clients, nl.interBroker
		}
		if !slices.EqualFunc(model.Clients, nl.clients, sameListener) || model.InterBroker != nl.interBroker {
			return nil, fmt.Errorf("the listeners of %s (%s, inter-broker %s) are not those of the other brokers (%s, inter-broker %s)", n.Name,
				describe(nl.clients), nl.interBroker, describe(model.Clients), model.InterBroker)
		}
	}
	if nl.bind != "" {
		if model.Bind == nil {
			model.Bind = map[string]string{}
		}
		model.Bind[n.ID] = nl.bind
	} else {
		delete(model.Bind, n.ID)
	}
	return model, nil
}

func describe(ls []nodes.Listener) string {
	out := make([]string, 0, len(ls))
	for _, l := range ls {
		out = append(out, fmt.Sprintf("%s %s:%d", l.Name, l.Protocol, l.Port))
	}
	return strings.Join(out, ", ")
}

func sameListener(a, b nodes.Listener) bool {
	return a.Name == b.Name && a.Port == b.Port && a.Protocol == b.Protocol && a.ClientAuth == b.ClientAuth && slices.Equal(a.Mechanisms, b.Mechanisms)
}

func sameListeners(a, b nodes.Listeners) bool {
	return slices.EqualFunc(a.Clients, b.Clients, sameListener) && a.InterBroker == b.InterBroker && sameListener(a.Controller, b.Controller) &&
		maps.Equal(a.Bind, b.Bind)
}

// checkVoters refuses static voters that are not the controllers Brokerium knows: their quorum
// would change.
func checkVoters(list []*store.Node, q *quorum) error {
	if q == nil || q.kind != "static" {
		return nil
	}
	known := map[int32]bool{}
	for _, n := range list {
		if n.KafkaNodeID != nil && (n.Role == nodes.RoleController || n.Role == nodes.RoleCombined) {
			known[*n.KafkaNodeID] = true
		}
	}
	for _, id := range slices.Sorted(maps.Keys(q.voters)) {
		if !known[id] {
			return fmt.Errorf("controller %d in controller.quorum.voters runs on no node of Brokerium: adopt it with brokerium-agent first", id)
		}
	}
	if len(known) != len(q.voters) {
		return fmt.Errorf("the cluster has %d controllers in Brokerium and controller.quorum.voters lists %d", len(known), len(q.voters))
	}
	return nil
}

// clusterIDOf is the cluster id in meta.properties of the nodes.
func clusterIDOf(taking []candidate) string {
	for _, c := range taking {
		var st struct {
			Meta struct {
				ClusterID string `json:"clusterId"`
			} `json:"meta"`
		}
		if jsonUnmarshal(c.node.Status, &st) == nil && st.Meta.ClusterID != "" {
			return st.Meta.ClusterID
		}
	}
	return ""
}

// replicationOf is the replication factor and minimum of in-sync replicas of new topics that the
// brokers run with, by default those of Kafka.
func replicationOf(taking []candidate) (rf, minISR int) {
	rf, minISR = 1, 1
	for _, c := range taking {
		if c.node.Role == nodes.RoleController {
			continue
		}
		props := c.in.GetProperties()
		if v, err := strconv.Atoi(props["default.replication.factor"]); err == nil && v > 0 {
			rf = v
		}
		if v, err := strconv.Atoi(props["min.insync.replicas"]); err == nil && v > 0 {
			minISR = v
		}
		break
	}
	return rf, minISR
}

// configurationOf builds the configuration the takeover saves. The first takeover of a cluster
// puts the values every node has into the part for the whole cluster; every other value that a
// node renders differently from its file goes into the part of the node, which also pins the
// defaults of Kafka where the configuration of the cluster or the defaults of Brokerium would
// change them. Values the configuration of the cluster sets already stay.
func configurationOf(in importInput, out *imported, values map[string]map[string]string, cat *kafkaconfig.Catalog, first bool,
	warn func(string)) *store.KafkaConfiguration {
	cfg := &store.KafkaConfiguration{ClusterID: in.cluster.ID, Cluster: maps.Clone(in.stored.Cluster), Brokers: map[int32]map[string]string{},
		Logging: in.stored.Logging, Revision: in.stored.Revision}
	for id, v := range in.stored.Brokers {
		cfg.Brokers[id] = maps.Clone(v)
	}
	if cfg.Cluster == nil {
		cfg.Cluster = map[string]string{}
	}
	if first && len(cfg.Cluster) == 0 && in.stored.Revision == 0 {
		common := map[string]string{}
		for i, c := range in.taking {
			v := values[c.node.ID]
			if i == 0 {
				common = maps.Clone(v)
				continue
			}
			maps.DeleteFunc(common, func(k, val string) bool { return v[k] != val })
		}
		for k, v := range common {
			if _, known := cat.Key(kafkaconfig.Broker, k); known {
				cfg.Cluster[k] = v
			}
		}
	}
	c := &store.Cluster{ID: in.cluster.ID, Provider: in.cluster.Provider, Settings: out.settings.Map()}
	defaults := nodes.Defaults(c)
	for _, cand := range in.taking {
		id := *cand.node.KafkaNodeID
		own := cfg.Brokers[id]
		if own == nil {
			own = map[string]string{}
		}
		file := values[cand.node.ID]
		rendered := maps.Clone(cfg.Cluster)
		for k, d := range defaults {
			if _, ok := rendered[k]; !ok && appliesTo(k, cand.node.Role) {
				rendered[k] = d.Value
			}
		}
		maps.Copy(rendered, own)
		for _, k := range slices.Sorted(maps.Keys(file)) {
			if _, set := own[k]; set {
				if own[k] != file[k] {
					warn(fmt.Sprintf("%s of %s becomes %s, the value the configuration of the cluster sets for it", k, cand.node.Name, own[k]))
				}
				continue
			}
			if rendered[k] != file[k] {
				own[k] = file[k]
			}
		}
		for _, k := range slices.Sorted(maps.Keys(rendered)) {
			if _, inFile := file[k]; inFile {
				continue
			}
			if _, set := own[k]; set {
				continue
			}
			key, known := cat.Key(kafkaconfig.Broker, k)
			switch {
			case known && key.Default != nil && *key.Default != rendered[k]:
				own[k] = *key.Default
			case !known || key.Default == nil:
				warn(fmt.Sprintf("%s of %s becomes %s: its file sets no value and the catalog of Kafka %s has no default", k, cand.node.Name, rendered[k], cat.Version))
			}
		}
		if len(own) > 0 {
			cfg.Brokers[id] = own
		}
	}
	return cfg
}

// appliesTo reports whether a default of Brokerium for brokers applies to a node of role: the
// defaults of internal topics apply to brokers only.
func appliesTo(key, role string) bool {
	switch key {
	case "default.replication.factor", "min.insync.replicas", "auto.create.topics.enable":
		return true
	}
	return role != nodes.RoleController
}
