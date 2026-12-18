// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

// Package nodes implements node lifecycle operations on clusters whose nodes run
// brokerium-agent: creating clusters, adding and replacing brokers, adding controllers,
// migrating quorums, rolling restarts and upgrades.
package nodes

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/agentgw"
	"github.com/brokerium/brokerium/internal/balancer"
	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/edition"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/kafkacompat"
	"github.com/brokerium/brokerium/internal/kafkatls"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/provider/docker"
	"github.com/brokerium/brokerium/internal/secrets"
	"github.com/brokerium/brokerium/internal/store"
)

// Config holds provider settings.
type Config struct {
	// AgentEndpoint is the address the agents in the containers of Docker clusters dial.
	AgentEndpoint string
	AgentImage    string
	LabNetwork    string
	// ServerInContainer is set when the server runs in a container on LabNetwork; it reaches the
	// nodes of Docker clusters by container name instead of through ports published on localhost.
	ServerInContainer bool
	// KafkaMirror goes into every Kafka install command; agents try it before the Apache mirrors.
	KafkaMirror string
}

// Manager implements ops.NodeManager.
type Manager struct {
	Store    *store.Store
	Gateway  *agentgw.Gateway
	Docker   *docker.Client
	Clusters *cluster.Service
	Log      *slog.Logger
	Cfg      Config
	// DockerClusters tells whether the server offers Docker clusters (ADR 0019).
	DockerClusters *docker.Detector
	// Releases lists the Kafka releases that upgrades offer; nil for the built-in list.
	Releases *kafkacompat.Releases
	// NewClusters checks the Kafka configuration and the cluster id that new clusters start with;
	// nil in Community builds.
	NewClusters NewClusterChecker
	// Box seals the security material of clusters, KafkaCA issues the certificates of their
	// listeners (ADR 0026), CertLifetime is their lifetime; 0 for kafkatls.CertLifetime.
	Box          *secrets.Box
	KafkaCA      *kafkatls.Store
	CertLifetime time.Duration
}

var versionRe = regexp.MustCompile(`^\d+\.\d+\.\d+$`)

// Kafka releases that node lifecycle operations need (ADR 0022): the oldest one bootstrap-cluster
// installs, and the oldest one that migrates a static quorum to a dynamic one (KIP-853).
const (
	minNewClusterVersion = "4.2.0"
	minMigrateVersion    = "4.1.0"
)

// Types lists node lifecycle operation types.
func (m *Manager) Types() []ops.OpType {
	return []ops.OpType{
		{Type: "bootstrap-cluster", Title: "Create cluster nodes", Scope: "cluster", Requires: []string{"restartNodes"},
			AllowUnreachable: true, Plan: m.planBootstrap,
			Description: "Provision controllers, brokers and combined nodes, format their storage and start the cluster."},
		{Type: "add-broker", Title: "Add brokers", Scope: "cluster", Requires: []string{"restartNodes"}, Plan: m.planAddBroker,
			Description: "Provision new brokers, start them and optionally rebalance data onto them."},
		{Type: "replace-broker", Title: "Replace broker", Scope: "broker", Requires: []string{"restartNodes"}, Plan: m.planReplace,
			Description: "Replace a failed broker: same node id on an empty disk, or a new node id with its replicas moved over."},
		{Type: "add-controller", Title: "Add controller", Scope: "controller", Requires: []string{"addControllers"}, Plan: m.planAddController,
			Description: "Provision a controller, let it catch up as an observer, then add it as a voter (KIP-853)."},
		{Type: "migrate-quorum", Title: "Migrate to dynamic quorum", Scope: "cluster", Requires: []string{"migrateQuorum"},
			Irreversible: true, Plan: m.planMigrate,
			Description: "Upgrade kraft.version to 1 and restart every node with controller.quorum.bootstrap.servers (Kafka 4.1+)."},
		{Type: "rolling-restart", Title: "Rolling restart", Scope: "cluster", Requires: []string{"restartNodes"}, Plan: m.planRestart,
			Description: "Restart nodes one at a time with health checks: controllers and combined nodes first (leader last), then brokers."},
		{Type: "rolling-upgrade", Title: "Rolling upgrade", Scope: "cluster", Requires: []string{"upgradeVersion"}, Plan: m.planUpgrade,
			Description: "Install a new Kafka version and restart nodes on it one at a time; finalize separately."},
		{Type: "destroy-cluster", Title: "Delete cluster nodes", Scope: "cluster", Requires: []string{"provisionNodes"},
			Irreversible: true, AllowUnreachable: true, Plan: m.planDestroy,
			Description: "Stop every node and delete its container and volumes, data included. The cluster record stays until you remove it."},
		{Type: "scale-node-pool", Title: "Scale node pool", Scope: "cluster", Requires: []string{"scaleNodePools"}, Plan: m.planScalePool,
			Description: "Change the replicas of a Strimzi broker node pool: rebalance onto new brokers, or empty brokers before they are removed."},
		{Type: "finalize-upgrade", Title: "Finalize upgrade", Scope: "cluster", Requires: []string{"finalizeFeatures"},
			Irreversible: true, Plan: m.planFinalize,
			Description: "Raise metadata.version and other features to the highest level all nodes support."},
	}
}

// StopBrokerStep stops and removes a managed broker node. Combined nodes are never stopped this
// way: CheckNode refuses to drain them.
func (m *Manager) StopBrokerStep(p *ops.Planner, broker int32) (ops.StepSpec, bool) {
	return m.removeStep(p, RoleBroker, broker)
}

// StopControllerStep stops and removes a managed controller node. Combined nodes are never
// stopped this way: CheckNode refuses to remove them from the quorum.
func (m *Manager) StopControllerStep(p *ops.Planner, node int32) (ops.StepSpec, bool) {
	return m.removeStep(p, RoleController, node)
}

// CheckNode refuses Kafka-level operations that would drain a combined node or remove it from
// the quorum in a cluster whose nodes Brokerium runs.
func (m *Manager) CheckNode(ctx context.Context, p *ops.Planner, typ string, id int32) error {
	if p.Cluster.Provider != store.ProviderDocker && p.Cluster.Provider != store.ProviderAgent {
		return nil
	}
	mn, err := m.managedNodes(ctx, p.Cluster.ID)
	if err != nil {
		return err
	}
	return refuseCombined(p, mn, typ, id)
}

// combinedDocs explains how a cluster grows beyond its combined nodes and how they leave it.
const combinedDocs = "https://brokerium.kaufen/docs/guide/clusters/#combined-nodes"

// refusedOnCombined are the operations that would stop, replace or empty one role of a combined
// node while the other one keeps running, with what Brokerium does not do.
var refusedOnCombined = map[string]string{
	"replace-broker":    "replace combined nodes",
	"drain-broker":      "drain or decommission combined nodes",
	"remove-controller": "remove combined nodes from the quorum",
}

// refuseCombined refuses an operation of type typ on Kafka node id when that node is combined.
func refuseCombined(p *ops.Planner, mn managed, typ string, id int32) error {
	action, ok := refusedOnCombined[typ]
	if !ok {
		return nil
	}
	node, ok := combinedNode(p, mn, id)
	if !ok {
		return nil
	}
	return fmt.Errorf("%s is a combined node, broker and controller in one process; Brokerium does not %s (see %s)",
		node, action, combinedDocs)
}

// combinedNode names the combined node that runs Kafka node id: a managed node with the role
// combined, or a node that is both a registered broker and a voter.
func combinedNode(p *ops.Planner, mn managed, id int32) (string, bool) {
	for _, n := range mn.nodes {
		if n.Role == RoleCombined && n.KafkaNodeID != nil && *n.KafkaNodeID == id {
			return fmt.Sprintf("node %d (%s)", id, n.Name), true
		}
	}
	if p.View == nil || p.View.Snapshot == nil || p.View.Snapshot.Quorum == nil {
		return "", false
	}
	if _, voter := p.View.Snapshot.Quorum.Voter(id); voter && registeredBrokers(p)[id] {
		return fmt.Sprintf("node %d", id), true
	}
	return "", false
}

func (m *Manager) removeStep(p *ops.Planner, role string, id int32) (ops.StepSpec, bool) {
	if p.Cluster.Provider != store.ProviderDocker && p.Cluster.Provider != store.ProviderAgent {
		return ops.StepSpec{}, false
	}
	mn, err := m.managedNodes(context.Background(), p.Cluster.ID)
	if err != nil {
		return ops.StepSpec{}, false
	}
	for _, n := range mn.nodes {
		if n.Role == role && n.KafkaNodeID != nil && *n.KafkaNodeID == id {
			name := fmt.Sprintf("Stop and remove node %s", n.Name)
			if p.Cluster.Provider == store.ProviderAgent {
				name = fmt.Sprintf("Stop Kafka on %s and release the host", n.Name)
			}
			return ops.StepSpec{Name: name, Kind: KindRemoveNode, Args: nodeArgs(p.Cluster, n)}, true
		}
	}
	return ops.StepSpec{}, false
}

// nodeArgs address a managed node in step arguments: agent nodes by id, Docker nodes by their
// container name.
func nodeArgs(c *store.Cluster, n *store.Node) NodeArgs {
	a := NodeArgs{Name: n.Name, Role: n.Role}
	if n.KafkaNodeID != nil {
		a.NodeID = *n.KafkaNodeID
	}
	if c.Provider != store.ProviderDocker {
		a.Node = n.ID
	}
	return a
}

func parse[T any](raw json.RawMessage) (T, error) {
	var v T
	dec := json.NewDecoder(strings.NewReader(string(raw)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&v); err != nil {
		return v, fmt.Errorf("invalid params: %w", err)
	}
	return v, nil
}

// startSteps prepares one node and starts Kafka on it: a new container on Docker, the chosen
// host on agent clusters.
func startSteps(a NodeArgs) []ops.StepSpec {
	first := "Provision node " + a.Name
	if a.Node != "" {
		first = "Check host " + a.Name
	}
	return []ops.StepSpec{
		{Name: first, Kind: KindProvision, Args: a},
		{Name: "Wait for agent on " + a.Name, Kind: KindWaitAgent, Args: a},
		{Name: "Install Kafka on " + a.Name, Kind: KindInstall, Args: a},
		{Name: "Configure " + a.Name, Kind: KindConfigure, Args: a},
		{Name: "Format storage on " + a.Name, Kind: KindFormat, Args: a},
		{Name: "Start Kafka on " + a.Name, Kind: KindStart, Args: a},
	}
}

// checkHostsStep checks every chosen host again before the operation changes anything.
func checkHostsStep(kafkaClusterID string, members []member) ops.StepSpec {
	a := HostsArgs{KafkaClusterID: kafkaClusterID}
	names := make([]string, 0, len(members))
	for _, mb := range members {
		a.Hosts = append(a.Hosts, mb.args())
		names = append(names, mb.name)
	}
	return ops.StepSpec{Name: "Check hosts " + strings.Join(names, ", "), Kind: KindCheckHosts, Args: a}
}

type bootstrapParams struct {
	Controllers int          `json:"controllers"`
	Brokers     int          `json:"brokers"`
	Combined    int          `json:"combined"`
	Version     string       `json:"version"`
	Racks       []string     `json:"racks"`
	Quorum      string       `json:"quorum"`
	PortBase    int          `json:"portBase"`
	Nodes       []hostChoice `json:"nodes"`
	// Configuration and KafkaClusterID need the Enterprise feature configuration.
	Configuration  *Configuration `json:"configuration"`
	KafkaClusterID string         `json:"kafkaClusterId"`
	// Listeners and Security need the Enterprise feature security.
	Listeners *Listeners `json:"listeners"`
	Security  *Security  `json:"security"`
}

// hostChoice is a host chosen for a node of a new agent cluster.
type hostChoice struct {
	Node   string `json:"node"`
	Role   string `json:"role"`
	NodeID *int32 `json:"nodeId"`
	Rack   string `json:"rack"`
}

func (m *Manager) usedPortBases(ctx context.Context, except string) map[int]bool {
	used := map[int]bool{}
	clusters, _ := m.Store.ListClusters(ctx)
	for _, c := range clusters {
		if c.ID != except {
			used[settingsOf(c).PortBase] = true
		}
	}
	return used
}

func (m *Manager) planBootstrap(ctx context.Context, p *ops.Planner, raw json.RawMessage) (*ops.Planned, error) {
	params, err := parse[bootstrapParams](raw)
	if err != nil {
		return nil, err
	}
	if p.Cluster.Provider == store.ProviderDocker && m.Docker == nil {
		return nil, errors.New("the Docker provider is not available on this server (no Docker socket)")
	}
	f, err := m.fleet(ctx)
	if err != nil {
		return nil, err
	}
	var used map[int]bool
	if p.Cluster.Provider == store.ProviderDocker {
		used = m.usedPortBases(ctx, p.Cluster.ID)
	}
	return m.bootstrapPlan(ctx, p, f, params, used)
}

func (m *Manager) bootstrapPlan(ctx context.Context, p *ops.Planner, f fleet, params bootstrapParams, usedPortBases map[int]bool) (*ops.Planned, error) {
	if params.Version == "" {
		params.Version = DefaultKafkaVersion
	}
	if params.Quorum == "" {
		params.Quorum = "dynamic"
	}
	switch {
	case !versionRe.MatchString(params.Version):
		return nil, fmt.Errorf("invalid version %q", params.Version)
	case compareVersions(params.Version, minNewClusterVersion) < 0:
		return nil, fmt.Errorf("new clusters run Kafka %s or later, not %s", minNewClusterVersion, params.Version)
	case params.Quorum != "dynamic" && params.Quorum != "static":
		return nil, errors.New("quorum must be dynamic or static")
	case p.Cluster.Provider != store.ProviderDocker && p.Cluster.Provider != store.ProviderAgent:
		return nil, errors.New("only Docker and agent clusters are created by Brokerium")
	}
	// Agent hosts join the cluster before it exists; only nodes with a Kafka role count.
	if mn := f.managed(p.Cluster.ID); len(mn.controllers)+len(mn.brokers) > 0 {
		return nil, errors.New("the cluster already has Kafka nodes")
	}
	if (params.Configuration != nil || params.KafkaClusterID != "") && (m.NewClusters == nil || !edition.Allows(edition.Configuration)) {
		return nil, fmt.Errorf("creating a cluster with a Kafka configuration or a cluster id of your choice: %w",
			edition.LicenseRequired(edition.Configuration))
	}
	docker := p.Cluster.Provider == store.ProviderDocker
	s := Settings{KafkaVersion: params.Version, Quorum: params.Quorum, KafkaClusterID: RandomUUID()}
	if params.KafkaClusterID != "" {
		if err := m.NewClusters.CheckKafkaClusterID(ctx, p.Cluster.ID, params.KafkaClusterID); err != nil {
			return nil, err
		}
		s.KafkaClusterID = params.KafkaClusterID
	}
	var members []member
	var err error
	if docker {
		members, err = dockerMembers(p.Cluster.Name, &params, usedPortBases)
		s.PortBase, s.Racks = params.PortBase, params.Racks
	} else {
		members, err = chooseHosts(p.Cluster.ID, f, params, s.KafkaClusterID)
	}
	if err != nil {
		return nil, err
	}
	var voters, brokers []member
	combined := 0
	for _, mb := range members {
		if runsController(mb.role) {
			voters = append(voters, mb)
		}
		if runsBroker(mb.role) {
			brokers = append(brokers, mb)
		}
		if mb.role == RoleCombined {
			combined++
		}
	}
	s.ReplicationFactor, s.MinISR = replication(len(brokers))
	custom := params.Listeners != nil || params.Security != nil
	if custom {
		ls, sec, err := m.newClusterSecurity(ctx, p.Cluster, docker, params, members, s.PortBase)
		if err != nil {
			return nil, err
		}
		s.Listeners, s.Security = &ls, &sec
	}
	var cfg *Configuration
	if params.Configuration != nil {
		ids := make([]int32, 0, len(brokers))
		for _, b := range brokers {
			ids = append(ids, b.id)
		}
		c := &store.Cluster{ID: p.Cluster.ID, Name: p.Cluster.Name, Provider: p.Cluster.Provider, Settings: s.toMap()}
		checked, err := m.NewClusters.CheckConfiguration(c, ids, *params.Configuration)
		if err != nil {
			return nil, err
		}
		s.BrokerHeap, s.ControllerHeap = checked.BrokerHeap, checked.ControllerHeap
		if !checked.empty() {
			cfg = &checked
		}
	}
	s = settingsOf(&store.Cluster{Provider: p.Cluster.Provider, Settings: s.toMap()})
	ls, sec := listenersOf(s, docker), securityOf(s)
	scram := len(ls.scramMechanisms()) > 0

	var hosts, initial, static []string
	for _, c := range voters {
		addr := net.JoinHostPort(c.host(), strconv.Itoa(ls.Controller.Port))
		hosts = append(hosts, c.host())
		s.ControllerBootstrapServers = append(s.ControllerBootstrapServers, m.controllerAddress(s, docker, c.role, c.host(), c.id))
		initial = append(initial, fmt.Sprintf("%d@%s:%s", c.id, addr, RandomUUID()))
		static = append(static, fmt.Sprintf("%d@%s", c.id, addr))
	}
	var bootstrap []string
	for _, b := range brokers {
		bootstrap = append(bootstrap, m.brokerAddress(s, docker, b.host(), b.id))
	}
	var steps []ops.StepSpec
	if !docker {
		steps = append(steps, checkHostsStep(s.KafkaClusterID, members))
	}
	steps = append(steps, ops.StepSpec{Name: "Save cluster settings", Kind: KindSetSettings,
		Args: NodeArgs{Settings: &s, BootstrapServers: bootstrap, Register: custom}})
	if cfg != nil {
		steps = append(steps, ops.StepSpec{Name: "Save the Kafka configuration", Kind: KindSaveConfiguration,
			Args: ConfigurationArgs{Configuration: *cfg}})
	}
	quorumKind, quorum, mode := "dynamic", quorumBootstrap(hosts, ls.Controller.Port), "initial"
	if params.Quorum == "static" {
		quorumKind, quorum, mode = "static", strings.Join(static, ","), "static"
	}
	for _, c := range voters {
		a := c.args()
		a.Mode, a.InitialControllers, a.Version, a.QuorumKind, a.Quorum = mode, strings.Join(initial, ","), params.Version, quorumKind, quorum
		a.Scram = scram
		steps = append(steps, startSteps(a)...)
	}
	for _, b := range brokers {
		if b.role != RoleBroker {
			continue
		}
		a := b.args()
		a.Mode, a.Version, a.QuorumKind, a.Quorum = "join", params.Version, quorumKind, quorum
		steps = append(steps, startSteps(a)...)
	}
	for _, b := range brokers {
		steps = append(steps, ops.StepSpec{Name: fmt.Sprintf("Wait for broker %d", b.id), Kind: KindWaitBroker,
			Args: NodeArgs{NodeID: b.id}})
	}
	steps = append(steps, ops.StepSpec{Name: fmt.Sprintf("Wait for a quorum of %d voters", len(voters)),
		Kind: KindWaitQuorum, Args: NodeArgs{ExpectVoters: len(voters)}})

	counts := counted(len(voters)-combined, "controller(s)", combined, "combined node(s)", len(brokers)-combined, "broker(s)")
	doc := ops.PlanDoc{Summary: fmt.Sprintf("Create %s running Kafka %s with a %s quorum", counts, params.Version, params.Quorum),
		Details: map[string]any{"kafkaClusterId": s.KafkaClusterID, "bootstrapServers": bootstrap}}
	if custom {
		maps.Copy(doc.Details, securityDetails(ls, sec))
		doc.Warnings = append(doc.Warnings, securityWarnings(ls, sec)...)
	}
	if cfg != nil {
		doc.Details["configuration"] = cfg
	}
	if docker {
		doc.Details["portBase"] = s.PortBase
	} else {
		doc.Summary += " on " + describe(members)
		doc.Details["hosts"] = hostDetails(members)
		doc.Warnings = append(doc.Warnings, rackWarnings(nil, members)...)
		doc.Warnings = append(doc.Warnings, foreignWarnings(memberNodes(members))...)
	}
	if combined > 0 {
		doc.Warnings = append(doc.Warnings, "combined nodes run broker and controller in one process, which Apache Kafka recommends only "+
			"for small and test clusters: a busy broker slows the quorum down and both roles fail together; Brokerium cannot replace, "+
			"drain or remove combined nodes")
	}
	if params.Quorum == "static" {
		doc.Warnings = append(doc.Warnings, "a static quorum cannot change controllers until it is migrated to a dynamic quorum")
	}
	if len(voters)%2 == 0 {
		doc.Warnings = append(doc.Warnings, fmt.Sprintf("%d voters tolerate as many failures as %d", len(voters), len(voters)-1))
	}
	return &ops.Planned{Doc: doc, Steps: steps}, nil
}

// counted lists the non-zero counts of three kinds of nodes for a plan summary, for example
// "2 controller(s), 1 combined node(s) and 3 broker(s)".
func counted(n1 int, what1 string, n2 int, what2 string, n3 int, what3 string) string {
	var parts []string
	for i, n := range []int{n1, n2, n3} {
		if n > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", n, []string{what1, what2, what3}[i]))
		}
	}
	if len(parts) < 2 {
		return strings.Join(parts, "")
	}
	return strings.Join(parts[:len(parts)-1], ", ") + " and " + parts[len(parts)-1]
}

// dockerMembers names the containers of a new Docker cluster and picks its port base. Voters get
// the ids from 1, controllers before combined nodes, and dedicated brokers the ids from 101.
func dockerMembers(cluster string, params *bootstrapParams, usedPortBases map[int]bool) ([]member, error) {
	if len(params.Nodes) > 0 {
		return nil, errors.New("the Docker provider creates the nodes of Docker clusters: give controllers, combined and brokers instead of nodes")
	}
	// Counts of 0 stand for the defaults unless the cluster has combined nodes, which can take
	// the place of either role.
	if params.Combined == 0 {
		if params.Controllers == 0 {
			params.Controllers = 3
		}
		if params.Brokers == 0 {
			params.Brokers = 3
		}
	}
	if len(params.Racks) == 0 {
		params.Racks = []string{"rack-a", "rack-b", "rack-c"}
	}
	switch voters := params.Controllers + params.Combined; {
	case params.Controllers < 0 || params.Combined < 0 || params.Brokers < 0:
		return nil, errors.New("controllers, combined and brokers cannot be negative")
	case voters > maxVoters:
		return nil, fmt.Errorf("controllers and combined nodes are the voters of the quorum: at most %d together, not %d", maxVoters, voters)
	case params.Brokers > 9:
		return nil, errors.New("brokers must be at most 9")
	}
	if params.PortBase == 0 {
		for base := 21000; base < 60000; base += 1000 {
			if !usedPortBases[base] {
				params.PortBase = base
				break
			}
		}
	}
	var out []member
	racks := 0
	add := func(role string, id int32) {
		mb := member{role: role, id: id, name: NodeName(cluster, role, id)}
		if runsBroker(role) {
			mb.rack = params.Racks[racks%len(params.Racks)]
			racks++
		}
		out = append(out, mb)
	}
	id := int32(1)
	for range params.Controllers {
		add(RoleController, id)
		id++
	}
	for range params.Combined {
		add(RoleCombined, id)
		id++
	}
	for i := 0; i < params.Brokers; i++ {
		add(RoleBroker, int32(101+i))
	}
	return out, nil
}

// chooseHosts checks the hosts chosen for a new agent cluster and gives each its node id: the
// explicit one, else the next free id from 1 for controllers and combined nodes and from 101 for
// brokers, in the order of the list.
func chooseHosts(clusterID string, f fleet, params bootstrapParams, kafkaClusterID string) ([]member, error) {
	if params.Controllers != 0 || params.Brokers != 0 || params.Combined != 0 || len(params.Racks) > 0 || params.PortBase != 0 {
		return nil, errors.New("controllers, brokers, combined, racks and portBase apply to Docker clusters; choose the hosts of an agent cluster with nodes")
	}
	if len(params.Nodes) == 0 {
		return nil, errors.New(`choose the hosts with nodes: [{"node": "<agent node id>", "role": "controller"}, ...]`)
	}
	used, chosen := ids{}, map[string]bool{}
	voters, brokers := 0, 0
	for i, c := range params.Nodes {
		switch c.Role {
		case RoleController:
			voters++
		case RoleBroker:
			brokers++
		case RoleCombined:
			voters++
			brokers++
		default:
			return nil, fmt.Errorf("nodes[%d]: role must be controller, broker or combined, not %q", i, c.Role)
		}
		switch {
		case c.Node == "":
			return nil, fmt.Errorf("nodes[%d]: node is required: the id of an agent node", i)
		case chosen[c.Node]:
			return nil, fmt.Errorf("nodes[%d]: host %s is chosen twice", i, f.label(c.Node))
		}
		chosen[c.Node] = true
		if err := agentcfg.ValidateRack(c.Rack); err != nil {
			return nil, fmt.Errorf("nodes[%d]: %w", i, err)
		}
		if c.NodeID != nil {
			if err := used.claim(*c.NodeID); err != nil {
				return nil, fmt.Errorf("nodes[%d]: %w", i, err)
			}
		}
	}
	switch {
	case voters == 0:
		return nil, errors.New("choose at least one controller or combined node")
	case voters > maxVoters:
		return nil, fmt.Errorf("choose at most %d controllers and combined nodes together, not %d", maxVoters, voters)
	case brokers == 0:
		return nil, errors.New("choose at least one broker or combined node")
	}
	members := make([]member, 0, len(params.Nodes))
	for _, c := range params.Nodes {
		var id int32
		switch {
		case c.NodeID != nil:
			id = *c.NodeID
		case runsController(c.Role):
			id = used.next(1)
		default:
			id = used.next(101)
		}
		n, err := f.pick(c.Node, clusterID, c.Role, id, kafkaClusterID)
		if err != nil {
			return nil, err
		}
		mb := member{role: c.Role, id: id, name: n.Name, node: n}
		if runsBroker(c.Role) {
			mb.rack = cmp.Or(c.Rack, n.Rack)
		}
		members = append(members, mb)
	}
	return members, checkAddresses(members, nil)
}

type addBrokerParams struct {
	Count     int            `json:"count"`
	Rack      string         `json:"rack"`
	Rebalance *bool          `json:"rebalance"`
	Nodes     []brokerChoice `json:"nodes"`
}

// brokerChoice is a host chosen for a new broker of an agent cluster.
type brokerChoice struct {
	Node   string `json:"node"`
	Rack   string `json:"rack"`
	NodeID *int32 `json:"nodeId"`
}

// nextID is the id after the highest one of the nodes, at least start.
func nextID(nodes []*store.Node, start int32) int32 {
	id := start
	for _, n := range nodes {
		if *n.KafkaNodeID >= id {
			id = *n.KafkaNodeID + 1
		}
	}
	return id
}

// nextBrokerID is where new broker ids start: after the highest managed or registered broker.
func nextBrokerID(p *ops.Planner, mn managed) int32 {
	id := nextID(mn.brokers, 101)
	for _, b := range p.View.Snapshot.Brokers {
		if b.ID >= id {
			id = b.ID + 1
		}
	}
	return id
}

func (m *Manager) planAddBroker(ctx context.Context, p *ops.Planner, raw json.RawMessage) (*ops.Planned, error) {
	params, err := parse[addBrokerParams](raw)
	if err != nil {
		return nil, err
	}
	f, err := m.fleet(ctx)
	if err != nil {
		return nil, err
	}
	return addBrokerPlan(p, f, params)
}

func addBrokerPlan(p *ops.Planner, f fleet, params addBrokerParams) (*ops.Planned, error) {
	mn := f.managed(p.Cluster.ID)
	s := settingsOf(p.Cluster)
	used := usedIDs(p, mn)
	first := nextBrokerID(p, mn)
	docker := p.Cluster.Provider == store.ProviderDocker
	var members []member
	if docker {
		if len(params.Nodes) > 0 {
			return nil, errors.New("the Docker provider creates the brokers of Docker clusters: give count instead of nodes")
		}
		if params.Count <= 0 {
			params.Count = 1
		}
		if params.Count > 6 {
			return nil, errors.New("add at most 6 brokers at once")
		}
		rackCount := map[string]int{}
		for _, b := range p.View.Snapshot.Brokers {
			rackCount[b.Rack]++
		}
		for i := 0; i < params.Count; i++ {
			rack := params.Rack
			if rack == "" && len(s.Racks) > 0 {
				rack = s.Racks[0]
				for _, r := range s.Racks {
					if rackCount[r] < rackCount[rack] {
						rack = r
					}
				}
			}
			rackCount[rack]++
			id := used.next(first)
			members = append(members, member{role: RoleBroker, id: id, rack: rack, name: NodeName(p.Cluster.Name, RoleBroker, id)})
		}
	} else {
		var err error
		if members, err = chooseBrokers(p.Cluster.ID, f, params, used, registeredBrokers(p), first, s.KafkaClusterID); err != nil {
			return nil, err
		}
		if err := checkAddresses(members, mn.nodes); err != nil {
			return nil, err
		}
	}
	steps := []ops.StepSpec{{Name: "Check cluster health", Kind: ops.KindHealthGate, Args: ops.HealthGateArgs{}}}
	if !docker {
		steps = append(steps, checkHostsStep(s.KafkaClusterID, members))
	}
	var names []string
	for _, mb := range members {
		a := mb.args()
		a.Mode, a.Version = "join", s.KafkaVersion
		steps = append(steps, startSteps(a)...)
		steps = append(steps, ops.StepSpec{Name: fmt.Sprintf("Wait for broker %d", mb.id), Kind: KindWaitBroker, Args: NodeArgs{NodeID: mb.id}})
		name := brokerLabel(mb.id, mb.rack)
		if !docker {
			name += " on " + mb.name
		}
		names = append(names, name)
	}
	steps = append(steps, ops.StepSpec{Name: "Update bootstrap servers", Kind: KindSyncBootstrap, Args: NodeArgs{}})
	rebalance := params.Rebalance == nil || *params.Rebalance
	if rebalance {
		steps = append(steps, ops.StepSpec{Name: "Rebalance onto the new brokers", Kind: KindRebalance, Args: NodeArgs{Mode: "even"}})
	}
	doc := ops.PlanDoc{Summary: fmt.Sprintf("Add %d broker(s): %s; rebalance afterwards: %v", len(members), strings.Join(names, ", "), rebalance)}
	if !docker {
		doc.Details = map[string]any{"hosts": hostDetails(members)}
		doc.Warnings = append(resumeWarnings(members), rackWarnings(p.View.Snapshot.Brokers, members)...)
		doc.Warnings = append(doc.Warnings, foreignWarnings(memberNodes(members))...)
	}
	return &ops.Planned{Doc: doc, Steps: steps}, nil
}

// chooseBrokers checks the hosts chosen for new brokers of an agent cluster and gives each its
// node id: the one it holds from a failed operation while that broker is not registered, else
// the explicit one, else the next free id from first on.
func chooseBrokers(clusterID string, f fleet, params addBrokerParams, used, registered ids, first int32, kafkaClusterID string) ([]member, error) {
	if params.Count != 0 || params.Rack != "" {
		return nil, errors.New("count and rack apply to Docker clusters; choose the hosts of an agent cluster with nodes")
	}
	if len(params.Nodes) == 0 {
		return nil, errors.New(`choose the hosts with nodes: [{"node": "<agent node id>"}, ...]`)
	}
	chosen, resumed := map[string]bool{}, map[string]int32{}
	for i, c := range params.Nodes {
		switch {
		case c.Node == "":
			return nil, fmt.Errorf("nodes[%d]: node is required: the id of an agent node", i)
		case chosen[c.Node]:
			return nil, fmt.Errorf("nodes[%d]: host %s is chosen twice", i, f.label(c.Node))
		}
		chosen[c.Node] = true
		if err := agentcfg.ValidateRack(c.Rack); err != nil {
			return nil, fmt.Errorf("nodes[%d]: %w", i, err)
		}
		if id, ok := resumable(f.node(c.Node), clusterID, RoleBroker, registered); ok && (c.NodeID == nil || *c.NodeID == id) {
			resumed[c.Node] = id
			continue
		}
		if c.NodeID != nil {
			if err := used.claim(*c.NodeID); err != nil {
				return nil, fmt.Errorf("nodes[%d]: %w", i, err)
			}
		}
	}
	members := make([]member, 0, len(params.Nodes))
	for _, c := range params.Nodes {
		id, resume := resumed[c.Node]
		switch {
		case resume:
		case c.NodeID != nil:
			id = *c.NodeID
		default:
			id = used.next(first)
		}
		n, err := f.pick(c.Node, clusterID, RoleBroker, id, kafkaClusterID)
		if err != nil {
			return nil, err
		}
		members = append(members, member{role: RoleBroker, id: id, rack: cmp.Or(c.Rack, n.Rack), name: n.Name, node: n, resumed: resume})
	}
	return members, nil
}

type replaceParams struct {
	BrokerID *int32 `json:"brokerId"`
	Mode     string `json:"mode"`
	Node     string `json:"node"`
}

func (m *Manager) planReplace(ctx context.Context, p *ops.Planner, raw json.RawMessage) (*ops.Planned, error) {
	params, err := parse[replaceParams](raw)
	if err != nil {
		return nil, err
	}
	f, err := m.fleet(ctx)
	if err != nil {
		return nil, err
	}
	return replacePlan(p, f, params)
}

func replacePlan(p *ops.Planner, f fleet, params replaceParams) (*ops.Planned, error) {
	if params.BrokerID == nil {
		return nil, errors.New("brokerId is required")
	}
	if params.Mode == "" {
		params.Mode = "same-id"
	}
	if params.Mode != "same-id" && params.Mode != "new-id" {
		return nil, errors.New("mode must be same-id or new-id")
	}
	old := *params.BrokerID
	var rack string
	alive := false
	found := false
	for _, b := range p.View.Snapshot.Brokers {
		if b.ID == old {
			found, rack, alive = true, b.Rack, b.Alive && !b.Fenced
		}
	}
	if !found {
		return nil, fmt.Errorf("broker %d is not registered", old)
	}
	mn := f.managed(p.Cluster.ID)
	if err := refuseCombined(p, mn, "replace-broker", old); err != nil {
		return nil, err
	}
	if alive {
		return nil, fmt.Errorf("broker %d is serving; replace only failed brokers (drain a healthy one instead)", old)
	}
	s := settingsOf(p.Cluster)
	var oldNode *store.Node
	for _, n := range mn.brokers {
		if *n.KafkaNodeID == old {
			oldNode = n
		}
	}
	docker := p.Cluster.Provider == store.ProviderDocker
	id := old
	if params.Mode == "new-id" {
		id = usedIDs(p, mn).next(nextBrokerID(p, mn))
	}
	var mb member
	var warnings []string
	var remove *ops.StepSpec
	if docker {
		if params.Node != "" {
			return nil, errors.New("the Docker provider creates the replacement in Docker clusters: give no node")
		}
		oldName := NodeName(p.Cluster.Name, RoleBroker, old)
		if oldNode != nil {
			oldName = oldNode.Name
		}
		remove = &ops.StepSpec{Name: "Remove failed node " + oldName, Kind: KindRemoveNode,
			Args: NodeArgs{Name: oldName, Role: RoleBroker, NodeID: old}}
		name := NodeName(p.Cluster.Name, RoleBroker, id)
		if params.Mode == "same-id" {
			name = oldName
		}
		mb = member{role: RoleBroker, id: id, rack: rack, name: name}
	} else {
		target := params.Node
		switch {
		case target == "" && params.Mode == "new-id":
			return nil, fmt.Errorf("node is required for new-id: the agent node that runs broker %d", id)
		case target == "" && oldNode == nil:
			return nil, fmt.Errorf("broker %d has no host managed by Brokerium; choose one with node", old)
		case target == "":
			target = oldNode.ID
		case params.Mode == "new-id" && oldNode != nil && target == oldNode.ID:
			return nil, fmt.Errorf("host %s ran broker %d; choose another host for a new id, or replace with same-id on it", oldNode.Name, old)
		}
		n, err := f.pick(target, p.Cluster.ID, RoleBroker, id, s.KafkaClusterID)
		if err != nil {
			return nil, err
		}
		mb = member{role: RoleBroker, id: id, rack: cmp.Or(n.Rack, rack), name: n.Name, node: n}
		if n.Rack != "" && rack != "" && n.Rack != rack {
			warnings = append(warnings, fmt.Sprintf("broker %d was in rack %s; host %s is in rack %s, so rebalance afterwards to restore rack-aware placement",
				old, rack, n.Name, n.Rack))
		}
		warnings = append(warnings, foreignWarnings([]*store.Node{n})...)
		var others []*store.Node
		for _, o := range mn.nodes {
			if oldNode == nil || o.ID != oldNode.ID {
				others = append(others, o)
			}
		}
		if err := checkAddresses([]member{mb}, others); err != nil {
			return nil, err
		}
		if oldNode != nil {
			remove = &ops.StepSpec{Name: "Remove failed node " + oldNode.Name, Kind: KindRemoveNode, Args: nodeArgs(p.Cluster, oldNode)}
		}
	}
	a := mb.args()
	a.Mode, a.Version = "join", s.KafkaVersion
	on := ""
	if !docker {
		on = " on host " + mb.name
	}
	gate := ops.HealthGateArgs{AllowUnderReplicated: true, ExpectFenced: []int32{old}}
	steps := []ops.StepSpec{{Name: "Check health (under-replicated partitions allowed)", Kind: ops.KindHealthGate, Args: gate}}
	if !docker {
		steps = append(steps, checkHostsStep(s.KafkaClusterID, []member{mb}))
	}
	if params.Mode == "same-id" {
		if remove != nil {
			steps = append(steps, *remove)
		}
		steps = append(steps, startSteps(a)...)
		steps = append(steps,
			ops.StepSpec{Name: fmt.Sprintf("Wait for broker %d", old), Kind: KindWaitBroker, Args: NodeArgs{NodeID: old}},
			ops.StepSpec{Name: "Wait until all replicas are in sync", Kind: KindWaitInSync, Args: NodeArgs{}},
			ops.StepSpec{Name: "Update bootstrap servers", Kind: KindSyncBootstrap, Args: NodeArgs{}},
		)
		summary := fmt.Sprintf("Replace broker %d in place: new node with the same id and an empty disk; followers re-replicate from the leaders", old)
		if !docker {
			summary = fmt.Sprintf("Start broker %d again with the same id%s; followers re-replicate from the leaders what its disk lacks", old, on)
		}
		return &ops.Planned{Doc: ops.PlanDoc{Summary: summary, Warnings: warnings}, Steps: steps}, nil
	}
	var moves []balancer.Move
	for _, t := range p.View.Snapshot.Topics {
		for _, part := range t.Partitions {
			var to []int32
			changed := false
			for _, r := range part.Replicas {
				if r == old {
					to, changed = append(to, id), true
				} else {
					to = append(to, r)
				}
			}
			if changed {
				moves = append(moves, balancer.Move{Topic: t.Name, Partition: part.ID, From: part.Replicas, To: to,
					SizeBytes: part.SizeBytes, ReplicaMoves: 1})
			}
		}
	}
	steps = append(steps, startSteps(a)...)
	steps = append(steps, ops.StepSpec{Name: fmt.Sprintf("Wait for broker %d", id), Kind: KindWaitBroker, Args: NodeArgs{NodeID: id}})
	if len(moves) > 0 {
		steps = append(steps, ops.ReassignStepsGated(moves, 0, 0, gate)...)
	}
	steps = append(steps, ops.StepSpec{Name: fmt.Sprintf("Unregister broker %d", old), Kind: ops.KindUnregisterBroker, Args: ops.BrokerArgs{BrokerID: old}})
	if remove != nil {
		steps = append(steps, *remove)
	}
	steps = append(steps, ops.StepSpec{Name: "Update bootstrap servers", Kind: KindSyncBootstrap, Args: NodeArgs{}})
	return &ops.Planned{Doc: ops.PlanDoc{Summary: fmt.Sprintf(
		"Replace broker %d with new broker %s%s: move %d partition(s) over, then unregister %d", old, brokerLabel(id, mb.rack), on, len(moves), old),
		Irreversible: true, Moves: moves, Warnings: warnings}, Steps: steps}, nil
}

// brokerLabel names a broker in plan summaries: its id, and its rack when it has one.
func brokerLabel(id int32, rack string) string {
	if rack == "" {
		return fmt.Sprint(id)
	}
	return fmt.Sprintf("%d (%s)", id, rack)
}

type addControllerParams struct {
	Node   string `json:"node"`
	NodeID *int32 `json:"nodeId"`
}

func (m *Manager) planAddController(ctx context.Context, p *ops.Planner, raw json.RawMessage) (*ops.Planned, error) {
	params, err := parse[addControllerParams](raw)
	if err != nil {
		return nil, err
	}
	f, err := m.fleet(ctx)
	if err != nil {
		return nil, err
	}
	return addControllerPlan(p, f, params)
}

func addControllerPlan(p *ops.Planner, f fleet, params addControllerParams) (*ops.Planned, error) {
	q := p.View.Snapshot.Quorum
	if q == nil {
		return nil, errors.New("the quorum cannot be described")
	}
	if len(q.Voters) >= maxVoters {
		return nil, fmt.Errorf("the quorum already has %d voters; Brokerium builds quorums of at most %d", len(q.Voters), maxVoters)
	}
	mn := f.managed(p.Cluster.ID)
	s := settingsOf(p.Cluster)
	used := usedIDs(p, mn)
	first := nextID(mn.controllers, 1)
	for _, v := range q.Voters {
		if v.NodeID >= first {
			first = v.NodeID + 1
		}
	}
	var mb member
	if p.Cluster.Provider == store.ProviderDocker {
		if params.Node != "" || params.NodeID != nil {
			return nil, errors.New("the Docker provider creates the controllers of Docker clusters: give neither node nor nodeId")
		}
		id := used.next(first)
		if id >= 100 {
			return nil, errors.New("controller ids must stay below 100")
		}
		mb = member{role: RoleController, id: id, name: NodeName(p.Cluster.Name, RoleController, id)}
	} else {
		if params.Node == "" {
			return nil, errors.New("node is required: the agent node that runs the new controller")
		}
		voters := ids{}
		for _, v := range q.Voters {
			voters[v.NodeID] = true
		}
		id, resume := resumable(f.node(params.Node), p.Cluster.ID, RoleController, voters)
		if resume && params.NodeID != nil && *params.NodeID != id {
			resume = false
		}
		switch {
		case resume:
		case params.NodeID != nil:
			if err := used.claim(*params.NodeID); err != nil {
				return nil, err
			}
			id = *params.NodeID
		default:
			id = used.next(first)
		}
		n, err := f.pick(params.Node, p.Cluster.ID, RoleController, id, s.KafkaClusterID)
		if err != nil {
			return nil, err
		}
		mb = member{role: RoleController, id: id, name: n.Name, node: n, resumed: resume}
		if err := checkAddresses([]member{mb}, mn.nodes); err != nil {
			return nil, err
		}
	}
	a := mb.args()
	start := a
	start.Mode, start.Version = "join", s.KafkaVersion
	steps := []ops.StepSpec{{Name: "Check cluster health", Kind: ops.KindHealthGate, Args: ops.HealthGateArgs{}}}
	if mb.node != nil {
		steps = append(steps, checkHostsStep(s.KafkaClusterID, []member{mb}))
	}
	steps = append(steps, startSteps(start)...)
	steps = append(steps,
		ops.StepSpec{Name: fmt.Sprintf("Wait for controller %d to catch up as an observer", mb.id), Kind: KindWaitObserver, Args: a},
		ops.StepSpec{Name: fmt.Sprintf("Add controller %d as a voter", mb.id), Kind: KindAddVoter, Args: a},
		ops.StepSpec{Name: fmt.Sprintf("Wait for a quorum of %d voters", len(q.Voters)+1), Kind: KindWaitQuorum, Args: NodeArgs{ExpectVoters: len(q.Voters) + 1}},
	)
	steps = append(steps, ops.StepSpec{Name: "Update bootstrap servers", Kind: KindSyncBootstrap, Args: NodeArgs{}})
	doc := ops.PlanDoc{Summary: fmt.Sprintf("Add controller %d (%s): %d -> %d voters", mb.id, mb.name, len(q.Voters), len(q.Voters)+1)}
	if mb.node != nil {
		doc.Details = map[string]any{"hosts": hostDetails([]member{mb})}
		doc.Warnings = append(resumeWarnings([]member{mb}), foreignWarnings([]*store.Node{mb.node})...)
	}
	if (len(q.Voters)+1)%2 == 0 {
		doc.Warnings = append(doc.Warnings, fmt.Sprintf("%d voters tolerate as many failures as %d; add one more for an odd quorum",
			len(q.Voters)+1, len(q.Voters)))
	}
	return &ops.Planned{Doc: doc, Steps: steps}, nil
}

func (m *Manager) planDestroy(ctx context.Context, p *ops.Planner, raw json.RawMessage) (*ops.Planned, error) {
	if _, err := parse[struct{}](raw); err != nil {
		return nil, err
	}
	if p.Cluster.Provider != store.ProviderDocker {
		return nil, errors.New("only Docker clusters can be deleted by Brokerium; decommission agent nodes one by one")
	}
	mn, err := m.managedNodes(ctx, p.Cluster.ID)
	if err != nil {
		return nil, err
	}
	return destroyPlan(p, mn)
}

// destroyPlan deletes the dedicated brokers first, then the controllers and combined nodes.
func destroyPlan(p *ops.Planner, mn managed) (*ops.Planned, error) {
	if len(mn.nodes) == 0 {
		return nil, errors.New("the cluster has no nodes")
	}
	var steps []ops.StepSpec
	var names []string
	for _, n := range append(dedicatedBrokers(mn), mn.controllers...) {
		names = append(names, n.Name)
		var id int32
		if n.KafkaNodeID != nil {
			id = *n.KafkaNodeID
		}
		steps = append(steps, ops.StepSpec{Name: "Delete node " + n.Name, Kind: KindRemoveNode,
			Args: NodeArgs{Name: n.Name, Role: n.Role, NodeID: id}})
	}
	doc := ops.PlanDoc{Irreversible: true,
		Summary:  fmt.Sprintf("Delete %d node(s) of %s with their data: %s", len(names), p.Cluster.Name, strings.Join(names, ", ")),
		Warnings: []string{"all topics and messages of this cluster are lost"}}
	return &ops.Planned{Doc: doc, Steps: steps}, nil
}

// orderedNodes returns the managed nodes in the order of rolling restarts and upgrades: the
// controllers and combined nodes with the quorum leader last, then the dedicated brokers.
func orderedNodes(mn managed, leader int32) []*store.Node {
	voters := append([]*store.Node(nil), mn.controllers...)
	sort.SliceStable(voters, func(i, j int) bool {
		return *voters[i].KafkaNodeID != leader && *voters[j].KafkaNodeID == leader
	})
	return append(voters, dedicatedBrokers(mn)...)
}

// dedicatedBrokers are the brokers of a cluster that run no controller.
func dedicatedBrokers(mn managed) []*store.Node {
	var out []*store.Node
	for _, b := range mn.brokers {
		if b.Role == RoleBroker {
			out = append(out, b)
		}
	}
	return out
}

// syncSteps update the recorded bootstrap servers once the nodes of an agent cluster were
// configured again, which applies changed advertised hosts.
func syncSteps(c *store.Cluster, mn managed) []ops.StepSpec {
	if c.Provider != store.ProviderAgent || mn.hasAdopted() {
		return nil
	}
	return []ops.StepSpec{{Name: "Update bootstrap servers", Kind: KindSyncBootstrap, Args: NodeArgs{}}}
}

// hasAdopted reports whether a cluster has adopted nodes. Their listeners are not rendered by
// Brokerium, so such clusters keep the addresses they were registered with.
func (mn managed) hasAdopted() bool {
	for _, n := range mn.nodes {
		if adopted(n) {
			return true
		}
	}
	return false
}

func (m *Manager) planMigrate(ctx context.Context, p *ops.Planner, raw json.RawMessage) (*ops.Planned, error) {
	if _, err := parse[struct{}](raw); err != nil {
		return nil, err
	}
	mn, err := m.managedNodes(ctx, p.Cluster.ID)
	if err != nil {
		return nil, err
	}
	return migratePlan(p, mn)
}

func migratePlan(p *ops.Planner, mn managed) (*ops.Planned, error) {
	if p.View.Health.KRaftVersion != 0 {
		return nil, errors.New("the quorum is already dynamic")
	}
	if len(mn.controllers) == 0 {
		return nil, errors.New("no managed controllers; adopt the nodes with brokerium-agent first")
	}
	if old := olderNodes(p, mn, minMigrateVersion); len(old) > 0 {
		return nil, fmt.Errorf("migrating to a dynamic quorum needs Kafka %s or later on every node: %s",
			minMigrateVersion, strings.Join(old, ", "))
	}
	docker := p.Cluster.Provider == store.ProviderDocker
	var hosts []string
	for _, c := range mn.controllers {
		hosts = append(hosts, hostOf(docker, c))
	}
	s := settingsOf(p.Cluster)
	s.Quorum = "dynamic"
	steps := []ops.StepSpec{
		{Name: "Check cluster health", Kind: ops.KindHealthGate, Args: ops.HealthGateArgs{}},
		{Name: "Upgrade kraft.version to 1", Kind: ops.KindUpdateFeature, Args: ops.FeatureArgs{Feature: "kraft.version", Level: 1}},
		{Name: "Save quorum mode", Kind: KindSetSettings, Args: NodeArgs{Settings: &s}},
	}
	nodes := orderedNodes(mn, p.View.Health.QuorumLeader)
	for _, n := range nodes {
		a := nodeArgs(p.Cluster, n)
		a.Rack, a.QuorumKind, a.Quorum = rackOf(p, n), "dynamic", quorumBootstrap(hosts, controllerPortOf(s, docker))
		steps = append(steps, ops.StepSpec{Name: "Restart " + n.Name + " with bootstrap servers", Kind: KindRestart, Args: a})
	}
	steps = append(steps, ops.StepSpec{Name: "Wait for the quorum", Kind: KindWaitQuorum, Args: NodeArgs{ExpectVoters: len(mn.controllers)}})
	steps = append(steps, syncSteps(p.Cluster, mn)...)
	return &ops.Planned{Doc: ops.PlanDoc{Summary: fmt.Sprintf(
		"Migrate the static quorum of %d voter(s) to a dynamic quorum and restart %d node(s) one by one", len(mn.controllers), len(nodes)),
		Irreversible: true, Warnings: append([]string{"kraft.version cannot be downgraded from 1 to 0"}, foreignWarnings(nodes)...)},
		Steps: steps}, nil
}

func rackOf(p *ops.Planner, n *store.Node) string {
	if p.View.Snapshot == nil || n.KafkaNodeID == nil {
		return ""
	}
	for _, b := range p.View.Snapshot.Brokers {
		if b.ID == *n.KafkaNodeID {
			return b.Rack
		}
	}
	return ""
}

type restartParams struct {
	NodeIDs []int32 `json:"nodeIds"`
}

func (m *Manager) planRestart(ctx context.Context, p *ops.Planner, raw json.RawMessage) (*ops.Planned, error) {
	params, err := parse[restartParams](raw)
	if err != nil {
		return nil, err
	}
	if p.Cluster.Provider == store.ProviderStrimzi {
		return m.planStrimziRestart(ctx, p)
	}
	mn, err := m.managedNodes(ctx, p.Cluster.ID)
	if err != nil {
		return nil, err
	}
	return restartPlan(p, mn, params)
}

func restartPlan(p *ops.Planner, mn managed, params restartParams) (*ops.Planned, error) {
	steps, restarted, err := restartSteps(p, mn, params)
	if err != nil {
		return nil, err
	}
	return &ops.Planned{Doc: ops.PlanDoc{Summary: fmt.Sprintf("Restart %d node(s) one at a time, controllers first and the quorum leader last",
		len(restarted)), Warnings: foreignWarnings(restarted)}, Steps: steps}, nil
}

// restartSteps restarts the nodes of params one at a time, each followed by a health gate, and
// returns the steps with the nodes it restarts.
func restartSteps(p *ops.Planner, mn managed, params restartParams) ([]ops.StepSpec, []*store.Node, error) {
	only := map[int32]bool{}
	for _, id := range params.NodeIDs {
		only[id] = true
	}
	steps := []ops.StepSpec{{Name: "Check cluster health", Kind: ops.KindHealthGate, Args: ops.HealthGateArgs{}}}
	var restarted []*store.Node
	for _, n := range orderedNodes(mn, p.View.Health.QuorumLeader) {
		if len(only) > 0 && !only[*n.KafkaNodeID] {
			continue
		}
		a := nodeArgs(p.Cluster, n)
		a.Rack = rackOf(p, n)
		steps = append(steps,
			ops.StepSpec{Name: "Restart " + n.Name, Kind: KindRestart, Args: a},
			ops.StepSpec{Name: "Check health after " + n.Name, Kind: ops.KindHealthGate, Args: ops.HealthGateArgs{}})
		restarted = append(restarted, n)
	}
	if len(restarted) == 0 {
		return nil, nil, errors.New("no managed nodes to restart")
	}
	steps = append(steps, ops.StepSpec{Name: "Elect preferred leaders", Kind: ops.KindElectPreferred, Args: ops.ReassignArgs{}})
	steps = append(steps, syncSteps(p.Cluster, mn)...)
	return steps, restarted, nil
}

type upgradeParams struct {
	Version string `json:"version"`
}

func compareVersions(a, b string) int {
	var x, y [3]int
	_, _ = fmt.Sscanf(a, "%d.%d.%d", &x[0], &x[1], &x[2])
	_, _ = fmt.Sscanf(b, "%d.%d.%d", &y[0], &y[1], &y[2])
	for i := range x {
		if x[i] != y[i] {
			if x[i] < y[i] {
				return -1
			}
			return 1
		}
	}
	return 0
}

// adopted reports whether the node's agent runs Kafka with an operator-owned configuration.
func adopted(n *store.Node) bool {
	var st struct {
		Adopted bool `json:"adopted"`
	}
	return json.Unmarshal(n.Status, &st) == nil && st.Adopted
}

// olderNodes names what runs a Kafka release before version: the release in the cluster
// settings, brokers whose version in the snapshot may be older, and managed controllers whose
// agents report an older one.
func olderNodes(p *ops.Planner, mn managed, version string) []string {
	var out []string
	if v := settingsOf(p.Cluster).KafkaVersion; v != "" && compareVersions(v, version) < 0 {
		out = append(out, "the cluster settings name "+v)
	}
	want, _ := kafka.ParseVersion(version)
	for _, b := range p.View.Snapshot.Brokers {
		if r, ok := kafka.ParseVersion(b.Version); ok && !r.AtLeast(want.Min.Major, want.Min.Minor) {
			out = append(out, fmt.Sprintf("broker %d runs %s", b.ID, b.Version))
		}
	}
	for _, n := range mn.controllers {
		if v := cluster.AgentKafkaVersion(n); v != "" && compareVersions(v, version) < 0 {
			out = append(out, fmt.Sprintf("%s runs %s", n.Name, v))
		}
	}
	return out
}

func (m *Manager) planUpgrade(ctx context.Context, p *ops.Planner, raw json.RawMessage) (*ops.Planned, error) {
	params, err := parse[upgradeParams](raw)
	if err != nil {
		return nil, err
	}
	if !versionRe.MatchString(params.Version) {
		return nil, fmt.Errorf("invalid version %q", params.Version)
	}
	if p.Cluster.Provider == store.ProviderStrimzi {
		return m.planStrimziUpgrade(ctx, p, params.Version)
	}
	mn, err := m.managedNodes(ctx, p.Cluster.ID)
	if err != nil {
		return nil, err
	}
	return upgradePlan(p, mn, params, m.kafkaReleases(ctx))
}

// upgradePlan upgrades the managed nodes from the releases that they run, as their agents report
// them, to the release of params, when the compatibility table allows it.
func upgradePlan(p *ops.Planner, mn managed, params upgradeParams, releases kafkacompat.ReleaseList) (*ops.Planned, error) {
	target, ok := kafkacompat.ParseVersion(params.Version)
	if !ok {
		return nil, fmt.Errorf("invalid version %q", params.Version)
	}
	nodes := orderedNodes(mn, p.View.Health.QuorumLeader)
	if len(nodes) == 0 {
		return nil, errors.New("no managed nodes")
	}
	u := newUpgradeCluster(p.View, mn, releases)
	current, check := u.current(), u.check(target)
	s := settingsOf(p.Cluster)
	if !check.Allowed {
		if u.runs(target) && s.KafkaVersion != params.Version {
			return recordVersionPlan(s, params.Version), nil
		}
		return nil, fmt.Errorf("cannot upgrade to %s: %s", params.Version, strings.Join(check.Problems, "; "))
	}
	from := versionText(current)
	doc := ops.PlanDoc{Summary: fmt.Sprintf("Upgrade %d node(s) from Kafka %s to %s one at a time (controllers first, quorum leader last)",
		len(nodes), from, params.Version), Warnings: u.warnings(check, target),
		Details: map[string]any{"from": from, "to": params.Version, "versions": releasesOf(current.Nodes)}}
	if again := onTarget(current.Nodes, target); len(again) > 0 {
		doc.Warnings = append(doc.Warnings, fmt.Sprintf("%s %s %s already and %s restarted again", kafkacompat.List(again),
			verb(again, "runs", "run"), params.Version, verb(again, "is", "are")))
	}
	doc.Warnings = append(doc.Warnings, current.Notes...)
	doc.Warnings = append(doc.Warnings, foreignWarnings(nodes)...)
	doc.Warnings = append(doc.Warnings, "metadata.version stays at the old level until you run finalize-upgrade; you can still roll back binaries before that")
	steps := []ops.StepSpec{{Name: "Check cluster health", Kind: ops.KindHealthGate, Args: ops.HealthGateArgs{}}}
	for _, n := range nodes {
		a := nodeArgs(p.Cluster, n)
		steps = append(steps, ops.StepSpec{Name: fmt.Sprintf("Download Kafka %s on %s", params.Version, n.Name), Kind: KindInstall,
			Args: NodeArgs{Name: a.Name, Node: a.Node, Version: params.Version}})
	}
	for _, n := range nodes {
		a := nodeArgs(p.Cluster, n)
		a.Version, a.Rack = params.Version, rackOf(p, n)
		steps = append(steps,
			ops.StepSpec{Name: fmt.Sprintf("Upgrade %s to %s", n.Name, params.Version), Kind: KindUpgrade, Args: a},
			ops.StepSpec{Name: "Check health after " + n.Name, Kind: ops.KindHealthGate, Args: ops.HealthGateArgs{}})
	}
	s.KafkaVersion = params.Version
	steps = append(steps,
		ops.StepSpec{Name: "Save the new version", Kind: KindSetSettings, Args: NodeArgs{Settings: &s}},
		ops.StepSpec{Name: "Elect preferred leaders", Kind: ops.KindElectPreferred, Args: ops.ReassignArgs{}},
	)
	steps = append(steps, syncSteps(p.Cluster, mn)...)
	return &ops.Planned{Doc: doc, Steps: steps}, nil
}
