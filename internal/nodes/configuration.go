// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// The desired Kafka configuration of a cluster (ADR 0025) is data of both editions: Brokerium
// renders it into the server.properties of every node it runs, on top of its own defaults, so that
// a cluster keeps its configuration whatever the license. Changing it is the Enterprise feature
// configuration.

// Heaps of the lab, which Docker clusters keep; other clusters get the 1 GB that
// kafka-server-start.sh gives Kafka.
const (
	labBrokerHeap     = "-Xmx512m -Xms512m"
	labControllerHeap = "-Xmx384m -Xms384m"
	kafkaHeap         = "-Xmx1g -Xms1g"
)

// DefaultHeap is the heap of nodes of a role when the settings of their cluster name none.
func DefaultHeap(provider, role string) string {
	switch {
	case provider != store.ProviderDocker:
		return kafkaHeap
	case role == RoleController:
		return labControllerHeap
	}
	return labBrokerHeap
}

// DefaultHeapSource is where DefaultHeap comes from: SourceLab on Docker clusters, else empty for
// the heap of kafka-server-start.sh.
func DefaultHeapSource(provider string) string {
	if provider == store.ProviderDocker {
		return SourceLab
	}
	return ""
}

// Sources of the defaults that Brokerium renders.
const (
	// SourceReliability marks the values every cluster that Brokerium creates keeps: replication
	// factors of 3, a minimum of 2 in-sync replicas and no topics created on the fly.
	SourceReliability = "reliability"
	// SourceLab marks the values of the lab that Docker clusters keep.
	SourceLab = "lab"
)

// Default is a value that Brokerium renders when the configuration of the cluster sets none.
type Default struct {
	Value  string `json:"value"`
	Source string `json:"source"`
}

// defaultsFor returns the defaults Brokerium renders for nodes of a role: the reliability values
// of the cluster settings and, on Docker clusters, the values of the lab. Kafka applies its own
// defaults to every other key.
func defaultsFor(s Settings, docker bool, role string) map[string]Default {
	rf, minISR := strconv.Itoa(s.ReplicationFactor), strconv.Itoa(s.MinISR)
	out := map[string]Default{
		"default.replication.factor": {rf, SourceReliability},
		"min.insync.replicas":        {minISR, SourceReliability},
		"auto.create.topics.enable":  {"false", SourceReliability},
	}
	if docker {
		out["num.partitions"] = Default{"6", SourceLab}
		out["group.initial.rebalance.delay.ms"] = Default{"0", SourceLab}
	}
	if !runsBroker(role) {
		return out
	}
	for _, k := range []string{"offsets.topic.replication.factor", "transaction.state.log.replication.factor",
		"share.coordinator.state.topic.replication.factor"} {
		out[k] = Default{rf, SourceReliability}
	}
	for _, k := range []string{"transaction.state.log.min.isr", "share.coordinator.state.topic.min.isr"} {
		out[k] = Default{minISR, SourceReliability}
	}
	if docker {
		out["log.segment.bytes"] = Default{"16777216", SourceLab}
	}
	return out
}

// Defaults returns the defaults that Brokerium renders for the brokers of a cluster when its
// configuration sets none; nil for clusters whose nodes Brokerium does not run.
func Defaults(c *store.Cluster) map[string]Default {
	if c.Provider != store.ProviderDocker && c.Provider != store.ProviderAgent {
		return nil
	}
	return defaultsFor(settingsOf(c), c.Provider == store.ProviderDocker, RoleBroker)
}

// NewClusterDefaults returns the defaults that Brokerium renders for the brokers of a Docker or
// agent cluster that it creates with this many brokers and combined nodes.
func NewClusterDefaults(provider string, brokers int) map[string]Default {
	rf, minISR := replication(brokers)
	return defaultsFor(Settings{ReplicationFactor: rf, MinISR: minISR}, provider == store.ProviderDocker, RoleBroker)
}

// replication is the replication factor and the minimum of in-sync replicas of a new cluster with
// this many brokers: 3 and 2, or less for smaller clusters.
func replication(brokers int) (rf, minISR int) {
	rf = min(3, brokers)
	return rf, min(2, rf)
}

// Configuration is the Kafka configuration that bootstrap-cluster gives a new cluster: values of
// broker keys for the whole cluster and for single brokers by node id, and the heap options of
// brokers and of controllers, empty for the defaults.
type Configuration struct {
	Cluster        map[string]string           `json:"cluster,omitempty"`
	Brokers        map[int32]map[string]string `json:"brokers,omitempty"`
	BrokerHeap     string                      `json:"brokerHeap,omitempty"`
	ControllerHeap string                      `json:"controllerHeap,omitempty"`
}

func (c Configuration) empty() bool {
	return len(c.Cluster) == 0 && len(c.Brokers) == 0 && c.BrokerHeap == "" && c.ControllerHeap == ""
}

// NewClusterChecker checks what the Enterprise feature configuration adds to bootstrap-cluster: the
// Kafka configuration that a new cluster starts with and a cluster id of the operator's choice.
// Without a checker, bootstrap-cluster refuses both.
type NewClusterChecker interface {
	// CheckKafkaClusterID checks the Kafka cluster id that the cluster clusterID is created with.
	CheckKafkaClusterID(ctx context.Context, clusterID, kafkaClusterID string) error
	// CheckConfiguration checks the configuration of the new cluster c, whose settings hold its
	// Kafka version and replication, with the node ids of its brokers and combined nodes. It returns
	// the configuration in the form that is stored.
	CheckConfiguration(c *store.Cluster, brokers []int32, cfg Configuration) (Configuration, error)
}

// Heaps returns the heap options of the brokers (and combined nodes) and of the controllers of a
// cluster.
func Heaps(c *store.Cluster) (broker, controller string) {
	s := settingsOf(c)
	return s.BrokerHeap, s.ControllerHeap
}

// DataDir is the log.dirs of a node of a cluster that Brokerium runs: the data directories its
// agent reports, else the one of Docker nodes.
func DataDir(c *store.Cluster, n *store.Node) (string, error) {
	dirs, err := dirsOf(c.Provider == store.ProviderDocker, n)
	if err != nil {
		return "", err
	}
	return strings.Join(dirs.data, ","), nil
}

// owned are the keys Brokerium derives from other models or that its operations manage, with the
// model they come from.
var owned = map[string]string{
	"node.id":                             "the node id of each node",
	"broker.id":                           "the node id of each node",
	"process.roles":                       "the role of each node",
	"controller.quorum.voters":            "the controller quorum",
	"controller.quorum.bootstrap.servers": "the controller quorum",
	"listeners":                           "the listeners of the nodes",
	"advertised.listeners":                "the listeners of the nodes",
	"listener.security.protocol.map":      "the listeners of the nodes",
	"controller.listener.names":           "the listeners of the nodes",
	"inter.broker.listener.name":          "the listeners of the nodes",
	"security.inter.broker.protocol":      "the listeners of the nodes",
	"early.start.listeners":               "the listeners of the nodes",
	"principal.builder.class":             "the listeners and security of the nodes",
	"log.dirs":                            "the data directories the agents report",
	"log.dir":                             "the data directories the agents report",
	"metadata.log.dir":                    "the data directories the agents report",
	"zookeeper.connect":                   "the KRaft quorum of the clusters it runs",
	"broker.rack":                         "the rack of each node",
	"authorizer.class.name":               "the authorizer that enforces ACLs",
	"allow.everyone.if.no.acl.found":      "the authorizer that enforces ACLs",
	"super.users":                         "the authorizer that enforces ACLs",
	"cordoned.log.dirs":                   "cordon-broker and drain-broker",
}

// Owned reports whether Brokerium keeps a broker key to itself and from what it derives the key.
// The configuration of a cluster cannot set such keys; TLS and SASL belong to the listeners and
// security of the nodes (ADR 0026).
func Owned(key string) (from string, ok bool) {
	if from, ok := owned[key]; ok {
		return from, true
	}
	switch {
	case strings.HasPrefix(key, "listener.name."):
		return "the listeners of the nodes", true
	case strings.HasPrefix(key, "ssl."), strings.HasPrefix(key, "sasl."):
		return "the listeners and security of the nodes", true
	}
	return "", false
}

// configure sets the values of the configuration of the cluster in the properties of a node; the
// keys Brokerium owns keep their rendered values.
func configure(props, values map[string]string) {
	for k, v := range values {
		if _, ok := Owned(k); !ok {
			props[k] = v
		}
	}
}

// valuesFor returns the values of a configuration for a node: the values for the whole cluster
// and, on brokers and combined nodes, those for the node.
func valuesFor(cfg *store.KafkaConfiguration, role string, id int32) map[string]string {
	out := make(map[string]string, len(cfg.Cluster))
	for k, v := range cfg.Cluster {
		out[k] = v
	}
	if runsBroker(role) {
		for k, v := range cfg.Brokers[id] {
			out[k] = v
		}
	}
	return out
}

// Rendered returns the nodes of a cluster whose server.properties Brokerium writes. It refuses a
// cluster where that is not every node, because static keys and the heap change in that file:
// clusters without brokerium-agent, adopted nodes and brokers without a node.
func Rendered(c *store.Cluster, nodes []*store.Node, brokers []kafka.Broker) ([]*store.Node, error) {
	switch c.Provider {
	case store.ProviderDocker, store.ProviderAgent:
	case store.ProviderStrimzi:
		return nil, errors.New("the Kafka resource of Strimzi renders the configuration of the brokers; change static keys and the heap in spec.kafka")
	default:
		return nil, errors.New("the brokers of this cluster do not run brokerium-agent, so Brokerium cannot write their server.properties, " +
			"where static keys and the heap are set; change them in the configuration of the brokers and restart them")
	}
	mn := classify(nodes)
	var out []*store.Node
	for _, n := range mn.nodes {
		if n.KafkaNodeID == nil || n.Role == "" {
			continue
		}
		if adopted(n) {
			return nil, fmt.Errorf("%s keeps the server.properties of its operator (adopted node), so static keys and the heap cannot change on it", n.Name)
		}
		out = append(out, n)
	}
	if len(out) == 0 {
		return nil, errors.New("the cluster has no nodes yet")
	}
	for _, b := range brokers {
		found := false
		for _, n := range mn.brokers {
			found = found || *n.KafkaNodeID == b.ID
		}
		if !found {
			return nil, fmt.Errorf("broker %d does not run on a node of Brokerium, so static keys and the heap cannot change on it", b.ID)
		}
	}
	return out, nil
}

// RollingRestart plans restarting nodes of a cluster one at a time behind health gates, as
// rolling-restart does: controllers and combined nodes first with the quorum leader last, then the
// brokers, followed by a preferred leader election. A restart writes the server.properties of the
// node again. only limits the restart to these node ids; it returns the nodes it restarts.
func RollingRestart(p *ops.Planner, nodes []*store.Node, only []int32) ([]ops.StepSpec, []*store.Node, error) {
	return restartSteps(p, classify(nodes), restartParams{NodeIDs: only})
}

// RestartSteps plans restarting nodes one at a time behind health gates in the order of
// rolling-restart, followed by a preferred leader election. Without gateFirst the first restart
// does not wait for a healthy cluster, for restarts that make the cluster reachable again.
func RestartSteps(p *ops.Planner, nodes []*store.Node, gateFirst bool) []ops.StepSpec {
	if len(nodes) == 0 {
		return nil
	}
	steps, _, err := restartSteps(p, classify(nodes), restartParams{})
	if err != nil {
		return nil
	}
	if !gateFirst {
		steps = steps[1:]
	}
	return steps
}

// ManagedBroker returns the node of a cluster that runs broker id and whose server.properties
// Brokerium writes.
func ManagedBroker(c *store.Cluster, list []*store.Node, id int32) (*store.Node, error) {
	if c.Provider != store.ProviderDocker && c.Provider != store.ProviderAgent {
		return nil, errors.New("the brokers of this cluster do not run on nodes of Brokerium, which writes their server.properties")
	}
	for _, n := range list {
		if n.KafkaNodeID == nil || *n.KafkaNodeID != id || !runsBroker(n.Role) {
			continue
		}
		if adopted(n) {
			return nil, fmt.Errorf("%s keeps the server.properties of its operator (adopted node)", n.Name)
		}
		return n, nil
	}
	return nil, fmt.Errorf("broker %d does not run on a node of Brokerium", id)
}

// LogDirSteps plan restarting broker node n with the data directories of its record behind a
// health gate. With format, the server.properties of the node is written first and the data
// directories that are new are formatted, which Kafka needs before it starts with them.
func LogDirSteps(p *ops.Planner, n *store.Node, format bool) []ops.StepSpec {
	a := nodeArgs(p.Cluster, n)
	a.Rack = rackOf(p, n)
	var steps []ops.StepSpec
	if format {
		f := a
		f.Mode = "join"
		steps = append(steps,
			ops.StepSpec{Name: "Write the configuration of " + n.Name, Kind: KindConfigure, Args: a},
			ops.StepSpec{Name: "Format the new data directories of " + n.Name, Kind: KindFormat, Args: f})
	}
	return append(steps,
		ops.StepSpec{Name: "Restart " + n.Name, Kind: KindRestart, Args: a},
		ops.StepSpec{Name: "Check health after " + n.Name, Kind: ops.KindHealthGate, Args: ops.HealthGateArgs{}})
}

// WriteConfiguration plans writing the server.properties of nodes again without restarting them,
// in the order of rolling restarts; the nodes read the file when they start next.
func WriteConfiguration(p *ops.Planner, nodes []*store.Node) []ops.StepSpec {
	var steps []ops.StepSpec
	for _, n := range orderedNodes(classify(nodes), p.View.Health.QuorumLeader) {
		a := nodeArgs(p.Cluster, n)
		a.Rack = rackOf(p, n)
		steps = append(steps, ops.StepSpec{Name: "Write the configuration of " + n.Name, Kind: KindConfigure, Args: a})
	}
	return steps
}
