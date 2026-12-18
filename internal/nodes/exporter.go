// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/brokerium/brokerium/internal/agentcaps"
	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/jmxexporter"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/kafkacompat"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// The JMX exporter of a cluster (ADR 0024) is data of both editions, like its configuration:
// Brokerium renders it into KAFKA_OPTS of every node it runs whatever the license, and installs
// it on nodes that join the cluster later, so that a cluster keeps its exporter. Installing and
// removing it is the Enterprise feature monitoring.

// Step kinds of the JMX exporter.
const (
	KindInstallExporter = "node-install-exporter"
	KindCleanExporter   = "node-clean-exporter"
)

// exporterTimeout bounds installing the exporter on a node: the agent tries each download URL for
// up to ten minutes.
const exporterTimeout = 25 * time.Minute

// installExporterArgs are the arguments of the step that installs the exporter on a node: the
// release that Brokerium installs, whose version the plan names.
type installExporterArgs struct {
	NodeArgs
	Exporter string `json:"exporter"`
}

// cleanExporterArgs are the arguments of the step that removes the exporter from nodes: the
// versions other than Keep, and without Keep also its configuration.
type cleanExporterArgs struct {
	Nodes []NodeArgs `json:"nodes"`
	Keep  string     `json:"keep,omitempty"`
}

// RequireExporterAgent refuses the exporter on node n unless its agent installs artifacts and
// writes files.
func RequireExporterAgent(n *store.Node) error {
	if err := RequireCapability(n, agentcaps.Artifacts); err != nil {
		return err
	}
	return RequireCapability(n, agentcaps.SealedFiles)
}

// ExporterNodes returns the nodes of a cluster that the JMX exporter of Brokerium runs on, with
// warnings about the brokers it cannot run on. Clusters whose nodes Brokerium does not run get an
// error.
func ExporterNodes(c *store.Cluster, list []*store.Node, brokers []kafka.Broker) ([]*store.Node, []string, error) {
	switch c.Provider {
	case store.ProviderDocker, store.ProviderAgent:
	case store.ProviderStrimzi:
		return nil, nil, errors.New("the Kafka resource of Strimzi runs the JMX exporter of this cluster: set spec.kafka.metricsConfig there")
	default:
		return nil, nil, errors.New("the brokers of this cluster do not run brokerium-agent, so Brokerium cannot install the JMX exporter on them: " +
			"run it with the brokers and set the selector of the cluster on the Monitoring tab")
	}
	mn := classify(list)
	var out []*store.Node
	var warnings []string
	for _, n := range mn.nodes {
		switch {
		case n.KafkaNodeID == nil || n.Role == "":
		case adopted(n):
			warnings = append(warnings, n.Name+" keeps the configuration of its operator (adopted node) and gets no exporter: "+
				"add the javaagent to its KAFKA_OPTS yourself")
		default:
			out = append(out, n)
		}
	}
	for _, b := range brokers {
		if !slices.ContainsFunc(mn.brokers, func(n *store.Node) bool { return *n.KafkaNodeID == b.ID }) {
			warnings = append(warnings, fmt.Sprintf("broker %d does not run on a node of Brokerium and gets no exporter", b.ID))
		}
	}
	if len(out) == 0 {
		return nil, warnings, errors.New("the cluster has no nodes that Brokerium runs")
	}
	return out, warnings, nil
}

// CheckExporterPort refuses a port of the exporter that a Kafka listener of a node uses.
func CheckExporterPort(c *store.Cluster, list []*store.Node, port int) error {
	if port < 1 || port > 65535 {
		return fmt.Errorf("the port of the exporter must be 1 to 65535, not %d", port)
	}
	if port == 9092 || port == 9093 {
		return fmt.Errorf("port %d is a port of the Kafka listeners", port)
	}
	if c.Provider != store.ProviderDocker {
		return nil
	}
	s := settingsOf(c)
	for _, n := range list {
		if n.KafkaNodeID != nil && runsBroker(n.Role) && s.PortBase+int(*n.KafkaNodeID) == port {
			return fmt.Errorf("port %d is the client listener of %s", port, n.Name)
		}
	}
	return nil
}

// InstallExporterSteps install the exporter on nodes before they restart with it.
func InstallExporterSteps(c *store.Cluster, list []*store.Node, version string) []ops.StepSpec {
	steps := make([]ops.StepSpec, 0, len(list))
	for _, n := range list {
		steps = append(steps, ops.StepSpec{Name: fmt.Sprintf("Install the JMX exporter %s on %s", version, n.Name),
			Kind: KindInstallExporter, Args: installExporterArgs{NodeArgs: nodeArgs(c, n), Exporter: version}})
	}
	return steps
}

// CleanExporterStep removes the versions of the exporter other than keep from nodes, or the
// exporter with its configuration when keep is empty; the nodes must run without it by then.
func CleanExporterStep(c *store.Cluster, list []*store.Node, keep string) ops.StepSpec {
	a := cleanExporterArgs{Keep: keep}
	for _, n := range list {
		a.Nodes = append(a.Nodes, nodeArgs(c, n))
	}
	name := "Remove the JMX exporter and its configuration from the nodes"
	if keep != "" {
		name = "Remove other versions of the JMX exporter from the nodes"
	}
	return ops.StepSpec{Name: name, Kind: KindCleanExporter, Args: a}
}

// ExporterTarget is where Prometheus scrapes the exporter of a node.
type ExporterTarget struct {
	// Address is the host and port: the advertised host of agent nodes, the container of Docker
	// nodes on the lab network.
	Address     string `json:"address"`
	Node        string `json:"node"`
	NodeID      string `json:"nodeId"`
	Role        string `json:"role"`
	KafkaNodeID int32  `json:"kafkaNodeId"`
	// Version is the version of the exporter installed on the node.
	Version string `json:"version"`
}

// ExporterAddress is where Prometheus scrapes the exporter of node n of cluster c on a port.
func ExporterAddress(c *store.Cluster, n *store.Node, port int) string {
	return net.JoinHostPort(hostOf(c.Provider == store.ProviderDocker, n), strconv.Itoa(port))
}

// ExporterTargets lists the nodes of a cluster with exporter e whose agents report the exporter
// installed, by node name.
func ExporterTargets(c *store.Cluster, list []*store.Node, e *store.JMXExporter) []ExporterTarget {
	var out []ExporterTarget
	for _, n := range list {
		if n.ClusterID == nil || *n.ClusterID != c.ID || n.KafkaNodeID == nil || n.Role == "" || adopted(n) {
			continue
		}
		st := exporterStatusOf(n.Status)
		version := e.Version
		if st.artifact(version) == "" {
			version = st.anyVersion()
		}
		if version == "" {
			continue
		}
		out = append(out, ExporterTarget{Address: ExporterAddress(c, n, e.Port), Node: n.Name,
			NodeID: n.ID, Role: n.Role, KafkaNodeID: *n.KafkaNodeID, Version: version})
	}
	slices.SortFunc(out, func(a, b ExporterTarget) int { return strings.Compare(a.Node, b.Node) })
	return out
}

// exporterStatus is what the status of an agent tells about the exporter.
type exporterStatus struct {
	Paths *struct {
		ManagedDir   string `json:"managedDir"`
		ArtifactsDir string `json:"artifactsDir"`
	} `json:"paths"`
	Artifacts []struct {
		Kind    string `json:"kind"`
		Version string `json:"version"`
		Path    string `json:"path"`
	} `json:"artifacts"`
}

func exporterStatusOf(raw json.RawMessage) exporterStatus {
	var st exporterStatus
	_ = json.Unmarshal(raw, &st)
	return st
}

// artifact is the path of an installed version of the exporter, empty when it is not installed.
func (st exporterStatus) artifact(version string) string {
	for _, a := range st.Artifacts {
		if a.Kind == JMXExporter.Kind && a.Version == version {
			return a.Path
		}
	}
	return ""
}

// anyVersion is an installed version of the exporter, empty when there is none.
func (st exporterStatus) anyVersion() string {
	for _, a := range st.Artifacts {
		if a.Kind == JMXExporter.Kind {
			return a.Version
		}
	}
	return ""
}

// installedExporter finds a version of the exporter and the managed directory in the status of an
// agent.
func installedExporter(st *agentv1.NodeStatus, version string) (jar, managedDir string) {
	for _, a := range st.GetArtifacts() {
		if a.GetKind() == JMXExporter.Kind && a.GetVersion() == version {
			jar = a.GetPath()
		}
	}
	return jar, st.GetPaths().GetManagedDir()
}

// sendFunc sends a command to the agent of a node and waits for its result.
type sendFunc func(ctx context.Context, a NodeArgs, cmd *agentv1.Command, timeout time.Duration) (*agentv1.CommandResult, error)

// installExporter makes sure that node n has the exporter and its configuration for the role of
// a, and returns the jar and the configuration file. Unless always is set, a node whose status
// reports version of the exporter keeps it; other nodes get the release Brokerium installs, from
// mirror first.
func installExporter(ctx context.Context, send sendFunc, mirror string, a NodeArgs, n *store.Node, version string,
	always bool) (jar, config string, err error) {
	if !always {
		jar = exporterStatusOf(n.Status).artifact(version)
	}
	if jar == "" {
		cmd, err := InstallArtifactCommand(n, JMXExporter, mirror)
		if err != nil {
			return "", "", err
		}
		res, err := send(ctx, a, cmd, exporterTimeout)
		if err != nil {
			return "", "", fmt.Errorf("installing the JMX exporter %s: %w", JMXExporter.Version, err)
		}
		if jar, _ = installedExporter(res.GetStatus(), JMXExporter.Version); jar == "" {
			return "", "", fmt.Errorf("the agent of %s does not report the JMX exporter %s it installed", n.Name, JMXExporter.Version)
		}
	}
	profile := jmxexporter.For(kafkacompat.KRaft, a.Role)
	cmd, err := WriteFilesCommand(n, []File{{Name: jmxexporter.File, Content: profile.Config()}}, nil)
	if err != nil {
		return "", "", err
	}
	res, err := send(ctx, a, cmd, time.Minute)
	if err != nil {
		return "", "", fmt.Errorf("writing the configuration of the JMX exporter: %w", err)
	}
	_, dir := installedExporter(res.GetStatus(), JMXExporter.Version)
	if dir == "" {
		return "", "", fmt.Errorf("the agent of %s does not report its managed directory", n.Name)
	}
	return jar, dir + "/" + jmxexporter.File, nil
}

// exporterOpts returns KAFKA_OPTS of node n with exporter e of its cluster, which it installs
// first when the node does not have it, and what the configure step reports about it. Without an
// exporter, and on nodes whose agents cannot install it, Kafka runs without one. host is the
// address the node advertises.
func exporterOpts(ctx context.Context, send sendFunc, mirror string, e *store.JMXExporter, a NodeArgs, n *store.Node,
	host string) (string, any, error) {
	if e == nil {
		return "", nil, nil
	}
	if err := RequireExporterAgent(n); err != nil {
		return "", "not installed: " + err.Error(), nil
	}
	jar, config, err := installExporter(ctx, send, mirror, a, n, e.Version, false)
	if err != nil {
		return "", nil, fmt.Errorf("the JMX exporter of the cluster on %s: %w", n.Name, err)
	}
	bind := "0.0.0.0"
	if e.Bind == store.ExporterBindNode {
		bind = host
	}
	opts := agentcfg.JavaAgent(jar, bind, e.Port, config)
	return opts, map[string]any{"listen": net.JoinHostPort(bind, strconv.Itoa(e.Port)), "jar": jar, "config": config}, nil
}

// exporterOf returns the exporter of a cluster, nil when it runs none.
func (m *Manager) exporterOf(ctx context.Context, clusterID string) (*store.JMXExporter, error) {
	e, err := m.Store.GetJMXExporter(ctx, clusterID)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	return e, err
}

// removeArtifactsCommand removes the versions of the exporter other than keep; the agent keeps the
// one KAFKA_OPTS uses.
func removeArtifactsCommand(keep ...string) *agentv1.Command {
	return &agentv1.Command{Action: &agentv1.Command_RemoveArtifacts{RemoveArtifacts: &agentv1.RemoveArtifacts{
		Kind: JMXExporter.Kind, KeepVersions: keep}}}
}

func (m *Manager) stepInstallExporter(ctx context.Context, _ *ops.Exec, raw json.RawMessage) (any, error) {
	var a installExporterArgs
	if err := json.Unmarshal(raw, &a); err != nil {
		return nil, err
	}
	n, err := m.node(ctx, a.NodeArgs)
	if err != nil {
		return nil, err
	}
	if err := RequireExporterAgent(n); err != nil {
		return nil, err
	}
	jar, config, err := installExporter(ctx, m.send, m.Cfg.KafkaMirror, a.NodeArgs, n, a.Exporter, true)
	if err != nil {
		return nil, err
	}
	res, err := m.send(ctx, a.NodeArgs, removeArtifactsCommand(JMXExporter.Version), time.Minute)
	if err != nil {
		return nil, fmt.Errorf("removing other versions of the JMX exporter: %w", err)
	}
	return map[string]any{"node": n.Name, "jar": jar, "config": config, "removed": res.GetOutput()}, nil
}

// cleanExporter removes the versions of the exporter other than keep from node n, and without
// keep also its configuration.
func cleanExporter(ctx context.Context, send sendFunc, a NodeArgs, n *store.Node, keep string) (string, error) {
	if RequireExporterAgent(n) != nil {
		return "skipped: the agent does not install the exporter", nil
	}
	if keep == "" {
		cmd, err := WriteFilesCommand(n, nil, []string{jmxexporter.File})
		if err != nil {
			return "", err
		}
		if _, err := send(ctx, a, cmd, time.Minute); err != nil {
			return "", fmt.Errorf("%s: removing the configuration of the JMX exporter: %w", n.Name, err)
		}
	}
	var versions []string
	if keep != "" {
		versions = []string{keep}
	}
	res, err := send(ctx, a, removeArtifactsCommand(versions...), time.Minute)
	if err != nil {
		return "", fmt.Errorf("%s: removing the JMX exporter: %w", n.Name, err)
	}
	return res.GetOutput(), nil
}

func (m *Manager) stepCleanExporter(ctx context.Context, _ *ops.Exec, raw json.RawMessage) (any, error) {
	var a cleanExporterArgs
	if err := json.Unmarshal(raw, &a); err != nil {
		return nil, err
	}
	out := map[string]any{}
	for _, na := range a.Nodes {
		n, err := m.node(ctx, na)
		if errors.Is(err, store.ErrNotFound) {
			continue
		}
		if err != nil {
			return out, err
		}
		if out[n.Name], err = cleanExporter(ctx, m.send, na, n, a.Keep); err != nil {
			return out, err
		}
	}
	return out, nil
}
