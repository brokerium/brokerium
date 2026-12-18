// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package takeover

import (
	"cmp"
	"fmt"
	"maps"
	"path"
	"slices"
	"strings"

	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/jmxexporter"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/store"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// Changes of the rows of a diff.
const (
	ChangeKept    = "kept"
	ChangeChanged = "changed"
	ChangeAdded   = "added"
	ChangeRemoved = "removed"
)

// secretShown stands for the values of secrets, which the plan never shows.
const secretShown = "(secret)"

// Row is a line of the diff of a node: an entry of server.properties or how Kafka runs, with what
// the operator's node has and what it gets once it is taken over.
type Row struct {
	Key    string `json:"key"`
	From   string `json:"from"`
	To     string `json:"to"`
	Change string `json:"change"`
	// Secret marks entries whose values are sealed and not shown.
	Secret bool `json:"secret,omitempty"`
	// Note says where the new value comes from.
	Note string `json:"note,omitempty"`
}

// NodeDiff is the diff of one node in the details of the plan.
type NodeDiff struct {
	Node       string `json:"node"`
	Name       string `json:"name"`
	NodeID     int32  `json:"nodeId"`
	Role       string `json:"role"`
	ConfigPath string `json:"configPath"`
	Unit       string `json:"unit"`
	Version    string `json:"version"`
	Properties []Row  `json:"properties"`
	Process    []Row  `json:"process"`
}

// row compares a value of the operator with the rendered one.
func row(key, from, to, note string) Row {
	r := Row{Key: key, From: from, To: to, Change: ChangeKept, Note: note}
	switch {
	case from == to:
	case from == "":
		r.Change = ChangeAdded
	case to == "":
		r.Change = ChangeRemoved
	default:
		r.Change = ChangeChanged
	}
	return r
}

// diffProperties compares the operator's server.properties with the rendered one. Secrets that are
// kept stay sealed; those of TLS and SASL are not kept.
func diffProperties(file, rendered map[string]string, secretKeys []string, cfg *store.KafkaConfiguration, id int32) []Row {
	keys := slices.Collect(maps.Keys(file))
	keys = append(keys, slices.Collect(maps.Keys(rendered))...)
	keys = append(keys, secretKeys...)
	slices.Sort(keys)
	var out []Row
	for _, k := range slices.Compact(keys) {
		if slices.Contains(secretKeys, k) {
			r := Row{Key: k, From: secretShown, To: secretShown, Change: ChangeKept, Secret: true, Note: "sealed for the node"}
			if from, owned := nodes.Owned(k); owned {
				r.To, r.Change, r.Note = "", ChangeRemoved, "not kept: "+from
			}
			out = append(out, r)
			continue
		}
		note := ""
		if from, owned := nodes.Owned(k); owned {
			note = "from " + from
		} else if _, ok := cfg.Brokers[id][k]; ok {
			note = "value of the node in the configuration"
		} else if _, ok := cfg.Cluster[k]; ok {
			note = "value of the cluster in the configuration"
		} else if rendered[k] != "" {
			note = "default of Brokerium"
		}
		out = append(out, row(k, file[k], rendered[k], note))
	}
	return out
}

// statusPaths are the directories that the agent of a node reports.
func statusPaths(n *store.Node) (kafkaDir, managedDir, artifactsDir, logDir string) {
	var st struct {
		Paths struct {
			KafkaDir     string `json:"kafkaDir"`
			ManagedDir   string `json:"managedDir"`
			ArtifactsDir string `json:"artifactsDir"`
			LogDir       string `json:"logDir"`
		} `json:"paths"`
	}
	_ = jsonUnmarshal(n.Status, &st)
	return st.Paths.KafkaDir, st.Paths.ManagedDir, st.Paths.ArtifactsDir, st.Paths.LogDir
}

// exporterOpts is KAFKA_OPTS of node n with the exporter e of its cluster, as the configure step
// renders it.
func exporterOpts(n *store.Node, e *store.JMXExporter, host string) string {
	if e == nil {
		return ""
	}
	_, managed, artifacts, _ := statusPaths(n)
	jar := path.Join(artifacts, nodes.JMXExporter.Kind, e.Version, "jmx_prometheus_javaagent-"+e.Version+".jar")
	bind := "0.0.0.0"
	if e.Bind == store.ExporterBindNode {
		bind = host
	}
	return agentcfg.JavaAgent(jar, bind, e.Port, path.Join(managed, jmxexporter.File))
}

// diffProcess compares how the operator runs Kafka with how brokerium-kafka.service runs it.
func diffProcess(n *store.Node, in *agentv1.KafkaInspection, version, heap, opts string, limits store.LogLimits) []Row {
	kafkaDir, managed, _, logDir := statusPaths(n)
	unit := in.GetUnit().GetName()
	if in.GetAgentUnit() {
		unit = "brokerium-kafka.service"
	}
	from := ""
	for _, e := range in.GetUnit().GetEnvironment() {
		if v, ok := strings.CutPrefix(e, "LOG_DIR="); ok {
			from = v
		}
	}
	return []Row{
		row("unit", unit, "brokerium-kafka.service", "the operator's unit is stopped and disabled"),
		row("user", in.GetProcess().GetUser(), in.GetKafkaUser(), ""),
		row("installation", in.GetKafkaHome(), path.Join(kafkaDir, version), fmt.Sprintf("Kafka %s from clean libs in the directory of the agent", version)),
		row("server.properties", in.GetConfigPath(), path.Join(path.Dir(managed), "server.properties"), "written by brokerium-agent; other tools must stop changing it"),
		row("KAFKA_HEAP_OPTS", in.GetJvm().GetHeapOpts(), heap, "heap of the role in the settings of the cluster"),
		row("KAFKA_OPTS", in.GetJvm().GetKafkaOpts(), opts, "the JMX exporter of the cluster"),
		row("KAFKA_JVM_PERFORMANCE_OPTS", in.GetJvm().GetPerformanceOpts(), strings.Join(performanceDefaults, " "), "those of kafka-run-class.sh"),
		row("LOG_DIR", cmp.Or(from, path.Join(in.GetKafkaHome(), "logs")), logDir, ""),
		row("logging", "the configuration of the installation", fmt.Sprintf("brokerium-agent: rolled files kept %d days, at most %d per log",
			limits.MaxAgeDays, limits.MaxFiles), ""),
	}
}
