// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package takeover

import (
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/store"
	agentv1 "github.com/brokerium/brokerium/proto/brokerium/agent/v1"
)

// adoptedNode is an adopted node of cluster c1 whose agent reports the data directories dirs.
func adoptedNode(id, name, role string, kafkaID int32, dirs ...string) *store.Node {
	cluster := "c1"
	raw, _ := json.Marshal(map[string]any{"adopted": true, "meta": map[string]any{"clusterId": "MkU3OEVBNTcwNTJENDM2Qk", "formatted": true},
		"paths": map[string]any{"dataDirs": dirs, "logDir": "/var/lib/brokerium-agent/logs", "kafkaDir": "/opt/brokerium/kafka",
			"managedDir": "/var/lib/brokerium-agent/kafka", "artifactsDir": "/opt/brokerium/artifacts"}})
	return &store.Node{ID: id, Name: name, Hostname: name, AdvertisedHost: name, ClusterID: &cluster, Role: role, KafkaNodeID: &kafkaID,
		Status: raw, HostFacts: json.RawMessage(`{"addresses": ["10.0.0.` + id[len(id)-1:] + `"]}`)}
}

// inspection is what an agent finds on an adopted node run by kafka.service.
func inspection(props map[string]string, dirs ...string) *agentv1.KafkaInspection {
	return &agentv1.KafkaInspection{ConfigPath: "/etc/kafka/server.properties", ConfigSha256: strings.Repeat("a", 64), Properties: props,
		Unit: &agentv1.KafkaUnit{Name: "kafka.service", MainPid: 4242, ActiveState: "active"}, TakeoverUnit: "kafka.service", KafkaUser: "kafka",
		Process:      &agentv1.KafkaProcess{Pid: 4242, Version: "3.9.1", User: "kafka"},
		Jvm:          &agentv1.JvmOptions{HeapOpts: "-Xmx2G -Xms2G", PerformanceOpts: "-server -XX:+UseG1GC -XX:MaxGCPauseMillis=20"},
		KafkaVersion: "3.9.1", KafkaHome: "/opt/kafka", DataDirs: dirs}
}

func controllerFile() map[string]string {
	return map[string]string{"process.roles": "controller", "node.id": "1", "controller.quorum.voters": "1@kafka-c1:9093",
		"listeners": "CONTROLLER://:9093", "controller.listener.names": "CONTROLLER", "listener.security.protocol.map": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
		"log.dirs": "/data/meta", "num.network.threads": "3", "log.retention.hours": "168"}
}

func brokerFile(id, host string) map[string]string {
	return map[string]string{"process.roles": "broker", "node.id": id, "controller.quorum.voters": "1@kafka-c1:9093",
		"listeners": "PLAINTEXT://:9092", "advertised.listeners": "PLAINTEXT://" + host + ":9092", "controller.listener.names": "CONTROLLER",
		"listener.security.protocol.map": "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT", "log.dirs": "/data/k" + id, "num.network.threads": "3",
		"log.retention.hours": "72", "num.io.threads": "8", "broker.rack": "r1"}
}

// labCluster is cluster c1 of an adopted controller 1 and brokers 101 and 102 with what their agents
// found.
func labCluster() importInput {
	c := &store.Cluster{ID: "c1", Name: "prod", Provider: store.ProviderAgent, Settings: map[string]any{}}
	ctl := adoptedNode("n1", "kafka-c1", nodes.RoleController, 1, "/data/meta")
	b1 := adoptedNode("n2", "kafka-b1", nodes.RoleBroker, 101, "/data/k101")
	b2 := adoptedNode("n3", "kafka-b2", nodes.RoleBroker, 102, "/data/k102")
	f2 := brokerFile("102", "kafka-b2.example.com")
	f2["num.io.threads"] = "16"
	in2 := inspection(f2, "/data/k102")
	in2.SecretKeys = []string{"password.encoder.secret", "listener.name.sasl_ssl.scram-sha-512.sasl.jaas.config"}
	in2.Jvm.KafkaOpts = "-javaagent:/opt/jmx/jmx_prometheus_javaagent-0.20.0.jar=7071:/etc/kafka/jmx.yml -Djava.net.preferIPv4Stack=true"
	in2.Jvm.JavaAgents = []string{"-javaagent:/opt/jmx/jmx_prometheus_javaagent-0.20.0.jar=7071:/etc/kafka/jmx.yml"}
	ctlIn := inspection(controllerFile(), "/data/meta")
	ctlIn.Jvm.HeapOpts = "-Xmx512m -Xms512m"
	return importInput{cluster: c, list: []*store.Node{ctl, b1, b2}, stored: &store.KafkaConfiguration{Cluster: map[string]string{},
		Brokers: map[int32]map[string]string{}},
		taking: []candidate{{node: ctl, in: ctlIn}, {node: b1, in: inspection(brokerFile("101", "kafka-b1"), "/data/k101")}, {node: b2, in: in2}}}
}

func TestImportNodes(t *testing.T) {
	t.Parallel()
	in := labCluster()
	imp, err := importNodes(in)
	if err != nil {
		t.Fatal(err)
	}
	s := imp.settings
	switch {
	case imp.version != "3.9.1" || s.KafkaVersion != "3.9.1" || s.Quorum != "static" || s.KafkaClusterID != "MkU3OEVBNTcwNTJENDM2Qk":
		t.Errorf("version %q, settings %+v", imp.version, s)
	case s.BrokerHeap != "-Xmx2G -Xms2G" || s.ControllerHeap != "-Xmx512m -Xms512m" || s.ReplicationFactor != 1 || s.MinISR != 1:
		t.Errorf("heaps %q %q, replication %d %d", s.BrokerHeap, s.ControllerHeap, s.ReplicationFactor, s.MinISR)
	case s.Listeners != nil:
		t.Errorf("listeners of Kafka stay the defaults: %+v", s.Listeners)
	case !maps.Equal(imp.hosts, map[string]string{"n3": "kafka-b2.example.com"}):
		t.Errorf("hosts %v", imp.hosts)
	case imp.exporter == nil || imp.exporter.Port != 7071 || imp.exporter.Version != nodes.JMXExporter.Version || imp.exporter.ClusterID != "c1":
		t.Errorf("exporter %+v", imp.exporter)
	}
	cfg := imp.config
	if !maps.Equal(cfg.Cluster, map[string]string{"num.network.threads": "3"}) {
		t.Errorf("values of the cluster %v", cfg.Cluster)
	}
	b2 := cfg.Brokers[102]
	if b2["num.io.threads"] != "16" || b2["log.retention.hours"] != "72" || b2["auto.create.topics.enable"] != "true" ||
		b2["offsets.topic.replication.factor"] != "3" {
		t.Errorf("values of broker 102 %v", b2)
	}
	if _, owned := b2["broker.rack"]; owned {
		t.Error("broker.rack belongs to the rack of the node")
	}
	ctl := cfg.Brokers[1]
	if ctl["log.retention.hours"] != "168" || ctl["auto.create.topics.enable"] != "true" {
		t.Errorf("values of controller 1 %v", ctl)
	}
	if _, ok := ctl["offsets.topic.replication.factor"]; ok {
		t.Errorf("controller 1 pins a default of the brokers: %v", ctl)
	}
	for _, want := range []string{"KAFKA_OPTS -Djava.net.preferIPv4Stack=true of kafka-b2 are not kept",
		"listener.name.sasl_ssl.scram-sha-512.sasl.jaas.config of kafka-b2 belong to TLS and SASL", "metric names may change"} {
		if !slices.ContainsFunc(imp.warnings, func(w string) bool { return strings.Contains(w, want) }) {
			t.Errorf("no warning %q in %q", want, imp.warnings)
		}
	}
}

func TestImportKeepsTheModelOfTheCluster(t *testing.T) {
	t.Parallel()
	in := labCluster()
	for _, c := range in.taking {
		c.in.Properties["listeners"] = strings.ReplaceAll(c.in.Properties["listeners"], "PLAINTEXT://:9092", "CLIENT://10.0.0."+c.node.ID[1:]+":19092")
		c.in.Properties["advertised.listeners"] = strings.ReplaceAll(c.in.Properties["advertised.listeners"], "PLAINTEXT://", "CLIENT://")
		c.in.Properties["advertised.listeners"] = strings.ReplaceAll(c.in.Properties["advertised.listeners"], ":9092", ":19092")
		c.in.Properties["listener.security.protocol.map"] = "CONTROLLER:PLAINTEXT,CLIENT:PLAINTEXT"
		c.in.Properties["inter.broker.listener.name"] = "CLIENT"
	}
	imp, err := importNodes(in)
	if err != nil {
		t.Fatal(err)
	}
	ls := imp.settings.Listeners
	if ls == nil || len(ls.Clients) != 1 || ls.Clients[0].Name != "CLIENT" || ls.Clients[0].Port != 19092 || ls.InterBroker != "CLIENT" ||
		ls.Controller.Port != 9093 || !maps.Equal(ls.Bind, map[string]string{"n2": "10.0.0.2", "n3": "10.0.0.3"}) {
		t.Fatalf("listeners %+v", ls)
	}
	in.cluster.Settings = imp.settings.Map()
	in.list = append(in.list, &store.Node{ID: "n9", Name: "kafka-b9", ClusterID: in.list[0].ClusterID, Role: nodes.RoleBroker,
		KafkaNodeID: new(int32(109)), Status: json.RawMessage(`{}`)})
	in.taking = in.taking[2:]
	in.taking[0].in.Properties["listeners"] = "CLIENT://:29092"
	if _, err := importNodes(in); err == nil || !strings.Contains(err.Error(), "not those of the other brokers") {
		t.Errorf("listeners other than those of the cluster: %v", err)
	}
}

func TestImportRefuses(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		change func(in *importInput)
		want   string
	}{
		{"SASL listener", func(in *importInput) {
			in.taking[1].in.Properties["listener.security.protocol.map"] = "CONTROLLER:PLAINTEXT,PLAINTEXT:SASL_PLAINTEXT"
		}, "PLAINTEXT listeners only"},
		{"controller listener of another name", func(in *importInput) { in.taking[0].in.Properties["controller.listener.names"] = "CTL" },
			"rename it first"},
		{"node id", func(in *importInput) { in.taking[1].in.Properties["node.id"] = "7" }, "Brokerium knows it as node 101"},
		{"role", func(in *importInput) { in.taking[1].in.Properties["process.roles"] = "broker,controller" }, "knows it as broker"},
		{"ZooKeeper", func(in *importInput) { in.taking[1].in.Properties["zookeeper.connect"] = "zk:2181" }, "needs KRaft"},
		{"releases", func(in *importInput) { in.taking[2].in.KafkaVersion = "3.9.0" }, "run one release on every node first"},
		{"no takeover unit", func(in *importInput) { in.taking[1].in.TakeoverUnit = "" }, "BROKERIUM_AGENT_TAKEOVER_UNIT"},
		{"not under the unit", func(in *importInput) { in.taking[1].in.Unit.MainPid = 0 }, "does not run under kafka.service"},
		{"not running", func(in *importInput) { in.taking[1].in.Process.Pid = 0 }, "no Kafka runs on kafka-b1"},
		{"another account", func(in *importInput) { in.taking[1].in.Process.User = "root" }, "runs as root"},
		{"unknown voter", func(in *importInput) {
			for _, c := range in.taking {
				c.in.Properties["controller.quorum.voters"] = "1@kafka-c1:9093,2@kafka-c2:9093"
			}
		}, "controller 2 in controller.quorum.voters runs on no node of Brokerium"},
		{"another configuration", func(in *importInput) { in.taking[1].in.DataDirs = []string{"/srv/kafka"} }, "BROKERIUM_AGENT_KAFKA_CONFIG"},
		{"several advertised hosts", func(in *importInput) {
			p := in.taking[1].in.Properties
			p["listeners"], p["advertised.listeners"] = "PLAINTEXT://:9092,EXTERNAL://:9094", "PLAINTEXT://a:9092,EXTERNAL://b:9094"
			p["listener.security.protocol.map"] = "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,EXTERNAL:PLAINTEXT"
		}, "several hosts"},
	}
	for _, tt := range tests {
		in := labCluster()
		tt.change(&in)
		if _, err := importNodes(in); err == nil || !strings.Contains(err.Error(), tt.want) {
			t.Errorf("%s: %v, want %q", tt.name, err, tt.want)
		}
	}
}

func TestImportKeepsStoredValues(t *testing.T) {
	t.Parallel()
	in := labCluster()
	in.stored = &store.KafkaConfiguration{Revision: 3, Cluster: map[string]string{"log.retention.hours": "24"},
		Brokers: map[int32]map[string]string{101: {"num.io.threads": "12"}}}
	imp, err := importNodes(in)
	if err != nil {
		t.Fatal(err)
	}
	cfg := imp.config
	if !maps.Equal(cfg.Cluster, map[string]string{"log.retention.hours": "24"}) || cfg.Revision != 3 {
		t.Errorf("values of the cluster %v, revision %d", cfg.Cluster, cfg.Revision)
	}
	if cfg.Brokers[101]["num.io.threads"] != "12" || cfg.Brokers[101]["log.retention.hours"] != "72" || cfg.Brokers[101]["num.network.threads"] != "3" {
		t.Errorf("values of broker 101 %v", cfg.Brokers[101])
	}
	if !slices.ContainsFunc(imp.warnings, func(w string) bool { return strings.Contains(w, "num.io.threads of kafka-b1 becomes 12") }) {
		t.Errorf("warnings %q", imp.warnings)
	}
}

func TestExporterOf(t *testing.T) {
	t.Parallel()
	n := adoptedNode("n2", "kafka-b1", nodes.RoleBroker, 101)
	tests := []struct {
		agent string
		port  int
		bind  string
	}{
		{"-javaagent:/opt/jmx/jmx_prometheus_javaagent-0.20.0.jar=7071:/etc/kafka/jmx.yml", 7071, store.ExporterBindAll},
		{"-javaagent:/opt/jmx/jmx_prometheus_javaagent-1.0.1.jar=0.0.0.0:7072:/etc/kafka/jmx.yml", 7072, store.ExporterBindAll},
		{"-javaagent:jmx_prometheus_javaagent.jar=10.0.0.2:7073:/etc/kafka/jmx.yml", 7073, store.ExporterBindNode},
		{"-javaagent:/opt/newrelic/newrelic.jar", 0, ""},
		{"-javaagent:/opt/jmx/jmx_prometheus_javaagent-0.20.0.jar=/etc/kafka/jmx.yml", 0, ""},
	}
	for _, tt := range tests {
		var warnings []string
		e := exporterOf(n, []string{tt.agent}, func(w string) { warnings = append(warnings, w) })
		switch {
		case tt.port == 0 && (e != nil || len(warnings) != 1):
			t.Errorf("%s: exporter %+v, warnings %q", tt.agent, e, warnings)
		case tt.port != 0 && (e == nil || e.Port != tt.port || e.Bind != tt.bind):
			t.Errorf("%s: exporter %+v", tt.agent, e)
		}
	}
}
