// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package jmxexporter

import (
	"maps"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

type config struct {
	LowercaseOutputName bool `yaml:"lowercaseOutputName"`
	Rules               []struct {
		Pattern string            `yaml:"pattern"`
		Name    string            `yaml:"name"`
		Type    string            `yaml:"type"`
		Labels  map[string]string `yaml:"labels"`
	} `yaml:"rules"`
}

func parse(t *testing.T, p Profile) config {
	t.Helper()
	var c config
	if err := yaml.Unmarshal(p.Config(), &c); err != nil {
		t.Fatalf("%s: %v", p.Name, err)
	}
	if !c.LowercaseOutputName || len(c.Rules) == 0 {
		t.Fatalf("%s: lowercaseOutputName %v, %d rules", p.Name, c.LowercaseOutputName, len(c.Rules))
	}
	return c
}

var unsafeRe = regexp.MustCompile(`[^a-zA-Z0-9:_]+`)
var underscoresRe = regexp.MustCompile(`_+`)

// export names an attribute of an MBean as the exporter does: the first rule whose pattern matches
// "domain<properties><>attribute: value" anywhere, its name and labels with the groups of the
// pattern, characters outside [a-zA-Z0-9:_] and repeated underscores replaced by one underscore.
func export(t *testing.T, c config, bean string) (string, map[string]string) {
	t.Helper()
	for _, r := range c.Rules {
		re, err := regexp.Compile("^.*(?:" + r.Pattern + ").*$")
		if err != nil {
			t.Fatalf("pattern %q: %v", r.Pattern, err)
		}
		m := re.FindStringSubmatch(bean + ": 1")
		if m == nil {
			continue
		}
		expand := func(s string) string {
			for i := len(m) - 1; i > 0; i-- {
				s = strings.ReplaceAll(s, "$"+strconv.Itoa(i), m[i])
			}
			return s
		}
		name := underscoresRe.ReplaceAllString(unsafeRe.ReplaceAllString(expand(r.Name), "_"), "_")
		if c.LowercaseOutputName {
			name = strings.ToLower(name)
		}
		labels := map[string]string{}
		for k, v := range r.Labels {
			labels[expand(k)] = expand(v)
		}
		return name, labels
	}
	return "", nil
}

func TestProfilesNameTheMetricsOfThePanels(t *testing.T) {
	kraft, zk := parse(t, KRaft), parse(t, ZooKeeper)
	tests := []struct {
		bean, name string
		labels     map[string]string
		kraftOnly  bool
	}{
		{"kafka.server<type=BrokerTopicMetrics, name=BytesInPerSec><>Count", "kafka_server_brokertopicmetrics_bytesin_total", nil, false},
		{"kafka.server<type=BrokerTopicMetrics, name=BytesOutPerSec, topic=orders><>Count", "kafka_server_brokertopicmetrics_bytesout_total",
			map[string]string{"topic": "orders"}, false},
		{"kafka.server<type=BrokerTopicMetrics, name=MessagesInPerSec><>Count", "kafka_server_brokertopicmetrics_messagesin_total", nil, false},
		{"kafka.network<type=RequestMetrics, name=RequestsPerSec, request=Produce, version=11><>Count",
			"kafka_network_requestmetrics_requests_total", map[string]string{"request": "Produce", "version": "11"}, false},
		{"kafka.network<type=RequestMetrics, name=TotalTimeMs, request=Fetch><>99thPercentile", "kafka_network_requestmetrics_totaltimems",
			map[string]string{"request": "Fetch", "quantile": "0.99"}, false},
		{"kafka.network<type=SocketServer, name=NetworkProcessorAvgIdlePercent><>Value",
			"kafka_network_socketserver_networkprocessoravgidlepercent", nil, false},
		{"kafka.server<type=KafkaRequestHandlerPool, name=RequestHandlerAvgIdlePercent><>Count",
			"kafka_server_kafkarequesthandlerpool_requesthandleravgidlepercent_count", nil, false},
		{"kafka.server<type=ReplicaManager, name=PartitionCount><>Value", "kafka_server_replicamanager_partitioncount", nil, false},
		{"kafka.server<type=ReplicaManager, name=LeaderCount><>Value", "kafka_server_replicamanager_leadercount", nil, false},
		{"kafka.server<type=ReplicaManager, name=UnderReplicatedPartitions><>Value",
			"kafka_server_replicamanager_underreplicatedpartitions", nil, false},
		{"kafka.server<type=ReplicaManager, name=UnderMinIsrPartitionCount><>Value",
			"kafka_server_replicamanager_underminisrpartitioncount", nil, false},
		{"kafka.server<type=ReplicaManager, name=IsrShrinksPerSec><>Count", "kafka_server_replicamanager_isrshrinks_total", nil, false},
		{"kafka.server<type=ReplicaManager, name=IsrExpandsPerSec><>Count", "kafka_server_replicamanager_isrexpands_total", nil, false},
		{"kafka.controller<type=KafkaController, name=ActiveControllerCount><>Value",
			"kafka_controller_kafkacontroller_activecontrollercount", nil, false},
		{"kafka.controller<type=KafkaController, name=OfflinePartitionsCount><>Value",
			"kafka_controller_kafkacontroller_offlinepartitionscount", nil, false},
		{"kafka.log<type=Log, name=Size, topic=orders, partition=0><>Value", "kafka_log_log_size",
			map[string]string{"topic": "orders", "partition": "0"}, false},
		{"kafka.server<type=raft-metrics><>current-leader", "kafka_server_raft_metrics_current_leader", nil, true},
		{"kafka.server<type=raft-metrics><>current-epoch", "kafka_server_raft_metrics_current_epoch", nil, true},
	}
	for _, tt := range tests {
		for _, p := range []struct {
			profile Profile
			config  config
		}{{KRaft, kraft}, {ZooKeeper, zk}} {
			name, labels := export(t, p.config, tt.bean)
			want, wantLabels := tt.name, tt.labels
			if tt.kraftOnly && p.profile.Name == ZooKeeper.Name {
				want, wantLabels = "", nil
			}
			if wantLabels == nil && want != "" {
				wantLabels = map[string]string{}
			}
			if name != want || !maps.Equal(labels, wantLabels) {
				t.Errorf("%s exports %s as %s %v, want %q %v", p.profile.Name, tt.bean, name, labels, want, wantLabels)
			}
		}
	}
}

func TestFor(t *testing.T) {
	tests := []struct {
		mode, role string
		want       Profile
	}{
		{"kraft", "broker", KRaft},
		{"kraft", "combined", KRaft},
		{"kraft", "controller", KRaft},
		{"", "broker", KRaft},
		{"zookeeper", "broker", ZooKeeper},
		{"migration", "broker", ZooKeeper},
		{"migration", "controller", KRaft},
	}
	for _, tt := range tests {
		if got := For(tt.mode, tt.role); got.Name != tt.want.Name {
			t.Errorf("For(%q, %q) = %s, want %s", tt.mode, tt.role, got.Name, tt.want.Name)
		}
	}
}

func TestConfigIsACopy(t *testing.T) {
	c := KRaft.Config()
	c[0] = 'X'
	if KRaft.Config()[0] == 'X' {
		t.Error("changing the returned configuration changed the profile")
	}
	if !strings.HasPrefix(string(KRaft.Config()), "# SPDX-License-Identifier: Apache-2.0\n") {
		t.Error("the profile lost its license header")
	}
}
