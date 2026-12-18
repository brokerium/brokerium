// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package configuration

import (
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/kafkaconfig"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/store"
)

func catalog(t *testing.T, version string) *kafkaconfig.Catalog {
	t.Helper()
	c, _ := kafkaconfig.For(version)
	if c == nil {
		t.Fatalf("no catalog for %s", version)
	}
	return c
}

// managedChecker checks the configuration of an agent cluster with brokers 101 to 103.
func managedChecker(t *testing.T) checker {
	t.Helper()
	return checker{catalog: catalog(t, "4.4"), brokers: map[int32]bool{101: true, 102: true, 103: true},
		defaults: nodes.Defaults(&store.Cluster{Provider: store.ProviderAgent, Settings: map[string]any{"replicationFactor": 3, "minIsr": 2}})}
}

var errNoAgents = errors.New("the brokers of this cluster do not run brokerium-agent")

func TestCheckValues(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		key     string
		value   string
		want    string
		problem string
	}{
		{name: "boolean", key: "unclean.leader.election.enable", value: " TRUE ", want: "true"},
		{name: "int", key: "num.io.threads", value: " 16", want: "16"},
		{name: "long", key: "log.retention.ms", value: "86400000", want: "86400000"},
		{name: "double", key: "log.cleaner.min.cleanable.ratio", value: "0.50", want: "0.5"},
		{name: "whole double", key: "log.cleaner.min.cleanable.ratio", value: "1", want: "1.0"},
		{name: "large double", key: "log.cleaner.io.max.bytes.per.second", value: "104857600", want: "1.048576E8"},
		{name: "largest double", key: "log.cleaner.io.max.bytes.per.second", value: "1.7976931348623157E308",
			want: "1.7976931348623157E308"},
		{name: "small double", key: "log.cleaner.io.max.bytes.per.second", value: "0.0001", want: "1.0E-4"},
		{name: "list", key: "log.cleanup.policy", value: "delete, compact", want: "delete,compact"},
		{name: "string", key: "compression.type", value: "zstd", want: "zstd"},
		{name: "default value", key: "num.partitions", value: "1", want: "1"},
		{name: "unknown key", key: "no.such.key", value: "1", problem: "no.such.key is not a broker key of Kafka 4.4"},
		{name: "topic key", key: "retention.ms", value: "1", problem: "retention.ms is a key of topics"},
		{name: "node id", key: "node.id", value: "7", problem: "node.id is set by Brokerium from the node id of each node"},
		{name: "listeners", key: "listeners", value: "PLAINTEXT://:9092", problem: "set by Brokerium from the listeners of the nodes"},
		{name: "log directories", key: "log.dirs", value: "/data", problem: "set by Brokerium from the data directories"},
		{name: "quorum", key: "controller.quorum.voters", value: "1@c:9093", problem: "the controller quorum"},
		{name: "TLS", key: "ssl.client.auth", value: "required", problem: "the listeners and security of the nodes"},
		{name: "secret", key: "delegation.token.secret.key", value: "s3cret", problem: "holds a secret"},
		{name: "not a number", key: "num.io.threads", value: "many", problem: "must be a whole number from -2147483648 to 2147483647"},
		{name: "beyond int", key: "num.io.threads", value: "3000000000", problem: "must be a whole number"},
		{name: "beyond short", key: "offsets.topic.replication.factor", value: "40000", problem: "from -32768 to 32767"},
		{name: "boolean as yes", key: "auto.create.topics.enable", value: "yes", problem: "must be true or false"},
		{name: "not a double", key: "log.cleaner.min.cleanable.ratio", value: "NaN", problem: "must be a number"},
		{name: "empty list item", key: "log.cleanup.policy", value: "delete,,compact", problem: "empty item"},
		{name: "class", key: "alter.config.policy.class.name", value: "not a class", problem: "the name of a Java class"},
		{name: "backslash", key: "compression.type", value: `zstd\`, problem: `reads \ as an escape`},
		{name: "control character", key: "compression.type", value: "zstd\nlz4", problem: "control characters"},
		{name: "no partitions", key: "num.partitions", value: "0", problem: "num.partitions: must be at least 1"},
		{name: "no threads", key: "num.io.threads", value: "-1", problem: "must be at least 1"},
		{name: "ratio above 1", key: "log.cleaner.min.cleanable.ratio", value: "1.5", problem: "must be from 0 to 1"},
		{name: "more replicas than brokers", key: "default.replication.factor", value: "4", problem: "4 is more than the 3 broker(s)"},
		{name: "min ISR above the replication factor", key: "min.insync.replicas", value: "4",
			problem: "min.insync.replicas 4 is more than default.replication.factor 3"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, problems := managedChecker(t).check(Desired{Cluster: map[string]string{tt.key: tt.value}})
			if tt.problem == "" {
				if len(problems) > 0 || got.Cluster[tt.key] != tt.want {
					t.Errorf("%s=%q: %q, %v; want %q", tt.key, tt.value, got.Cluster[tt.key], problems, tt.want)
				}
				return
			}
			if !hasProblem(problems, tt.key, tt.problem) {
				t.Errorf("%s=%q: problems %v, want %q", tt.key, tt.value, problems, tt.problem)
			}
		})
	}
}

func hasProblem(problems []Problem, key, text string) bool {
	for _, p := range problems {
		if p.Key == key && strings.Contains(p.Message, text) {
			return true
		}
	}
	return false
}

func TestCheckStaticKeys(t *testing.T) {
	t.Parallel()
	k := managedChecker(t)
	if _, problems := k.check(Desired{Cluster: map[string]string{"log.retention.hours": "72", "num.partitions": "3"}}); len(problems) > 0 {
		t.Errorf("static keys on a cluster Brokerium runs: %v", problems)
	}
	k.static = errNoAgents
	_, problems := k.check(Desired{Cluster: map[string]string{"log.retention.hours": "72", "log.retention.ms": "86400000"},
		BrokerHeap: "-Xms1g -Xmx1g"})
	if !hasProblem(problems, "log.retention.hours", "log.retention.hours is static, so it changes only in server.properties: "+errNoAgents.Error()) ||
		!hasProblem(problems, "log.retention.hours", "set log.retention.ms instead") {
		t.Errorf("a static key without agents: %v", problems)
	}
	if !hasProblem(problems, "brokerHeap", "the heap of the brokers: it is set in the environment of the nodes") {
		t.Errorf("a heap without agents: %v", problems)
	}
	if hasProblem(problems, "log.retention.ms", "") {
		t.Errorf("a dynamic key without agents is refused: %v", problems)
	}
}

func TestCheckBrokerValues(t *testing.T) {
	t.Parallel()
	got, problems := managedChecker(t).check(Desired{Brokers: map[int32]map[string]string{
		101: {"num.io.threads": "16", "log.retention.ms": "3600000"},
		102: {"num.partitions": "3"},
		104: {"num.io.threads": "4"},
		103: {},
	}})
	if want := map[string]string{"num.io.threads": "16", "log.retention.ms": "3600000"}; !maps.Equal(got.Brokers[101], want) {
		t.Errorf("values of broker 101 = %v, want %v", got.Brokers[101], want)
	}
	if _, ok := got.Brokers[103]; ok {
		t.Error("an empty set of values of a broker stays")
	}
	var static, unregistered bool
	for _, p := range problems {
		switch {
		case p.Broker != nil && *p.Broker == 102 && strings.Contains(p.Message, "num.partitions is static and applies to every node"):
			static = true
		case p.Broker != nil && *p.Broker == 104 && strings.Contains(p.Message, "broker 104 is not registered"):
			unregistered = true
		}
	}
	if !static || !unregistered || len(problems) != 2 {
		t.Errorf("problems %v, want a static key of broker 102 and the unregistered broker 104", problems)
	}
}

func TestCheckPerBrokerKeys(t *testing.T) {
	t.Parallel()
	cat := &kafkaconfig.Catalog{Line: "4.4", Version: "4.4.0", Broker: []kafkaconfig.Key{
		{Name: "a.per.broker.key", Type: "int", UpdateMode: kafkaconfig.PerBroker},
	}}
	k := checker{catalog: cat, brokers: map[int32]bool{101: true}}
	_, problems := k.check(Desired{Cluster: map[string]string{"a.per.broker.key": "1"}, Brokers: map[int32]map[string]string{101: {"a.per.broker.key": "2"}}})
	if len(problems) != 1 || !hasProblem(problems, "a.per.broker.key", "changes only for single brokers") || problems[0].Broker != nil {
		t.Errorf("problems %v, want one for the value of the cluster", problems)
	}
}

func TestCheckHeap(t *testing.T) {
	t.Parallel()
	tests := []struct {
		heap, want, problem string
	}{
		{heap: "", want: ""},
		{heap: " -Xms1g   -Xmx2g ", want: "-Xms1g -Xmx2g"},
		{heap: "-Xmx512m -Xms512m", want: "-Xmx512m -Xms512m"},
		{heap: "-Xmx1g", problem: "set both -Xms and -Xmx"},
		{heap: "-Xms2g -Xmx1g", problem: "-Xms is larger than -Xmx"},
		{heap: "-Xms128m -Xmx128m", problem: "at least 256m"},
		{heap: "-Xms1g -Xms1g -Xmx1g", problem: "-Xms appears twice"},
		{heap: "-Xms1g -Xmx1g -XX:+UseG1GC", problem: "only -Xms<size> and -Xmx<size>"},
	}
	for _, tt := range tests {
		got, problems := managedChecker(t).check(Desired{ControllerHeap: tt.heap})
		switch {
		case tt.problem == "" && (len(problems) > 0 || got.ControllerHeap != tt.want):
			t.Errorf("%q: %q, %v; want %q", tt.heap, got.ControllerHeap, problems, tt.want)
		case tt.problem != "" && !hasProblem(problems, "controllerHeap", tt.problem):
			t.Errorf("%q: problems %v, want %q", tt.heap, problems, tt.problem)
		}
	}

	// The settings of clusters that Brokerium bootstrapped name -Xmx first, the dashboard -Xms.
	k := managedChecker(t)
	k.heaps = [2]string{"-Xmx512m -Xms512m", ""}
	if got, problems := k.check(Desired{BrokerHeap: "-Xms512m -Xmx512m"}); len(problems) > 0 || got.BrokerHeap != "-Xmx512m -Xms512m" {
		t.Errorf("the heap of the settings in another order: %q, %v", got.BrokerHeap, problems)
	}
	k.static = errNoAgents
	if got, problems := k.check(Desired{BrokerHeap: "-Xms512m -Xmx512m"}); len(problems) > 0 || got.BrokerHeap != "-Xmx512m -Xms512m" {
		t.Errorf("the heap of the settings in another order without agents: %q, %v", got.BrokerHeap, problems)
	}
}

func TestInvalidError(t *testing.T) {
	t.Parallel()
	err := &InvalidError{Problems: []Problem{{Key: "a", Message: "a: wrong"}, {Key: "b", Message: "b: wrong"}}}
	if got := err.Error(); got != "the configuration has 2 problem(s): a: wrong; b: wrong" {
		t.Errorf("Error() = %q", got)
	}
}

func TestCheckKeptValues(t *testing.T) {
	t.Parallel()
	k := managedChecker(t)
	k.stored = &store.KafkaConfiguration{Cluster: map[string]string{"confluent.custom": "x"},
		Brokers: map[int32]map[string]string{101: {"num.partitions": "3"}, 1: {"log.segment.bytes": "536870912"}}}
	got, problems := k.check(Desired{Cluster: map[string]string{"confluent.custom": "x"},
		Brokers: map[int32]map[string]string{101: {"num.partitions": "3"}, 1: {"log.segment.bytes": "536870912"}}})
	if len(problems) != 0 || got.Cluster["confluent.custom"] != "x" || got.Brokers[101]["num.partitions"] != "3" ||
		got.Brokers[1]["log.segment.bytes"] != "536870912" {
		t.Errorf("values a takeover kept: %v, problems %v", got, problems)
	}
	_, problems = k.check(Desired{Cluster: map[string]string{"confluent.custom": "y"},
		Brokers: map[int32]map[string]string{101: {"num.partitions": "6"}, 1: {"log.segment.bytes": "1073741824"}}})
	if len(problems) != 3 {
		t.Errorf("changed values pass: problems %v", problems)
	}
}
