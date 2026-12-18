// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package problems

import (
	"reflect"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/store"
)

// static is an entry of server.properties.
func static(name, value string) kafka.ConfigEntry {
	return kafka.ConfigEntry{Name: name, Value: value, Source: "STATIC_BROKER_CONFIG"}
}

// configsOf gives every broker the common entries and then its own, which replace common ones of
// the same name.
func configsOf(ids []int32, common []kafka.ConfigEntry, own map[int32][]kafka.ConfigEntry) map[int32][]kafka.ConfigEntry {
	out := map[int32][]kafka.ConfigEntry{}
	for _, id := range ids {
		byName := map[string]kafka.ConfigEntry{}
		for _, e := range append(append([]kafka.ConfigEntry{}, common...), own[id]...) {
			byName[e.Name] = e
		}
		for _, e := range byName {
			out[id] = append(out[id], e)
		}
	}
	return out
}

var threeBrokers = []int32{101, 102, 103}

func findingsWith(v *cluster.View, configs map[int32][]kafka.ConfigEntry) []Finding {
	return Evaluate(&Input{View: v, Now: testNow, BrokerConfigs: configs})
}

func TestBrokerConfigsDiffer(t *testing.T) {
	t.Parallel()
	common := []kafka.ConfigEntry{static("num.io.threads", "8"), {Name: "log.retention.ms", Value: "604800000", Source: "DEFAULT_CONFIG"}}
	readOnly := func(e kafka.ConfigEntry) kafka.ConfigEntry { e.ReadOnly = true; return e }
	tests := []struct {
		name     string
		own      map[int32][]kafka.ConfigEntry
		evidence []Evidence
		fixKeys  []string
	}{
		{name: "the same configs"},
		{name: "a dynamic config differs",
			own:      map[int32][]kafka.ConfigEntry{101: {{Name: "log.retention.ms", Value: "1000", Source: "DYNAMIC_BROKER_CONFIG"}}},
			evidence: []Evidence{{"log.retention.ms", "1000 on 101; 604800000 on 102 and 103"}}, fixKeys: []string{"log.retention.ms"}},
		{name: "a read-only config differs",
			own: map[int32][]kafka.ConfigEntry{102: {readOnly(static("num.io.threads", "16"))}, 101: {readOnly(static("num.io.threads", "8"))},
				103: {readOnly(static("num.io.threads", "8"))}},
			evidence: []Evidence{{"num.io.threads", "8 on 101 and 103; 16 on 102"}}},
		{name: "defaults of different releases",
			own: map[int32][]kafka.ConfigEntry{103: {{Name: "log.retention.ms", Value: "1", Source: "DEFAULT_CONFIG"}}}},
		{name: "keys that differ by design", own: map[int32][]kafka.ConfigEntry{
			101: {static("broker.id", "101"), static("listeners", "A://:1"), static("broker.rack", "a"), static("log.dirs", "/a"),
				static("process.roles", "broker,controller"), static("listener.name.a.ssl.keystore.location", "/a.jks"),
				static("ssl.keystore.location", "/k1"), {Name: kafka.LeaderThrottleRate, Value: "1", Source: "DYNAMIC_BROKER_CONFIG"},
				{Name: kafka.CordonedLogDirs, Value: "*", Source: "DYNAMIC_BROKER_CONFIG"}},
			102: {static("broker.id", "102"), static("listeners", "A://:2"), static("broker.rack", "b"), static("log.dirs", "/b"),
				static("process.roles", "broker"), static("listener.name.a.ssl.keystore.location", "/b.jks"),
				static("ssl.keystore.location", "/k2")}}},
		{name: "a sensitive config", own: map[int32][]kafka.ConfigEntry{
			101: {{Name: "ssl.key.password", Sensitive: true, Source: "STATIC_BROKER_CONFIG"}}, 102: {static("ssl.key.password", "")}}},
		{name: "a config that one broker does not know",
			own: map[int32][]kafka.ConfigEntry{101: {static("new.in.4.4", "x")}}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fs := findingsWith(view(brokers(3)), configsOf(threeBrokers, common, tc.own))
			if tc.evidence == nil {
				if len(fs) != 0 {
					t.Fatalf("findings %v: %+v", codesOf(fs), fs[0].Evidence)
				}
				return
			}
			if len(fs) != 1 || fs[0].Code != "broker-configs-differ" || fs[0].Severity != SeverityWarning {
				t.Fatalf("findings %v", codesOf(fs))
			}
			if !reflect.DeepEqual(fs[0].Evidence, tc.evidence) {
				t.Errorf("evidence %+v, want %+v", fs[0].Evidence, tc.evidence)
			}
			if tc.fixKeys == nil {
				if len(fs[0].Fixes) != 0 {
					t.Errorf("fixes %+v for read-only configs", fs[0].Fixes)
				}
				return
			}
			if len(fs[0].Fixes) != 1 || fs[0].Fixes[0].Operation != OpAlignBrokerConfigs ||
				!reflect.DeepEqual(fs[0].Fixes[0].Params.(AlignParams).Keys, tc.fixKeys) {
				t.Errorf("fixes %+v, want align-broker-configs of %v", fs[0].Fixes, tc.fixKeys)
			}
		})
	}
	one := findingsWith(view(brokers(1)), configsOf([]int32{101}, common, nil))
	if len(one) != 0 {
		t.Errorf("a single broker: %v", codesOf(one))
	}
}

func TestBrokerVersions(t *testing.T) {
	t.Parallel()
	mixed := view(brokers(3))
	mixed.Snapshot.Brokers[0].Version, mixed.Snapshot.Brokers[1].Version, mixed.Snapshot.Brokers[2].Version = "3.9", "3.5", "3.5"
	mixed.Snapshot.MixedVersions = true
	mixed.Health.Issues = []cluster.Issue{{Severity: "info", Code: "mixed_versions", Message: "the brokers run different Kafka versions"}}
	fs := findings(mixed)
	if len(fs) != 1 || fs[0].Code != "broker-versions-differ" || fs[0].Severity != SeverityWarning {
		t.Fatalf("findings %v, want broker-versions-differ instead of the health issue", codesOf(fs))
	}
	want := []Evidence{{"Kafka 3.5", "broker(s) 102 and 103"}, {"Kafka 3.9", "broker(s) 101"}}
	if !reflect.DeepEqual(fs[0].Evidence, want) || !strings.Contains(fs[0].Explanation, "3.5 on 102 and 103, 3.9 on 101") {
		t.Errorf("finding %+v", fs[0])
	}
	same := view(brokers(3))
	for i := range same.Snapshot.Brokers {
		same.Snapshot.Brokers[i].Version = "4.3"
	}
	if fs := findings(same); len(fs) != 0 {
		t.Errorf("one release: %v", codesOf(fs))
	}
}

func TestMetadataVersionBehind(t *testing.T) {
	t.Parallel()
	behind := func(mode string, mixed bool, finalized, supported int16) *cluster.View {
		v := view(brokers(3))
		v.Snapshot.Mode, v.Snapshot.MixedVersions = mode, mixed
		v.Snapshot.Features = []kafka.Feature{{Name: "metadata.version", Finalized: finalized, SupportedMax: supported},
			{Name: "kraft.version", Finalized: 0, SupportedMax: 1}}
		return v
	}
	fs := findings(behind(kafka.ModeKRaft, false, 26, 30))
	if len(fs) != 1 || fs[0].Code != "metadata-version-behind" || fs[0].Severity != SeverityInfo ||
		len(fs[0].Fixes) != 1 || fs[0].Fixes[0].Operation != "finalize-upgrade" {
		t.Fatalf("findings %v: %+v", codesOf(fs), fs)
	}
	if want := []Evidence{{"metadata.version", "4.1-IV0"}, {"supported by the brokers", "4.3-IV0"}}; !reflect.DeepEqual(fs[0].Evidence, want) {
		t.Errorf("evidence %+v", fs[0].Evidence)
	}
	for name, v := range map[string]*cluster.View{
		"finalized":       behind(kafka.ModeKRaft, false, 30, 30),
		"mixed versions":  behind(kafka.ModeKRaft, true, 26, 30),
		"ZooKeeper mode":  behind(kafka.ModeZooKeeper, false, 0, 0),
		"migration mode":  behind(kafka.ModeMigration, false, 26, 30),
		"unknown feature": behind(kafka.ModeKRaft, false, 0, 30),
	} {
		var codes []string
		for _, f := range findings(v) {
			if f.Code == "metadata-version-behind" {
				codes = append(codes, f.Code)
			}
		}
		if len(codes) != 0 {
			t.Errorf("%s: %v", name, codes)
		}
	}
	noFinalize := behind(kafka.ModeKRaft, false, 26, 30)
	noFinalize.Capabilities.FinalizeFeatures = false
	if fs := findings(noFinalize); len(fs) != 1 || len(fs[0].Fixes) != 0 {
		t.Errorf("without the capability to finalize: %+v", fs)
	}
}

func TestInterBrokerProtocolBehind(t *testing.T) {
	t.Parallel()
	zk := func(mode string) *cluster.View {
		v := view(brokers(4))
		v.Snapshot.Mode = mode
		for i, b := range []struct{ ibp, version string }{
			{"3.5-IV2", "3.9"}, {"3.9-IV0", "3.9"}, {"3.4", "3.4 to 3.5"}, {"latest", "3.9"},
		} {
			v.Snapshot.Brokers[i].InterBrokerProtocolVersion, v.Snapshot.Brokers[i].Version = b.ibp, b.version
		}
		return v
	}
	fs := findings(zk(kafka.ModeZooKeeper))
	if len(fs) != 1 || fs[0].Code != "inter-broker-protocol-behind" || fs[0].Severity != SeverityInfo || len(fs[0].Fixes) != 0 {
		t.Fatalf("findings %v", codesOf(fs))
	}
	want := []Evidence{{"broker 101", "inter.broker.protocol.version 3.5-IV2, Kafka 3.9"}}
	if !reflect.DeepEqual(fs[0].Evidence, want) || !strings.Contains(fs[0].Explanation, "broker 101") {
		t.Errorf("finding %+v", fs[0])
	}
	if fs := findings(zk(kafka.ModeMigration)); len(fs) != 1 {
		t.Errorf("migration mode: %v", codesOf(fs))
	}
	if fs := findings(zk(kafka.ModeKRaft)); len(fs) != 0 {
		t.Errorf("KRaft mode: %v", codesOf(fs))
	}
}

func TestListenerRules(t *testing.T) {
	t.Parallel()
	plaintext := []kafka.ConfigEntry{static("listeners", "INTERNAL://0.0.0.0:9092,EXTERNAL://0.0.0.0:19101"),
		static("listener.security.protocol.map", "INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT"),
		static("controller.listener.names", "CONTROLLER")}
	with := func(base []kafka.ConfigEntry, more ...kafka.ConfigEntry) []kafka.ConfigEntry {
		return append(append([]kafka.ConfigEntry{}, base...), more...)
	}
	acl := []kafka.ConfigEntry{static("authorizer.class.name", "org.apache.kafka.metadata.authorizer.StandardAuthorizer"),
		static("allow.everyone.if.no.acl.found", "false")}
	open := []kafka.ConfigEntry{static("authorizer.class.name", "kafka.security.authorizer.AclAuthorizer"),
		static("allow.everyone.if.no.acl.found", "true")}
	sasl := []kafka.ConfigEntry{static("listeners", "SASL://0.0.0.0:9094,REPLICATION://0.0.0.0:9095"),
		static("listener.security.protocol.map", "SASL:SASL_PLAINTEXT,REPLICATION:SSL,SECURED:SASL_SSL")}
	tests := []struct {
		name    string
		mode    string
		configs []kafka.ConfigEntry
		codes   []string
		text    string
	}{
		{"PLAINTEXT without an authorizer", kafka.ModeKRaft, plaintext, []string{"listener-plaintext-open"}, "no authorizer"},
		{"PLAINTEXT with everything allowed without ACLs", kafka.ModeZooKeeper, with(plaintext, open...),
			[]string{"listener-plaintext-open"}, "allow.everyone.if.no.acl.found=true"},
		{"PLAINTEXT behind ACLs", kafka.ModeKRaft, with(plaintext, acl...), []string{}, ""},
		{"a listener named after its protocol", kafka.ModeZooKeeper, []kafka.ConfigEntry{static("listeners", "PLAINTEXT://:9092")},
			[]string{"listener-plaintext-open"}, "PLAINTEXT"},
		{"only the controller listener is PLAINTEXT", kafka.ModeKRaft, []kafka.ConfigEntry{
			static("listeners", "CONTROLLER://:9093,SECURE://:9094"), static("controller.listener.names", "CONTROLLER"),
			static("listener.security.protocol.map", "CONTROLLER:PLAINTEXT,SECURE:SSL")}, []string{}, ""},
		{"SASL PLAIN without TLS", kafka.ModeKRaft, with(sasl, with(acl, static("sasl.enabled.mechanisms", "SCRAM-SHA-512,PLAIN"))...),
			[]string{"listener-sasl-plain-cleartext"}, "SASL"},
		{"SCRAM without TLS", kafka.ModeKRaft, with(sasl, with(acl, static("sasl.enabled.mechanisms", "SCRAM-SHA-512"))...),
			[]string{}, ""},
		{"PLAIN on the listener only", kafka.ModeZooKeeper, with(sasl, with(acl, static("sasl.enabled.mechanisms", "SCRAM-SHA-512"),
			static("listener.name.sasl.sasl.enabled.mechanisms", "plain"))...), []string{"listener-sasl-plain-cleartext"}, "SASL"},
		{"PLAIN with TLS", kafka.ModeKRaft, []kafka.ConfigEntry{static("listeners", "SECURED://:9096"),
			static("listener.security.protocol.map", "SECURED:SASL_SSL"), static("sasl.enabled.mechanisms", "PLAIN"),
			acl[0], acl[1]}, []string{}, ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			v := view(brokers(3))
			v.Snapshot.Mode = tc.mode
			fs := findingsWith(v, configsOf(threeBrokers, tc.configs, nil))
			if got := codesOf(fs); !reflect.DeepEqual(got, tc.codes) {
				t.Fatalf("findings %v, want %v", got, tc.codes)
			}
			if len(fs) == 1 && (!strings.Contains(fs[0].Explanation+fs[0].Evidence[0].Value, tc.text) ||
				fs[0].Severity != SeverityWarning || len(fs[0].Evidence) != 3) {
				t.Errorf("finding %+v", fs[0])
			}
		})
	}
}

func TestInternalTopicSettings(t *testing.T) {
	t.Parallel()
	good := []kafka.ConfigEntry{static("offsets.topic.replication.factor", "3"),
		static("transaction.state.log.replication.factor", "3"), static("transaction.state.log.min.isr", "2")}
	low := map[int32][]kafka.ConfigEntry{
		101: {static("offsets.topic.replication.factor", "1"), static("transaction.state.log.min.isr", "1")},
		102: {static("offsets.topic.replication.factor", "1"), static("transaction.state.log.min.isr", "1")},
		103: {static("offsets.topic.replication.factor", "2")},
	}
	fs := findingsWith(view(brokers(3)), configsOf(threeBrokers, good, low))
	var found *Finding
	for i := range fs {
		if fs[i].Code == "internal-topic-settings" {
			found = &fs[i]
		}
	}
	if found == nil || found.Severity != SeverityWarning || len(found.Fixes) != 0 {
		t.Fatalf("findings %v", codesOf(fs))
	}
	want := []Evidence{{"offsets.topic.replication.factor", "1 on 101 and 102; 2 on 103"},
		{"transaction.state.log.min.isr", "1 on 101 and 102"}}
	if !reflect.DeepEqual(found.Evidence, want) {
		t.Errorf("evidence %+v, want %+v", found.Evidence, want)
	}
	if fs := findingsWith(view(brokers(3)), configsOf(threeBrokers, good, nil)); len(fs) != 0 {
		t.Errorf("settings of 3 replicas: %v", codesOf(fs))
	}
	two := []int32{101, 102}
	if fs := findingsWith(view(brokers(2)), configsOf(two, good, map[int32][]kafka.ConfigEntry{
		101: {static("offsets.topic.replication.factor", "1")}, 102: {static("offsets.topic.replication.factor", "1")}})); len(fs) != 0 {
		t.Errorf("two brokers: %v", codesOf(fs))
	}
}

func TestBrokerRulesOnZooKeeperClusters(t *testing.T) {
	t.Parallel()
	v := view(brokers(3))
	v.Cluster.Provider = store.ProviderExternal
	v.Snapshot.Mode = kafka.ModeZooKeeper
	for i := range v.Snapshot.Brokers {
		v.Snapshot.Brokers[i].Version, v.Snapshot.Brokers[i].InterBrokerProtocolVersion = "3.5", "3.5-IV2"
	}
	configs := configsOf(threeBrokers, []kafka.ConfigEntry{static("listeners", "INTERNAL://:9092"),
		static("listener.security.protocol.map", "INTERNAL:PLAINTEXT"), static("zookeeper.connect", "zk:2181"),
		static("authorizer.class.name", "kafka.security.authorizer.AclAuthorizer"), static("allow.everyone.if.no.acl.found", "true"),
		static("offsets.topic.replication.factor", "3"), static("transaction.state.log.replication.factor", "3"),
		static("transaction.state.log.min.isr", "2")}, nil)
	if got := codesOf(findingsWith(v, configs)); !reflect.DeepEqual(got, []string{"listener-plaintext-open"}) {
		t.Errorf("findings %v", got)
	}
}
