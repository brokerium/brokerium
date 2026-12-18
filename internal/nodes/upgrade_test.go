// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/kafkacompat"
	"github.com/brokerium/brokerium/internal/store"
)

// onRelease is the status of an agent whose Kafka process runs release on the Java runtime java.
func onRelease(release, java string) string {
	return fmt.Sprintf(`{"activeVersion":%q,"javaVersion":%q,"kafkaProcess":{"pid":4711,"version":%q}}`, release, java, release)
}

// everyNode gives the managed nodes of runningFleet the status st.
func everyNode(f *fleet, st string) {
	for _, n := range f.nodes {
		if n.Role != "" {
			n.Status = []byte(st)
		}
	}
}

func TestUpgradeChecks(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		change   func(c *store.Cluster, s *kafka.Snapshot, f *fleet)
		target   string
		problem  string
		warnings []string
	}{
		{"a patch of the line", func(*store.Cluster, *kafka.Snapshot, *fleet) {}, "4.3.2", "",
			[]string{"the current release 4.3.1 has KAFKA-20979: the truncation of time indexes is not flushed",
				"the current release 4.3.1 has KAFKA-20732: size-based retention of tiered storage deletes data within retention " +
					"from both tiers after a leader election (brokers with remote.log.storage.system.enable=true)"}},
		{"the next line", func(*store.Cluster, *kafka.Snapshot, *fleet) {}, "4.4.0", "", nil},
		{"the release of the agents, not of the settings", func(c *store.Cluster, _ *kafka.Snapshot, _ *fleet) {
			c.Settings["kafkaVersion"] = "4.4.0"
		}, "4.4.0", "", nil},
		{"adopted nodes without a recorded release", func(c *store.Cluster, _ *kafka.Snapshot, f *fleet) {
			delete(c.Settings, "kafkaVersion")
			everyNode(f, onRelease("3.9.2", "17.0.12"))
		}, "4.0.2", "", nil},
		{"Java 11 runs 3.x", func(_ *store.Cluster, _ *kafka.Snapshot, f *fleet) { everyNode(f, onRelease("3.9.1", "11.0.24")) },
			"3.9.2", "", nil},
		{"Java 11 on every host for 4.x", func(_ *store.Cluster, _ *kafka.Snapshot, f *fleet) { everyNode(f, onRelease("3.9.2", "11.0.24")) },
			"4.0.2", "ctl-1, ctl-2, ctl-3, kafka-1, kafka-2 and kafka-3 run Java 11, and Kafka 4.0 needs Java 17 or later on brokers and " +
				"controllers: install Java 17 or later (Kafka 4.0 supports 17 and 21) on these hosts and restart brokerium-agent there", nil},
		{"Java 11 on one host", func(_ *store.Cluster, _ *kafka.Snapshot, f *fleet) {
			f.nodes[4].Status = []byte(onRelease("4.3.1", "11.0.24"))
		},
			"4.4.0", "kafka-2 runs Java 11, and Kafka 4.4 needs Java 17 or later on brokers and controllers: install Java 17 or later " +
				"(Kafka 4.4 supports 17, 21 and 25) on the host", nil},
		{"Java 8 for 3.x", func(_ *store.Cluster, _ *kafka.Snapshot, f *fleet) { everyNode(f, onRelease("3.8.1", "1.8.0_402")) },
			"3.9.2", "run Java 8, and Kafka 3.9 needs Java 11 or later", nil},
		{"a Java release that the line does not support", func(_ *store.Cluster, _ *kafka.Snapshot, f *fleet) {
			everyNode(f, onRelease("4.0.2", "25.0.1"))
		}, "4.1.2", "", []string{"run Java 25, which the documentation of Kafka 4.1 does not support: it supports Java 17 and 21"}},
		{"no Java runtime", func(_ *store.Cluster, _ *kafka.Snapshot, f *fleet) {
			f.nodes[0].Status = []byte(`{"activeVersion":"4.3.1"}`)
		},
			"4.4.0", "", []string{"ctl-1 reports no Java runtime: Kafka 4.4 needs Java 17 or later"}},
		{"ZooKeeper to 4.x", func(_ *store.Cluster, s *kafka.Snapshot, f *fleet) {
			s.Mode = kafka.ModeZooKeeper
			everyNode(f, onRelease("3.9.2", "17.0.12"))
		}, "4.0.0", "a ZooKeeper-based cluster upgrades to 3.9.1 or later, migrates to KRaft (KIP-866) and then upgrades to 4.x", nil},
		{"a downgrade", func(*store.Cluster, *kafka.Snapshot, *fleet) {}, "4.3.0",
			"ctl-1, ctl-2, ctl-3, kafka-1, kafka-2 and kafka-3 run 4.3.1, newer than 4.3.0: Brokerium does not downgrade Kafka, choose 4.3.1 or later", nil},
		{"an interrupted upgrade finishes", func(_ *store.Cluster, _ *kafka.Snapshot, f *fleet) {
			for _, n := range f.nodes[:3] {
				n.Status = []byte(onRelease("4.4.0", "21.0.8"))
			}
		}, "4.4.0", "", []string{"ctl-1, ctl-2 and ctl-3 run 4.4.0 already and are restarted again"}},
		{"an interrupted upgrade does not go back", func(_ *store.Cluster, _ *kafka.Snapshot, f *fleet) {
			f.nodes[0].Status = []byte(onRelease("4.4.0", "21.0.8"))
		}, "4.3.2", "ctl-1 runs 4.4.0, newer than 4.3.2: Brokerium does not downgrade Kafka, choose 4.4.0 or later", nil},
		{"metadata.version before 3.3-IV3", func(_ *store.Cluster, s *kafka.Snapshot, f *fleet) {
			s.Features = []kafka.Feature{{Name: "metadata.version", Finalized: 3, SupportedMax: 21}}
			everyNode(f, onRelease("3.9.2", "17.0.12"))
		}, "4.0.2", "Kafka 4.0 needs metadata.version 3.3-IV3 or later, and the cluster is on 3.2-IV0: finalize the upgrade", nil},
		{"defects of the target", func(_ *store.Cluster, _ *kafka.Snapshot, f *fleet) { everyNode(f, onRelease("4.1.2", "21.0.8")) },
			"4.2.0", "", []string{"target 4.2.0 has KAFKA-20322: while brokers of older releases still run, transaction markers fail",
				"; prefer 4.2.1 or 4.3.0", "the current release 4.1.2 has KAFKA-20979"}},
		{"a broker without an agent", func(_ *store.Cluster, s *kafka.Snapshot, _ *fleet) {
			s.Brokers = append(s.Brokers, kafka.Broker{ID: 104, Alive: true, Version: "4.3"})
		}, "4.4.0", "", []string{"broker 104 has no brokerium-agent of this cluster: upgrades do not reach it"}},
		{"no release known", func(_ *store.Cluster, _ *kafka.Snapshot, f *fleet) { everyNode(f, `{}`) }, "4.4.0",
			"no node of the cluster reports its Kafka release", nil},
		{"a line that Brokerium does not know yet", func(*store.Cluster, *kafka.Snapshot, *fleet) {}, "4.5.0", "",
			[]string{"Brokerium does not know Kafka 4.5 yet and applies the requirements of 4.4",
				"4.5.0 is not among the releases that this version of Brokerium knows"}},
		{"a major that Brokerium does not know", func(*store.Cluster, *kafka.Snapshot, *fleet) {}, "5.0.0",
			"5.0.0 is a release of Kafka 5, which this version of Brokerium does not know", nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			c, s, f := agentCluster(), runningSnapshot(), runningFleet()
			tt.change(c, s, &f)
			planned, err := upgradePlan(plannerFor(c, s), f.managed("c1"), upgradeParams{Version: tt.target}, kafkacompat.Builtin())
			if tt.problem != "" {
				if err == nil || !strings.Contains(err.Error(), tt.problem) || !strings.HasPrefix(err.Error(), "cannot upgrade to "+tt.target+": ") {
					t.Fatalf("error %v, want %q", err, tt.problem)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, w := range tt.warnings {
				if !hasWarning(planned.Doc, w) {
					t.Errorf("no warning %q in %q", w, planned.Doc.Warnings)
				}
			}
			if got := stepsOf(KindUpgrade, planned.Steps); len(got) != 6 || got[0].Args.(NodeArgs).Version != tt.target {
				t.Errorf("upgrade steps %+v", got)
			}
		})
	}
}

func TestUpgradeSummary(t *testing.T) {
	t.Parallel()
	f := runningFleet()
	f.nodes[5].Status = []byte(onRelease("4.4.0", "21.0.8"))
	planned, err := upgradePlan(plannerFor(agentCluster(), runningSnapshot()), f.managed("c1"), upgradeParams{Version: "4.4.0"}, kafkacompat.Builtin())
	if err != nil {
		t.Fatal(err)
	}
	if want := "Upgrade 6 node(s) from Kafka 4.3.1 and 4.4.0 to 4.4.0 one at a time"; !strings.HasPrefix(planned.Doc.Summary, want) {
		t.Errorf("summary %q, want %q", planned.Doc.Summary, want)
	}
	if versions := planned.Doc.Details["versions"].(map[string]string); versions["kafka-3"] != "4.4.0" || versions["ctl-1"] != "4.3.1" {
		t.Errorf("versions %v", versions)
	}
	saved := stepsOf(KindSetSettings, planned.Steps)
	if len(saved) != 1 || saved[0].Args.(NodeArgs).Settings.KafkaVersion != "4.4.0" {
		t.Errorf("settings steps %+v", saved)
	}
}

func TestUpgradeRecordsTheReleaseOfTheNodes(t *testing.T) {
	t.Parallel()
	f := runningFleet()
	everyNode(&f, onRelease("4.4.0", "21.0.8"))
	planned, err := upgradePlan(plannerFor(agentCluster(), runningSnapshot()), f.managed("c1"), upgradeParams{Version: "4.4.0"}, kafkacompat.Builtin())
	if err != nil {
		t.Fatal(err)
	}
	if len(planned.Steps) != 1 || planned.Steps[0].Kind != KindSetSettings || planned.Steps[0].Args.(NodeArgs).Settings.KafkaVersion != "4.4.0" {
		t.Errorf("steps %+v, want the version saved only", planned.Steps)
	}
	recorded := agentCluster()
	recorded.Settings["kafkaVersion"] = "4.4.0"
	_, err = upgradePlan(plannerFor(recorded, runningSnapshot()), f.managed("c1"), upgradeParams{Version: "4.4.0"}, kafkacompat.Builtin())
	if err == nil || err.Error() != "cannot upgrade to 4.4.0: every node runs 4.4.0 already" {
		t.Errorf("error %v", err)
	}
}

func TestUpgradeReport(t *testing.T) {
	t.Parallel()
	p := plannerFor(agentCluster(), runningSnapshot())
	p.View.Snapshot.Brokers = append(p.View.Snapshot.Brokers, kafka.Broker{ID: 104, Alive: true, Version: "3.9"})
	f := runningFleet()
	everyNode(&f, onRelease("3.9.1", "11.0.24"))
	r := newUpgradeCluster(p.View, f.managed("c1"), kafkacompat.Builtin()).report(kafkacompat.Version{})

	if r.Mode != kafka.ModeKRaft || r.Current.Version != "" || !slices.Equal(r.Current.Versions, []string{"3.9", "3.9.1"}) {
		t.Errorf("mode %s, current %+v", r.Mode, r.Current)
	}
	if len(r.Current.Nodes) != 7 || r.Current.Nodes[6].Name != "broker 104" || r.Current.Nodes[6].Managed || !r.Current.Nodes[0].Managed ||
		r.Current.Nodes[0].JavaVersion != "11.0.24" {
		t.Errorf("nodes %+v", r.Current.Nodes)
	}
	if want := []string{"broker 104 has no brokerium-agent of this cluster: upgrades do not reach it"}; !slices.Equal(r.Current.Notes, want) {
		t.Errorf("notes %q, want %q", r.Current.Notes, want)
	}
	if d := r.Current.Defects; len(d) != 1 || d[0].ID != "KAFKA-20732" || !slices.Equal(d[0].Versions, []string{"3.9.1"}) ||
		!slices.Equal(d[0].FixedIn, []string{"4.3.2", "4.4.0"}) || d[0].Setting == "" || d[0].URL != "https://issues.apache.org/jira/browse/KAFKA-20732" {
		t.Errorf("defects of the current release %+v", d)
	}
	var targets []string
	for _, tg := range r.Targets {
		if tg.Allowed || tg.Latest {
			targets = append(targets, fmt.Sprintf("%s latest=%v allowed=%v", tg.Version, tg.Latest, tg.Allowed))
		}
	}
	want := []string{"3.9.2 latest=true allowed=true", "4.0.2 latest=true allowed=false", "4.1.2 latest=true allowed=false",
		"4.2.2 latest=true allowed=false", "4.3.2 latest=true allowed=false", "4.4.0 latest=true allowed=false"}
	if len(r.Targets) != 14 || !slices.Equal(targets, want) {
		t.Errorf("%d targets, the latest or allowed ones %v; want 14 with %v", len(r.Targets), targets, want)
	}
	last := r.Targets[len(r.Targets)-1]
	if len(last.Problems) != 1 || !strings.HasPrefix(last.Problems[0], "ctl-1, ctl-2, ctl-3, kafka-1, kafka-2 and kafka-3 run Java 11") {
		t.Errorf("problems of 4.4.0: %q", last.Problems)
	}
	if last.MinJava != 17 || !slices.Equal(last.Java, []int{17, 21, 25}) || len(last.Defects) != 0 {
		t.Errorf("4.4.0: Java %d %v, defects %+v", last.MinJava, last.Java, last.Defects)
	}
	if r.Releases.Source != kafkacompat.SourceBuiltin {
		t.Errorf("releases %+v", r.Releases)
	}

	one := newUpgradeCluster(p.View, f.managed("c1"), kafkacompat.Builtin()).report(kafkacompat.Version{Major: 3, Minor: 9, Patch: 0})
	if len(one.Targets) != 1 || one.Targets[0].Allowed || !strings.Contains(one.Targets[0].Problems[0], "newer than 3.9.0") {
		t.Errorf("a single older target: %+v", one.Targets)
	}
	everyNode(&f, `{}`)
	p.View.Snapshot.Brokers = p.View.Snapshot.Brokers[:3]
	unknown := newUpgradeCluster(p.View, f.managed("c1"), kafkacompat.Builtin()).report(kafkacompat.Version{})
	if len(unknown.Targets) != 0 || !slices.ContainsFunc(unknown.Current.Notes, func(n string) bool {
		return strings.HasPrefix(n, "no node of the cluster reports its Kafka release")
	}) {
		t.Errorf("a cluster of unknown release: %+v", unknown)
	}
}

func TestDefectSettings(t *testing.T) {
	t.Parallel()
	tiered := kafkacompat.Defects(kafkacompat.Version{Major: 4, Minor: 3, Patch: 1})[0]
	if tiered.ID != "KAFKA-20732" {
		t.Fatalf("defect %s", tiered.ID)
	}
	tests := []struct {
		name    string
		configs map[int32][]kafka.ConfigEntry
		exposed bool
		setting string
	}{
		{"configurations not read", nil, true, "remote.log.storage.system.enable=true"},
		{"no broker with tiered storage", map[int32][]kafka.ConfigEntry{101: {{Name: "remote.log.storage.system.enable", Value: "false"}}},
			false, ""},
		{"a broker with tiered storage", map[int32][]kafka.ConfigEntry{
			101: {{Name: "remote.log.storage.system.enable", Value: "false"}}, 102: {{Name: "remote.log.storage.system.enable", Value: "true"}}},
			true, ""},
	}
	for _, tt := range tests {
		u := &upgradeCluster{releases: kafkacompat.Builtin(), configs: tt.configs}
		info, exposed := u.defect(tiered, []string{"4.3.1"})
		if exposed != tt.exposed || (exposed && info.Setting != tt.setting) {
			t.Errorf("%s: exposed %v with setting %q, want %v with %q", tt.name, exposed, info.Setting, tt.exposed, tt.setting)
		}
	}
}

func TestStrimziRelease(t *testing.T) {
	t.Parallel()
	u := &upgradeCluster{nodes: []NodeRelease{{Name: "broker 0", Version: "4.3"}, {Name: "broker 1", Version: "4.2"}, {Name: "broker 2"}}}
	u.strimziRelease("4.3.1")
	got := fmt.Sprint(u.nodes)
	if want := "[{broker 0  0 4.3.1 true false } {broker 1  0 4.2 false false } {broker 2  0  false false }]"; got != want {
		t.Errorf("nodes %s, want %s", got, want)
	}
}
