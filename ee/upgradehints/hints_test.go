// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package upgradehints

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/kafkacompat"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/store"
)

func target(version string, latest, allowed bool, problems ...string) nodes.UpgradeTarget {
	java := []int{17, 21, 25}
	minJava := 17
	if strings.HasPrefix(version, "3.") {
		java, minJava = []int{11, 17, 21}, 11
	}
	if problems == nil {
		problems = []string{}
	}
	return nodes.UpgradeTarget{Version: version, Latest: latest, Allowed: allowed, Problems: problems, Warnings: []string{},
		Defects: []nodes.DefectInfo{}, MinJava: minJava, Java: java}
}

func agents(java string, versions ...string) []nodes.NodeRelease {
	out := make([]nodes.NodeRelease, 0, len(versions))
	for i, v := range versions {
		out = append(out, nodes.NodeRelease{Name: fmt.Sprintf("kafka-%d", i+1), Role: "broker", NodeID: int32(101 + i), Version: v,
			Exact: true, Managed: true, JavaVersion: java})
	}
	return out
}

var timeIndex = nodes.DefectInfo{ID: "KAFKA-20979", Summary: "the truncation of time indexes is not flushed on clean shutdown",
	Versions: []string{"4.3.1"}, FixedIn: []string{"4.3.2", "4.4.0"}}

func report(mode string, running []nodes.NodeRelease, targets ...nodes.UpgradeTarget) *nodes.UpgradeReport {
	r := &nodes.UpgradeReport{Mode: mode, Targets: targets}
	r.Current.Nodes = running
	for _, n := range running {
		if !slices.Contains(r.Current.Versions, n.Version) {
			r.Current.Versions = append(r.Current.Versions, n.Version)
		}
	}
	return r
}

// kinds renders the hints as kind and version, with a ! for blocked ones.
func kinds(r Report) []string {
	out := make([]string, 0, len(r.Hints))
	for _, h := range r.Hints {
		s := h.Kind + " " + h.Version
		if h.Blocked {
			s += "!"
		}
		out = append(out, s)
	}
	return out
}

func TestHints(t *testing.T) {
	t.Parallel()
	on431 := report(kafkacompat.KRaft, agents("21.0.8", "4.3.1", "4.3.1"),
		target("4.3.2", true, true), target("4.4.0", true, true))
	on431.Current.Defects = []nodes.DefectInfo{timeIndex}
	java11 := report(kafkacompat.KRaft, agents("11.0.24", "3.8.0", "3.8.0"),
		target("3.8.1", true, true), target("3.9.2", true, true), target("4.0.2", true, false, "kafka-1 and kafka-2 run Java 11"),
		target("4.4.0", true, false, "kafka-1 and kafka-2 run Java 11"))
	interrupted := report(kafkacompat.KRaft, append(agents("21.0.8", "4.3.1"), agents("21.0.8", "4.4.0")...), target("4.4.0", true, true))
	tests := []struct {
		name   string
		report *nodes.UpgradeReport
		hints  []string
		note   string
	}{
		{"the latest patch, then the latest 4.x", on431, []string{"patch 4.3.2", "line 4.4.0"}, ""},
		{"no patch on the latest patch", report(kafkacompat.KRaft, agents("21.0.8", "4.3.2"), target("4.4.0", true, true)),
			[]string{"line 4.4.0"}, ""},
		{"Java 11: the newest release the hosts run before 4.x", java11, []string{"patch 3.8.1", "line 3.9.2", "line 4.4.0!"}, ""},
		{"from 3.5 to the latest 4.x at once", report(kafkacompat.KRaft, agents("17.0.12", "3.5.1"), target("3.5.2", true, true),
			target("3.9.2", true, true), target("4.3.1", false, true), target("4.4.0", true, true)), []string{"patch 3.5.2", "line 4.4.0"}, ""},
		{"an interrupted upgrade", interrupted, []string{"patch 4.4.0"}, ""},
		{"the latest release", report(kafkacompat.KRaft, agents("21.0.8", "4.4.0")), []string{},
			"The cluster runs 4.4.0, and the release list has no newer release."},
		{"no release known", report(kafkacompat.KRaft, nil), []string{}, "The Kafka release of the cluster is not known."},
		{"ZooKeeper", report(kafkacompat.ZooKeeper, agents("17.0.12", "3.5.2"), target("3.9.2", true, true)), []string{},
			"Hints for ZooKeeper-based clusters, the latest 3.9 release and then the migration to KRaft, come with the Enterprise feature zookeeper."},
		{"migration", report(kafkacompat.Migration, agents("17.0.12", "3.9.2")), []string{},
			"The cluster is migrating from ZooKeeper to KRaft: hints follow once the migration is finished."},
		{"unknown mode", report("", nil), []string{}, "The mode of the cluster is not known yet: hints follow once a broker answers."},
	}
	for _, tt := range tests {
		got := Hints(tt.report)
		if !slices.Equal(kinds(got), tt.hints) || got.Note != tt.note {
			t.Errorf("%s: hints %v with note %q, want %v with %q", tt.name, kinds(got), got.Note, tt.hints, tt.note)
		}
	}
}

func TestHintReasons(t *testing.T) {
	t.Parallel()
	r := report(kafkacompat.KRaft, append(agents("21.0.8", "4.3.1", "4.3.1"), nodes.NodeRelease{Name: "ctl-1", Role: "controller",
		NodeID: 1, Version: "4.3.1", Exact: true, Managed: true, JavaVersion: "17.0.12"}),
		target("4.3.2", true, true), target("4.4.0", true, true))
	r.Current.Defects = []nodes.DefectInfo{timeIndex}
	r.Targets[1].Warnings = []string{"broker 104 runs Java 26, which the documentation of Kafka 4.4 does not support"}
	r.Targets[1].Defects = []nodes.DefectInfo{{ID: "KAFKA-99999", Summary: "something breaks", FixedIn: []string{"4.4.1"},
		Setting: "x.enable=true"}}
	hints := Hints(r).Hints
	patch, line := hints[0], hints[1]
	wantPatch := []string{"the latest release of 4.3, the line that the cluster runs",
		"fixes KAFKA-20979 of 4.3.1: the truncation of time indexes is not flushed on clean shutdown",
		"the agents report Java 17 on ctl-1 and Java 21 on kafka-1 and kafka-2; Kafka 4.3 needs Java 17 or later and supports 17, 21 and 25"}
	if !slices.Equal(patch.Why, wantPatch) || patch.Blocked || len(patch.Todo) != 0 || len(patch.Warnings) != 0 {
		t.Errorf("patch hint %+v, want why %q", patch, wantPatch)
	}
	if line.Why[0] != "the latest release of Kafka 4.x" ||
		line.Why[1] != "one rolling upgrade from 4.3.1: KRaft clusters from 3.3 on skip the releases between" {
		t.Errorf("line hint why %q", line.Why)
	}
	wantWarnings := []string{r.Targets[1].Warnings[0], "4.4.0 has KAFKA-99999: something breaks (brokers with x.enable=true); fixed in 4.4.1"}
	if !slices.Equal(line.Warnings, wantWarnings) {
		t.Errorf("line hint warnings %q, want %q", line.Warnings, wantWarnings)
	}

	blocked := Hints(report(kafkacompat.KRaft, agents("11.0.24", "3.9.2"), target("4.4.0", true, false, "install Java 17"))).Hints
	if len(blocked) != 1 || !blocked[0].Blocked || !slices.Equal(blocked[0].Todo, []string{"install Java 17"}) {
		t.Errorf("blocked hints %+v", blocked)
	}
	mixed := Hints(report(kafkacompat.KRaft, append(agents("21.0.8", "4.3.1"), agents("21.0.8", "4.4.0")...), target("4.4.0", true, true)))
	if why := mixed.Hints[0].Why; len(why) < 2 || why[1] != "brings every node to one release: the nodes run 4.3.1 and 4.4.0" {
		t.Errorf("hint of an interrupted upgrade: %q", why)
	}

	external := report(kafkacompat.KRaft, []nodes.NodeRelease{{Name: "broker 1", Role: "broker", NodeID: 1, Version: "4.3"}},
		target("4.3.1", false, true), target("4.3.2", true, true), target("4.4.0", true, true))
	got := Hints(external)
	if !slices.Equal(kinds(got), []string{"patch 4.3.2", "line 4.4.0"}) || !slices.Contains(got.Hints[0].Why,
		"the brokers tell only 4.3 through their protocol versions, so they may run it already; brokerium-agent on the nodes "+
			"reports the exact release") || len(got.Hints[0].Why) != 2 {
		t.Errorf("hints of a cluster without agents: %+v", got)
	}
}

type fakeAdvisor struct{}

func (fakeAdvisor) UpgradeTargets(_ context.Context, clusterID, version string) (*nodes.UpgradeReport, error) {
	if clusterID == "gone" || version != "" {
		return nil, store.ErrNotFound
	}
	return report(kafkacompat.KRaft, agents("21.0.8", "4.3.2"), target("4.4.0", true, true)), nil
}

func TestRoutes(t *testing.T) {
	t.Parallel()
	routes := New(fakeAdvisor{}).Routes(nil)
	if len(routes) != 1 || routes[0].Pattern != "GET /api/v1/clusters/{id}/upgrade-hints" || routes[0].Role != store.RoleViewer {
		t.Fatalf("routes %+v", routes)
	}
	for id, want := range map[string]int{"c1": http.StatusOK, "gone": http.StatusNotFound} {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/clusters/"+id+"/upgrade-hints", nil)
		req.SetPathValue("id", id)
		rec := httptest.NewRecorder()
		routes[0].Handler(rec, req)
		if rec.Code != want {
			t.Errorf("%s: status %d %s, want %d", id, rec.Code, rec.Body, want)
			continue
		}
		var got Report
		if want == http.StatusOK && (json.Unmarshal(rec.Body.Bytes(), &got) != nil || !slices.Equal(kinds(got), []string{"line 4.4.0"})) {
			t.Errorf("%s: body %s", id, rec.Body)
		}
	}
}
