// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

// Package upgradehints proposes the next Kafka releases of a cluster in order, each with its
// reasons (ADR 0029). It belongs to the Enterprise feature node-takeover.
package upgradehints

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/brokerium/brokerium/internal/api"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/kafkacompat"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/store"
)

// Kinds of hints.
const (
	// KindPatch is the latest release of the line that the cluster runs.
	KindPatch = "patch"
	// KindLine is a release of a later line.
	KindLine = "line"
)

// lastMajor is the newest major that hints lead KRaft clusters to.
const lastMajor = 4

// Hint proposes a release to upgrade a cluster to.
type Hint struct {
	Kind    string `json:"kind"`
	Version string `json:"version"`
	// Why are the reasons for the release, the main one first.
	Why []string `json:"why"`
	// Blocked is set while the cluster cannot be upgraded to the release; Todo says what to do
	// first.
	Blocked bool     `json:"blocked"`
	Todo    []string `json:"todo"`
	// Warnings are what to know before: the known defects of the release and Java runtimes that
	// its line does not support.
	Warnings []string `json:"warnings"`
}

// Report lists the hints of a cluster in the order to follow them.
type Report struct {
	Hints []Hint `json:"hints"`
	// Note says why there are no hints.
	Note string `json:"note,omitempty"`
}

// Advisor tells which releases a cluster can be upgraded to.
type Advisor interface {
	UpgradeTargets(ctx context.Context, clusterID, version string) (*nodes.UpgradeReport, error)
}

// Service serves the upgrade hints of clusters.
type Service struct {
	advisor Advisor
}

// New returns the service of the hints.
func New(advisor Advisor) *Service {
	return &Service{advisor: advisor}
}

// Routes returns the HTTP route of the hints; the caller adds the license check.
func (s *Service) Routes(*api.Server) []api.Route {
	return []api.Route{{Pattern: "GET /api/v1/clusters/{id}/upgrade-hints", Role: store.RoleViewer, Handler: s.handle}}
}

func (s *Service) handle(w http.ResponseWriter, r *http.Request) {
	report, err := s.advisor.UpgradeTargets(r.Context(), r.PathValue("id"), "")
	if err != nil {
		api.WriteStoreError(w, err)
		return
	}
	api.WriteJSON(w, http.StatusOK, Hints(report))
}

// Hints proposes the next releases of a cluster in order.
func Hints(r *nodes.UpgradeReport) Report {
	switch r.Mode {
	case kafkacompat.KRaft:
		return kraftHints(r)
	case kafkacompat.ZooKeeper:
		return zooKeeperHints(r)
	case kafkacompat.Migration:
		return Report{Hints: []Hint{}, Note: "The cluster is migrating from ZooKeeper to KRaft: hints follow once the migration is finished."}
	}
	return Report{Hints: []Hint{}, Note: "The mode of the cluster is not known yet: hints follow once a broker answers."}
}

// zooKeeperHints are the hints of ZooKeeper-based clusters: the latest 3.9 release, at least
// kafkacompat.ZooKeeperBridge, then the migration to KRaft. They come with the Enterprise feature
// zookeeper and the adoption of the brokers of such clusters.
func zooKeeperHints(*nodes.UpgradeReport) Report {
	return Report{Hints: []Hint{}, Note: "Hints for ZooKeeper-based clusters, the latest 3.9 release and then the migration to " +
		"KRaft, come with the Enterprise feature zookeeper."}
}

// kraftHints propose the latest release of the line that the cluster runs, then the latest
// release of Kafka 4.x. When the cluster cannot be upgraded to that one yet, the newest release
// of a later line that it can be upgraded to comes before it.
func kraftHints(r *nodes.UpgradeReport) Report {
	out := Report{Hints: []Hint{}}
	newest, ok := newestRunning(r.Current)
	if !ok {
		out.Note = "The Kafka release of the cluster is not known."
		if len(r.Current.Notes) > 0 {
			out.Note += " " + strings.Join(r.Current.Notes, "; ") + "."
		}
		return out
	}
	if len(r.Targets) == 0 {
		out.Note = fmt.Sprintf("The cluster runs %s, and the release list has no newer release.", kafkacompat.List(r.Current.Versions))
		return out
	}
	var patch, latest, allowed *nodes.UpgradeTarget
	for i := range r.Targets {
		t := &r.Targets[i]
		v, _ := kafkacompat.ParseVersion(t.Version)
		switch {
		case v.SameLine(newest) && t.Latest:
			patch = t
		case v.Major <= lastMajor && newest.Less(kafkacompat.Version{Major: v.Major, Minor: v.Minor}):
			latest = t
			if t.Allowed {
				allowed = t
			}
		}
	}
	if patch != nil {
		h := hint(r, KindPatch, *patch, fmt.Sprintf("the latest release of %s, the line that the cluster runs", lineOf(patch.Version)))
		if estimated(r.Current) {
			h.Why = append(h.Why, fmt.Sprintf("the brokers tell only %s through their protocol versions, so they may run it already; "+
				"brokerium-agent on the nodes reports the exact release", kafkacompat.List(r.Current.Versions)))
		}
		out.Hints = append(out.Hints, h)
	}
	if latest == nil {
		return out
	}
	if !latest.Allowed && allowed != nil {
		out.Hints = append(out.Hints, hint(r, KindLine, *allowed, "the newest release that the cluster can be upgraded to now"))
	}
	out.Hints = append(out.Hints, hint(r, KindLine, *latest, fmt.Sprintf("the latest release of Kafka %d.x", lastMajor)))
	return out
}

// hint describes a target with the reasons for it.
func hint(r *nodes.UpgradeReport, kind string, t nodes.UpgradeTarget, main string) Hint {
	h := Hint{Kind: kind, Version: t.Version, Why: []string{main}, Blocked: !t.Allowed, Todo: t.Problems,
		Warnings: slices.Clone(t.Warnings)}
	if h.Todo == nil {
		h.Todo = []string{}
	}
	if len(r.Current.Versions) > 1 {
		h.Why = append(h.Why, fmt.Sprintf("brings every node to one release: the nodes run %s", kafkacompat.List(r.Current.Versions)))
	} else if kind == KindLine {
		h.Why = append(h.Why, fmt.Sprintf("one rolling upgrade from %s: KRaft clusters from %d.%d on skip the releases between",
			kafkacompat.List(r.Current.Versions), kafkacompat.KRaftUpgradeFrom.Major, kafkacompat.KRaftUpgradeFrom.Minor))
	}
	target := map[string]bool{}
	for _, d := range t.Defects {
		target[d.ID] = true
		h.Warnings = append(h.Warnings, defectWarning(t.Version, d))
	}
	for _, d := range r.Current.Defects {
		if !target[d.ID] {
			h.Why = append(h.Why, fmt.Sprintf("fixes %s of %s: %s", d.ID, kafkacompat.List(d.Versions), d.Summary))
		}
	}
	if java := javaWhy(r.Current.Nodes, t); java != "" {
		h.Why = append(h.Why, java)
	}
	return h
}

func defectWarning(version string, d nodes.DefectInfo) string {
	w := fmt.Sprintf("%s has %s: %s", version, d.ID, d.Summary)
	if d.Setting != "" {
		w += " (brokers with " + d.Setting + ")"
	}
	if len(d.FixedIn) > 0 {
		w += "; fixed in " + kafkacompat.List(d.FixedIn)
	}
	return w
}

// javaWhy names the Java runtimes that the agents report against the requirement of a target.
func javaWhy(running []nodes.NodeRelease, t nodes.UpgradeTarget) string {
	hosts := map[int][]string{}
	for _, n := range running {
		if java := kafkacompat.JavaFeature(n.JavaVersion); n.Managed && java > 0 {
			hosts[java] = append(hosts[java], n.Name)
		}
	}
	if len(hosts) == 0 || t.MinJava == 0 {
		return ""
	}
	javas := slices.Sorted(maps.Keys(hosts))
	reported := "Java " + strconv.Itoa(javas[0])
	if len(javas) > 1 {
		parts := make([]string, 0, len(javas))
		for _, java := range javas {
			parts = append(parts, fmt.Sprintf("Java %d on %s", java, kafkacompat.List(hosts[java])))
		}
		reported = kafkacompat.List(parts)
	}
	supported := make([]string, 0, len(t.Java))
	for _, java := range t.Java {
		supported = append(supported, strconv.Itoa(java))
	}
	return fmt.Sprintf("the agents report %s; Kafka %s needs Java %d or later and supports %s", reported, lineOf(t.Version),
		t.MinJava, kafkacompat.List(supported))
}

// estimated reports whether the release of a node is known only from the protocol versions of its
// broker.
func estimated(c nodes.CurrentRelease) bool {
	return slices.ContainsFunc(c.Nodes, func(n nodes.NodeRelease) bool { return n.Version != "" && !n.Exact })
}

// newestRunning is the newest release that a node runs at least.
func newestRunning(c nodes.CurrentRelease) (kafkacompat.Version, bool) {
	var newest kafkacompat.Version
	found := false
	for _, v := range c.Versions {
		if r, ok := kafka.ParseVersion(v); ok && (!found || newest.Less(kafkacompat.Version(r.Min))) {
			newest, found = kafkacompat.Version(r.Min), true
		}
	}
	return newest, found
}

func lineOf(version string) string {
	major, rest, _ := strings.Cut(version, ".")
	minor, _, _ := strings.Cut(rest, ".")
	return major + "." + minor
}
