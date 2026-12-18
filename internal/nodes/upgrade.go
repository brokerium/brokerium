// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package nodes

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/kafkacompat"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// UpgradeReport tells which Kafka releases a cluster can be upgraded to (ADR 0029).
type UpgradeReport struct {
	// Mode is the mode of the cluster: kraft, zookeeper, migration, or empty while no broker
	// tells it.
	Mode     string          `json:"mode"`
	Current  CurrentRelease  `json:"current"`
	Releases ReleaseSource   `json:"releases"`
	Targets  []UpgradeTarget `json:"targets"`
}

// ReleaseSource tells where the list of Kafka releases comes from.
type ReleaseSource struct {
	// Source is mirror, archive or builtin.
	Source    string    `json:"source"`
	URL       string    `json:"url,omitempty"`
	FetchedAt time.Time `json:"fetchedAt,omitzero"`
	Error     string    `json:"error,omitempty"`
}

// CurrentRelease is what the nodes of a cluster run.
type CurrentRelease struct {
	// Version is the release that every node runs; empty when they run different releases or
	// the release of a node is not known exactly.
	Version string `json:"version"`
	// Versions are the releases that the nodes run, as their agents report them or as the
	// protocol versions of brokers without an agent tell, oldest first.
	Versions []string      `json:"versions"`
	Nodes    []NodeRelease `json:"nodes"`
	// Defects are the known defects of these releases that the restarts of an upgrade meet.
	Defects []DefectInfo `json:"defects"`
	// Notes name nodes that upgrades do not reach or whose release is not known.
	Notes []string `json:"notes"`
}

// NodeRelease is the Kafka release that one node of a cluster runs, with the Java runtime of its
// host.
type NodeRelease struct {
	Name   string `json:"name"`
	Role   string `json:"role"`
	NodeID int32  `json:"nodeId"`
	// Version is the release that the agent reports, else the estimate from the protocol
	// versions of the broker such as "4.3"; empty when it is not known.
	Version string `json:"version"`
	Exact   bool   `json:"exact"`
	// Managed is set for nodes that an agent of the cluster runs: upgrades restart them.
	Managed     bool   `json:"managed"`
	JavaVersion string `json:"javaVersion,omitempty"`
}

// UpgradeTarget is a release that a cluster could be upgraded to.
type UpgradeTarget struct {
	Version string `json:"version"`
	// Latest is set for the latest release of its line in the release list.
	Latest  bool `json:"latest"`
	Allowed bool `json:"allowed"`
	// Problems say why the cluster cannot be upgraded to the target and what to do first.
	Problems []string `json:"problems"`
	// Warnings are what to know before the upgrade.
	Warnings []string     `json:"warnings"`
	Defects  []DefectInfo `json:"defects"`
	// MinJava is the oldest Java feature release of its brokers and controllers, Java those that
	// the documentation of its line supports.
	MinJava int   `json:"minJava"`
	Java    []int `json:"java"`
}

// DefectInfo is a known defect of Kafka releases.
type DefectInfo struct {
	ID      string `json:"id"`
	URL     string `json:"url"`
	Summary string `json:"summary"`
	// Versions are the releases of the cluster or the target that have it.
	Versions []string `json:"versions"`
	// FixedIn are the releases in the release list that fix it.
	FixedIn []string `json:"fixedIn"`
	// TargetOnly is set for defects that only starting on or upgrading to an affected release meets.
	TargetOnly bool `json:"targetOnly"`
	// Setting is the broker setting that exposes a cluster to the defect, set when Brokerium could
	// not read the configuration of the brokers.
	Setting string `json:"setting,omitempty"`
}

// upgradeCluster is what upgrade checks know about a cluster.
type upgradeCluster struct {
	mode     string
	nodes    []NodeRelease
	releases kafkacompat.ReleaseList
	// agents is set when agents run nodes of the cluster and download the releases.
	agents bool
	// metadataLevel is the finalized metadata.version, 0 when it is not known.
	metadataLevel int16
	configs       map[int32][]kafka.ConfigEntry
}

func newUpgradeCluster(v *cluster.View, mn managed, releases kafkacompat.ReleaseList) *upgradeCluster {
	u := &upgradeCluster{nodes: nodeReleases(v, mn), releases: releases, agents: len(mn.controllers)+len(mn.brokers) > 0}
	if v != nil && v.Snapshot != nil {
		u.mode, u.configs = v.Snapshot.Mode, v.BrokerConfigs()
		for _, f := range v.Snapshot.Features {
			if f.Name == "metadata.version" {
				u.metadataLevel = f.Finalized
			}
		}
	}
	return u
}

// nodeReleases lists the Kafka release of each node of a cluster by node id: of the managed nodes
// as their agents report it, else as the view estimates it for brokers, and of the brokers of the
// view that no managed node runs.
func nodeReleases(v *cluster.View, mn managed) []NodeRelease {
	brokers := map[int32]kafka.Broker{}
	if v != nil && v.Snapshot != nil {
		for _, b := range v.Snapshot.Brokers {
			brokers[b.ID] = b
		}
	}
	var out []NodeRelease
	for _, n := range mn.nodes {
		if n.KafkaNodeID == nil || n.Role == "" {
			continue
		}
		id := *n.KafkaNodeID
		nr := NodeRelease{Name: n.Name, Role: n.Role, NodeID: id, Managed: true, JavaVersion: javaVersionOf(n)}
		b, isBroker := brokers[id]
		switch version := cluster.AgentKafkaVersion(n); {
		case version != "":
			nr.Version, nr.Exact = version, true
		case isBroker && runsBroker(n.Role):
			nr.Version, nr.Exact = b.Version, b.VersionExact
		}
		if runsBroker(n.Role) {
			delete(brokers, id)
		}
		out = append(out, nr)
	}
	for _, b := range brokers {
		out = append(out, NodeRelease{Name: fmt.Sprintf("broker %d", b.ID), Role: RoleBroker, NodeID: b.ID, Version: b.Version,
			Exact: b.VersionExact})
	}
	slices.SortStableFunc(out, func(a, b NodeRelease) int { return cmp.Compare(a.NodeID, b.NodeID) })
	return out
}

// javaVersionOf is the Java runtime that the agent of a node reports.
func javaVersionOf(n *store.Node) string {
	var st struct {
		JavaVersion string `json:"javaVersion"`
	}
	if json.Unmarshal(n.Status, &st) != nil {
		return ""
	}
	return st.JavaVersion
}

// rangeOf reads the release of a node as the range of releases it may be; ok is false when it is
// not known.
func rangeOf(n NodeRelease) (lo, hi kafkacompat.Version, ok bool) {
	r, ok := kafka.ParseVersion(n.Version)
	return kafkacompat.Version(r.Min), kafkacompat.Version(r.Max), ok
}

// upgraded are the nodes whose releases decide upgrades: the managed nodes, which upgrades
// restart, once an agent reports a release, else every node.
func (u *upgradeCluster) upgraded() []NodeRelease {
	var managed []NodeRelease
	reported := false
	for _, n := range u.nodes {
		if n.Managed {
			managed = append(managed, n)
			_, _, known := rangeOf(n)
			reported = reported || known
		}
	}
	if reported {
		return managed
	}
	return u.nodes
}

// from is the oldest release that a node of upgraded may run; ok is false when no node tells.
func (u *upgradeCluster) from() (oldest kafkacompat.Version, ok bool) {
	for _, n := range u.upgraded() {
		if lo, _, known := rangeOf(n); known && (!ok || lo.Less(oldest)) {
			oldest, ok = lo, true
		}
	}
	return oldest, ok
}

// runs reports whether every node of upgraded runs release v.
func (u *upgradeCluster) runs(v kafkacompat.Version) bool {
	nodes := u.upgraded()
	return len(nodes) > 0 && !slices.ContainsFunc(nodes, func(n NodeRelease) bool { return !n.Exact || n.Version != v.String() })
}

// check tells whether the cluster can be upgraded to release target.
func (u *upgradeCluster) check(target kafkacompat.Version) UpgradeTarget {
	t := UpgradeTarget{Version: target.String(), Problems: []string{}, Warnings: []string{}, Defects: []DefectInfo{}, Java: []int{}}
	if latest, ok := u.releases.Latest(target); ok {
		t.Latest = latest == target
	}
	line, err := kafkacompat.LineFor(target)
	if err != nil {
		t.Problems = append(t.Problems, err.Error())
		return t
	}
	name := fmt.Sprintf("%d.%d", target.Major, target.Minor)
	t.MinJava, t.Java = line.MinJava, slices.Clone(line.Java)
	if !line.Contains(target) {
		t.Warnings = append(t.Warnings, fmt.Sprintf("Brokerium does not know Kafka %s yet and applies the requirements of %s: "+
			"read the upgrade notes of %s first", name, line, name))
	}
	t.Problems = append(t.Problems, u.pathProblems(target)...)
	if line.MinMetadataLevel > 0 && u.metadataLevel > 0 && u.metadataLevel < line.MinMetadataLevel {
		t.Problems = append(t.Problems, fmt.Sprintf("Kafka %s needs metadata.version %s or later, and the cluster is on %s: finalize "+
			"the upgrade to the release it runs first (finalize-upgrade)", name, cluster.MetadataVersionName(line.MinMetadataLevel),
			cluster.MetadataVersionName(u.metadataLevel)))
	}
	problems, warnings := u.javaChecks(line, name)
	t.Problems, t.Warnings = append(t.Problems, problems...), append(t.Warnings, warnings...)
	if u.agents && !u.releases.Has(target) {
		t.Warnings = append(t.Warnings, u.unlisted(target))
	}
	for _, d := range kafkacompat.Defects(target) {
		if info, exposed := u.defect(d, []string{target.String()}); exposed {
			t.Defects = append(t.Defects, info)
		}
	}
	t.Allowed = len(t.Problems) == 0
	return t
}

const noRelease = "no node of the cluster reports its Kafka release: check that the brokers answer and, on the Nodes page, " +
	"that the agents of the cluster are connected"

// pathProblems check the releases that the nodes run against an upgrade to target.
func (u *upgradeCluster) pathProblems(target kafkacompat.Version) []string {
	from, ok := u.from()
	if !ok {
		return []string{noRelease}
	}
	var newer, versions, unknown []string
	exact := true
	for _, n := range u.upgraded() {
		lo, _, known := rangeOf(n)
		switch {
		case !known:
			unknown = append(unknown, n.Name)
		case target.Less(lo):
			newer, versions = append(newer, n.Name), append(versions, n.Version)
		}
		exact = exact && (!known || n.Exact)
	}
	switch {
	case len(newer) > 0:
		slices.Sort(versions)
		versions = slices.Compact(versions)
		return []string{fmt.Sprintf("%s %s %s, newer than %s: Brokerium does not downgrade Kafka, choose %s or later",
			kafkacompat.List(newer), verb(newer, "runs", "run"), kafkacompat.List(versions), target, versions[len(versions)-1])}
	case !from.Less(target) && len(unknown) > 0:
		return []string{fmt.Sprintf("every node whose release is known runs %s or later already, and the Kafka release of %s is not known",
			target, kafkacompat.List(unknown))}
	case !from.Less(target) && exact:
		return []string{fmt.Sprintf("every node runs %s already", target)}
	case !from.Less(target):
		return []string{fmt.Sprintf("every node runs %s or later already", target)}
	}
	if err := kafkacompat.CheckPath(u.mode, from, target); err != nil {
		return []string{err.Error()}
	}
	return nil
}

// javaChecks check the Java runtimes that the agents of the managed nodes report.
func (u *upgradeCluster) javaChecks(line kafkacompat.Line, name string) (problems, warnings []string) {
	below, unsupported := map[int][]string{}, map[int][]string{}
	var unknown []string
	for _, n := range u.nodes {
		if !n.Managed {
			continue
		}
		switch java := kafkacompat.JavaFeature(n.JavaVersion); {
		case java == 0:
			unknown = append(unknown, n.Name)
		case !line.Runs(java):
			below[java] = append(below[java], n.Name)
		case !line.Supports(java):
			unsupported[java] = append(unsupported[java], n.Name)
		}
	}
	for _, java := range slices.Sorted(maps.Keys(below)) {
		names := below[java]
		problems = append(problems, fmt.Sprintf("%s %s Java %d, and Kafka %s needs Java %d or later on brokers and controllers: install "+
			"Java %d or later (Kafka %s supports %s) on %s and restart brokerium-agent there, which reads the Java version when it starts",
			kafkacompat.List(names), verb(names, "runs", "run"), java, name, line.MinJava, line.MinJava, name, line.JavaList(),
			verb(names, "the host", "these hosts")))
	}
	for _, java := range slices.Sorted(maps.Keys(unsupported)) {
		names := unsupported[java]
		warnings = append(warnings, fmt.Sprintf("%s %s Java %d, which the documentation of Kafka %s does not support: it supports Java %s",
			kafkacompat.List(names), verb(names, "runs", "run"), java, name, line.JavaList()))
	}
	if len(unknown) > 0 {
		warnings = append(warnings, fmt.Sprintf("%s %s no Java runtime: Kafka %s needs Java %d or later", kafkacompat.List(unknown),
			verb(unknown, "reports", "report"), name, line.MinJava))
	}
	return problems, warnings
}

// unlisted warns about a target that the release list lacks.
func (u *upgradeCluster) unlisted(target kafkacompat.Version) string {
	switch u.releases.Source {
	case kafkacompat.SourceMirror:
		return fmt.Sprintf("the mirror %s does not list %s: agents try the Apache mirrors after it", u.releases.URL, target)
	case kafkacompat.SourceArchive:
		return fmt.Sprintf("%s lists no release %s: the download fails before any node restarts unless the release exists", u.releases.URL, target)
	}
	return fmt.Sprintf("%s is not among the releases that this version of Brokerium knows: the download fails before any node "+
		"restarts unless the release exists", target)
}

// defect describes a defect of the releases versions, and reports whether the brokers are exposed
// to it: always unless it needs a setting that the configuration of every broker lacks.
func (u *upgradeCluster) defect(d kafkacompat.Defect, versions []string) (DefectInfo, bool) {
	info := DefectInfo{ID: d.ID, URL: d.URL(), Summary: d.Summary, Versions: versions, FixedIn: []string{}, TargetOnly: d.TargetOnly}
	for _, f := range d.Fixed {
		if u.releases.Has(f) {
			info.FixedIn = append(info.FixedIn, f.String())
		}
	}
	if d.Setting == "" {
		return info, true
	}
	key, value, _ := strings.Cut(d.Setting, "=")
	if len(u.configs) == 0 {
		info.Setting = d.Setting
		return info, true
	}
	for _, entries := range u.configs {
		for _, e := range entries {
			if e.Name == key && e.Value == value {
				return info, true
			}
		}
	}
	return info, false
}

// current describes what the nodes run.
func (u *upgradeCluster) current() CurrentRelease {
	c := CurrentRelease{Versions: []string{}, Nodes: u.nodes, Defects: []DefectInfo{}, Notes: []string{}}
	if c.Nodes == nil {
		c.Nodes = []NodeRelease{}
	}
	exact, managed := map[string]bool{}, false
	var unknown, unreached []string
	for _, n := range u.nodes {
		managed = managed || n.Managed
		switch {
		case n.Version == "":
			unknown = append(unknown, n.Name)
		case !slices.Contains(c.Versions, n.Version):
			c.Versions = append(c.Versions, n.Version)
		}
		if n.Exact {
			exact[n.Version] = true
		}
		if !n.Managed {
			unreached = append(unreached, n.Name)
		}
	}
	slices.SortFunc(c.Versions, func(a, b string) int {
		ra, _ := kafka.ParseVersion(a)
		rb, _ := kafka.ParseVersion(b)
		return kafkacompat.Version(ra.Min).Compare(kafkacompat.Version(rb.Min))
	})
	if len(c.Versions) == 1 && len(unknown) == 0 && exact[c.Versions[0]] && len(exact) == 1 {
		c.Version = c.Versions[0]
	}
	if len(unknown) > 0 {
		c.Notes = append(c.Notes, fmt.Sprintf("the Kafka release of %s is not known", kafkacompat.List(unknown)))
	}
	if managed && len(unreached) > 0 {
		c.Notes = append(c.Notes, fmt.Sprintf("%s %s no brokerium-agent of this cluster: upgrades do not reach %s",
			kafkacompat.List(unreached), verb(unreached, "has", "have"), pronoun(unreached)))
	}
	byID := map[string]int{}
	for _, version := range slices.Sorted(maps.Keys(exact)) {
		v, ok := kafkacompat.ParseVersion(version)
		if !ok {
			continue
		}
		for _, d := range kafkacompat.Defects(v) {
			if d.TargetOnly {
				continue
			}
			if i, seen := byID[d.ID]; seen {
				c.Defects[i].Versions = append(c.Defects[i].Versions, version)
				continue
			}
			if info, exposed := u.defect(d, []string{version}); exposed {
				byID[d.ID] = len(c.Defects)
				c.Defects = append(c.Defects, info)
			}
		}
	}
	return c
}

// report lists the releases of the release list that the cluster could be upgraded to, or only
// version when it is set, with their checks.
func (u *upgradeCluster) report(version kafkacompat.Version) *UpgradeReport {
	r := &UpgradeReport{Mode: u.mode, Current: u.current(), Targets: []UpgradeTarget{},
		Releases: ReleaseSource{Source: u.releases.Source, URL: u.releases.URL, FetchedAt: u.releases.FetchedAt, Error: u.releases.Error}}
	if version != (kafkacompat.Version{}) {
		r.Targets = append(r.Targets, u.check(version))
		return r
	}
	from, known := u.from()
	if !known {
		r.Current.Notes = append(r.Current.Notes, noRelease)
		return r
	}
	newest := from
	for _, n := range u.upgraded() {
		if lo, _, ok := rangeOf(n); ok && newest.Less(lo) {
			newest = lo
		}
	}
	for _, v := range u.releases.Versions {
		if from.Less(v) && !v.Less(newest) {
			r.Targets = append(r.Targets, u.check(v))
		}
	}
	return r
}

// UpgradeTargets tells which releases the nodes of a cluster can be upgraded to: every newer
// release of the release list, or only version when it is set.
func (m *Manager) UpgradeTargets(ctx context.Context, clusterID, version string) (*UpgradeReport, error) {
	var target kafkacompat.Version
	if version != "" {
		var ok bool
		if target, ok = kafkacompat.ParseVersion(version); !ok {
			return nil, fmt.Errorf("invalid version %q: give a Kafka release such as %s", version, DefaultKafkaVersion)
		}
	}
	v, err := m.Clusters.View(ctx, clusterID, 20*time.Second)
	if err != nil {
		return nil, err
	}
	mn, err := m.managedNodes(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	u := newUpgradeCluster(v, mn, m.kafkaReleases(ctx))
	if v.Cluster.Provider == store.ProviderStrimzi {
		u.strimziRelease(m.strimziVersion(ctx, v.Cluster))
	}
	return u.report(target), nil
}

// KafkaReleases lists the Apache Kafka releases.
func (m *Manager) KafkaReleases(ctx context.Context) kafkacompat.ReleaseList {
	return m.kafkaReleases(ctx)
}

func (m *Manager) kafkaReleases(ctx context.Context) kafkacompat.ReleaseList {
	if m.Releases == nil {
		return kafkacompat.Builtin()
	}
	return m.Releases.List(ctx)
}

// strimziVersion is the Kafka release that Strimzi reports for its Kafka resource; empty when it
// cannot be read.
func (m *Manager) strimziVersion(ctx context.Context, c *store.Cluster) string {
	sc, err := m.strimziCluster(ctx, c)
	if err != nil {
		return ""
	}
	k, err := sc.Kafka(ctx)
	if err != nil {
		return ""
	}
	return k.Status.KafkaVersion
}

// strimziRelease takes the release that Strimzi reports for the brokers whose estimate it matches.
func (u *upgradeCluster) strimziRelease(version string) {
	v, ok := kafkacompat.ParseVersion(version)
	if !ok {
		return
	}
	for i, n := range u.nodes {
		if lo, hi, known := rangeOf(n); known && !v.Less(lo) && !hi.Less(v) {
			u.nodes[i].Version, u.nodes[i].Exact = version, true
		}
	}
}

// recordVersionPlan records the release that every node runs already in the cluster settings,
// which name the release of the nodes that operations add.
func recordVersionPlan(s Settings, version string) *ops.Planned {
	s.KafkaVersion = version
	return &ops.Planned{Doc: ops.PlanDoc{Summary: fmt.Sprintf("Every node runs Kafka %s already: record %s as the release of "+
		"the cluster, which nodes added later get", version, version), Warnings: []string{}},
		Steps: []ops.StepSpec{{Name: "Save the version", Kind: KindSetSettings, Args: NodeArgs{Settings: &s}}}}
}

// warnings render the defects of the target and of the releases that the nodes run for a plan.
func (u *upgradeCluster) warnings(t UpgradeTarget, target kafkacompat.Version) []string {
	out := slices.Clone(t.Warnings)
	for _, d := range t.Defects {
		out = append(out, fmt.Sprintf("target %s has %s: %s%s; %s", target, d.ID, d.Summary, condition(d), prefer(d, target)))
	}
	for _, d := range u.current().Defects {
		out = append(out, fmt.Sprintf("the current release %s %s %s: %s%s; the restarts of this upgrade meet it",
			kafkacompat.List(d.Versions), verb(d.Versions, "has", "have"), d.ID, d.Summary, condition(d)))
	}
	return out
}

func condition(d DefectInfo) string {
	if d.Setting == "" {
		return ""
	}
	return " (brokers with " + d.Setting + ")"
}

// prefer names the releases newer than target that fix a defect.
func prefer(d DefectInfo, target kafkacompat.Version) string {
	var newer []string
	for _, f := range d.FixedIn {
		if v, ok := kafkacompat.ParseVersion(f); ok && target.Less(v) {
			newer = append(newer, f)
		}
	}
	if len(newer) == 0 {
		return "no newer release fixes it yet"
	}
	return "prefer " + strings.Replace(kafkacompat.List(newer), " and ", " or ", 1)
}

func verb(names []string, one, many string) string {
	if len(names) == 1 {
		return one
	}
	return many
}

func pronoun(names []string) string {
	if len(names) == 1 {
		return "it"
	}
	return "them"
}

// versionText names the releases that nodes run for plan summaries: "4.3.1", "4.3.1 and 4.4.0".
func versionText(c CurrentRelease) string {
	if len(c.Versions) == 0 {
		return "an unknown release"
	}
	return kafkacompat.List(c.Versions)
}

// releasesOf lists the release of each node for plan details.
func releasesOf(nodes []NodeRelease) map[string]string {
	out := map[string]string{}
	for _, n := range nodes {
		out[n.Name] = n.Version
	}
	return out
}

// onTarget names the managed nodes whose agents report release target.
func onTarget(nodes []NodeRelease, target kafkacompat.Version) []string {
	var out []string
	for _, n := range nodes {
		if n.Managed && n.Exact && n.Version == target.String() {
			out = append(out, n.Name)
		}
	}
	return out
}
