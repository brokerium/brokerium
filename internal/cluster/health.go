// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package cluster

import (
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/store"
)

// Health statuses.
const (
	HealthOK          = "ok"
	HealthWarning     = "warning"
	HealthCritical    = "critical"
	HealthUnreachable = "unreachable"
	HealthUnknown     = "unknown"
)

// Issue is one finding of the health evaluation.
type Issue struct {
	Severity string `json:"severity"`
	Code     string `json:"code"`
	Message  string `json:"message"`
}

// Health summarizes the state of a cluster.
type Health struct {
	Status             string  `json:"status"`
	Issues             []Issue `json:"issues"`
	Brokers            int     `json:"brokers"`
	BrokersAlive       int     `json:"brokersAlive"`
	BrokersFenced      int     `json:"brokersFenced"`
	BrokersCordoned    int     `json:"brokersCordoned"`
	Topics             int     `json:"topics"`
	Partitions         int     `json:"partitions"`
	OfflinePartitions  int     `json:"offlinePartitions"`
	UnderReplicated    int     `json:"underReplicated"`
	UnderMinISR        int     `json:"underMinIsr"`
	AtMinISR           int     `json:"atMinIsr"`
	Reassigning        int     `json:"reassigning"`
	QuorumLeader       int32   `json:"quorumLeader"`
	Voters             int     `json:"voters"`
	VotersLagging      int     `json:"votersLagging"`
	DiskUsedPercentMax float64 `json:"diskUsedPercentMax"`
	MetadataVersion    string  `json:"metadataVersion"`
	KRaftVersion       int16   `json:"kraftVersion"`
	// Mode is kraft, zookeeper or migration; empty when unknown.
	Mode string `json:"mode"`
	// Controller is the active controller: the quorum leader, or the controller broker of a
	// ZooKeeper-based cluster; -1 when there is none or it is not known.
	Controller int32 `json:"controller"`
	// Versions are the Kafka versions of the brokers, oldest first.
	Versions      []string `json:"versions"`
	MixedVersions bool     `json:"mixedVersions"`
}

// VoterLagThreshold is the metadata offset lag above which a voter counts as lagging.
const VoterLagThreshold = 5000

// DiskFullPercent is the disk usage at which a broker volume counts as full.
const DiskFullPercent = 90

// Oldest Kafka release Brokerium supports for existing clusters (ADR 0022).
const minMajor, minMinor = 3, 5

// ZooKeeperBased reports whether a cluster mode still involves ZooKeeper.
func ZooKeeperBased(mode string) bool {
	return mode == kafka.ModeZooKeeper || mode == kafka.ModeMigration
}

// DiskUsedPercent is how full the volumes of a broker are; 0 when unknown.
func DiskUsedPercent(b kafka.Broker) float64 {
	if b.DiskTotalBytes <= 0 {
		return 0
	}
	return 100 * float64(b.DiskTotalBytes-b.DiskUsableBytes) / float64(b.DiskTotalBytes)
}

// Evaluate derives health from a snapshot.
func Evaluate(s *kafka.Snapshot, now time.Time) Health {
	h := Health{Status: HealthOK, QuorumLeader: -1, Controller: -1, Mode: s.Mode, MixedVersions: s.MixedVersions,
		Versions: []string{}, Issues: []Issue{}}
	add := func(sev, code, format string, args ...any) {
		h.Issues = append(h.Issues, Issue{Severity: sev, Code: code, Message: fmt.Sprintf(format, args...)})
	}

	adding := reassigning(s)
	h.Reassigning = len(s.Reassignments)

	registered := map[int32]bool{}
	for _, b := range s.Brokers {
		registered[b.ID] = true
		h.Brokers++
		if b.Alive {
			h.BrokersAlive++
		}
		if b.Fenced {
			h.BrokersFenced++
		}
		if b.Cordoned {
			h.BrokersCordoned++
		}
		h.DiskUsedPercentMax = max(h.DiskUsedPercentMax, DiskUsedPercent(b))
	}
	h.Versions = brokerVersions(s.Brokers)
	if s.MixedVersions {
		add("info", "mixed_versions", "the brokers run different Kafka versions: %s", versionsByBroker(s.Brokers))
	}
	var old []string
	for _, b := range s.Brokers {
		if r, ok := kafka.ParseVersion(b.Version); ok && r.Below(minMajor, minMinor) {
			old = append(old, fmt.Sprintf("%d (%s)", b.ID, b.Version))
		}
	}
	if len(old) > 0 {
		add(HealthWarning, "unsupported_version", "broker(s) %s run Kafka before %d.%d, the oldest release Brokerium supports",
			strings.Join(old, ", "), minMajor, minMinor)
	}
	var fenced []string
	for _, b := range s.Brokers {
		if b.Fenced || !b.Alive {
			fenced = append(fenced, fmt.Sprint(b.ID))
		}
	}
	if len(fenced) > 0 {
		add(HealthWarning, "broker_fenced", "broker(s) %s registered but not serving (fenced or offline)", strings.Join(fenced, ", "))
	}
	if h.BrokersCordoned > 0 {
		add("info", "broker_cordoned", "%d broker(s) cordoned: no new replicas are placed there", h.BrokersCordoned)
	}
	if h.DiskUsedPercentMax >= DiskFullPercent {
		add(HealthCritical, "disk_full", "a broker volume is %.0f%% full", h.DiskUsedPercentMax)
	} else if h.DiskUsedPercentMax >= 80 {
		add(HealthWarning, "disk_high", "a broker volume is %.0f%% full", h.DiskUsedPercentMax)
	}

	for _, t := range s.Topics {
		h.Topics++
		for _, p := range t.Partitions {
			h.Partitions++
			st := classify(t, p, adding[t.Name][p.ID])
			switch {
			case st.offline:
				h.OfflinePartitions++
				continue
			case st.underMinISR:
				h.UnderMinISR++
			case st.atMinISR:
				h.AtMinISR++
			}
			if st.underReplicated {
				h.UnderReplicated++
			}
		}
	}
	if h.OfflinePartitions > 0 {
		add(HealthCritical, "offline_partitions", "%d partition(s) have no leader", h.OfflinePartitions)
	}
	if h.UnderMinISR > 0 {
		add(HealthCritical, "under_min_isr", "%d partition(s) are below min.insync.replicas; acks=all writes fail", h.UnderMinISR)
	}
	if h.UnderReplicated > 0 {
		add(HealthWarning, "under_replicated", "%d partition(s) are under-replicated", h.UnderReplicated)
	}
	if h.Reassigning > 0 {
		add("info", "reassigning", "%d partition reassignment(s) in progress", h.Reassigning)
	}

	if q := s.Quorum; q != nil {
		h.QuorumLeader, h.Controller = q.LeaderID, q.LeaderID
		h.Voters = len(q.Voters)
		for _, v := range q.Voters {
			stale := v.LastCaughtUpTimestamp > 0 && now.Sub(time.UnixMilli(v.LastCaughtUpTimestamp)) > 30*time.Second
			if v.Role != "leader" && (v.Lag > VoterLagThreshold || stale) {
				h.VotersLagging++
			}
		}
		if q.LeaderID < 0 {
			add(HealthCritical, "no_quorum_leader", "the controller quorum has no leader")
		}
		if h.Voters > 0 && h.VotersLagging >= (h.Voters+1)/2 {
			add(HealthCritical, "quorum_at_risk", "%d of %d controller voters are lagging", h.VotersLagging, h.Voters)
		} else if h.VotersLagging > 0 {
			add(HealthWarning, "voter_lagging", "%d controller voter(s) are lagging", h.VotersLagging)
		}
		if h.Voters%2 == 0 && h.Voters > 0 {
			add("info", "even_voters", "%d voters tolerate as many failures as %d", h.Voters, h.Voters-1)
		}
		var stale []string
		for _, o := range q.Observers {
			if registered[o.NodeID] {
				continue
			}
			if o.LastFetchTimestamp > 0 && now.Sub(time.UnixMilli(o.LastFetchTimestamp)) > time.Minute {
				stale = append(stale, fmt.Sprint(o.NodeID))
			}
		}
		if len(stale) > 0 {
			add("info", "stale_observers", "node(s) %s stopped fetching metadata (removed controllers or stopped nodes)", strings.Join(stale, ", "))
		}
	} else if ZooKeeperBased(s.Mode) {
		h.Controller = s.ControllerID
		if s.ControllerID < 0 {
			add(HealthCritical, "no_controller", "the cluster has no active controller")
		}
	} else if s.Has(kafka.PartQuorum) {
		add(HealthWarning, "quorum_unknown", "the controller quorum could not be described")
	}

	for _, f := range s.Features {
		switch f.Name {
		case "metadata.version":
			h.MetadataVersion = MetadataVersionName(f.Finalized)
		case "kraft.version":
			h.KRaftVersion = f.Finalized
		}
	}
	if len(s.Errors) > 0 {
		add(HealthWarning, "partial_snapshot", "some information could not be collected: %s", strings.Join(s.Errors, "; "))
	}
	h.settle()
	return h
}

// reassigning returns the partitions with a reassignment in progress by topic.
func reassigning(s *kafka.Snapshot) map[string]map[int32]bool {
	out := map[string]map[int32]bool{}
	for _, r := range s.Reassignments {
		if out[r.Topic] == nil {
			out[r.Topic] = map[int32]bool{}
		}
		out[r.Topic][r.Partition] = true
	}
	return out
}

// partitionState classifies a partition for the health counters. Partitions that are being
// reassigned are not under-replicated while their new replicas catch up.
type partitionState struct {
	offline, underReplicated, underMinISR, atMinISR bool
}

func classify(t kafka.Topic, p kafka.Partition, reassigned bool) partitionState {
	if p.Leader < 0 {
		return partitionState{offline: true}
	}
	return partitionState{
		underReplicated: len(p.ISR) < len(p.Replicas) && !reassigned,
		underMinISR:     len(p.ISR) < t.MinISR,
		atMinISR:        len(p.ISR) == t.MinISR && len(p.Replicas) > t.MinISR,
	}
}

// WithoutTopics returns the counters of h without the under-replicated and under-min-ISR
// partitions of the given topics, for the health gates of operations that change the
// replication of these topics. The status and the issues stay as they are.
func WithoutTopics(h Health, s *kafka.Snapshot, topics []string) Health {
	if len(topics) == 0 || s == nil {
		return h
	}
	skip := map[string]bool{}
	for _, t := range topics {
		skip[t] = true
	}
	adding := reassigning(s)
	for _, t := range s.Topics {
		if !skip[t.Name] {
			continue
		}
		for _, p := range t.Partitions {
			st := classify(t, p, adding[t.Name][p.ID])
			if st.underReplicated {
				h.UnderReplicated--
			}
			if st.underMinISR {
				h.UnderMinISR--
			}
		}
	}
	return h
}

// settle raises the status to the most severe issue and orders the issues by severity.
func (h *Health) settle() {
	for _, i := range h.Issues {
		switch {
		case i.Severity == HealthCritical:
			h.Status = HealthCritical
		case i.Severity == HealthWarning && h.Status == HealthOK:
			h.Status = HealthWarning
		}
	}
	sort.SliceStable(h.Issues, func(i, j int) bool { return severityRank(h.Issues[i].Severity) > severityRank(h.Issues[j].Severity) })
}

// CertificateIssues reports agent certificates of nodes that expired or expire within warning,
// which means the agent did not renew them.
func CertificateIssues(nodes []*store.Node, now time.Time, warning time.Duration) []Issue {
	var out []Issue
	for _, n := range nodes {
		if n.CertNotAfter == nil {
			continue
		}
		until := n.CertNotAfter.UTC().Format(time.DateTime) + " UTC"
		switch left := n.CertNotAfter.Sub(now); {
		case left <= 0:
			out = append(out, Issue{Severity: HealthCritical, Code: "agent_certificate_expired",
				Message: fmt.Sprintf("the agent certificate of node %s expired at %s; enroll the node again with a new join token", n.Name, until)})
		case left <= warning:
			out = append(out, Issue{Severity: HealthWarning, Code: "agent_certificate_expiring",
				Message: fmt.Sprintf("the agent certificate of node %s expires at %s and was not renewed; check that the agent is connected and at least version 0.2.0", n.Name, until)})
		}
	}
	return out
}

func severityRank(s string) int {
	switch s {
	case HealthCritical:
		return 3
	case HealthWarning:
		return 2
	default:
		return 1
	}
}

// brokerVersions lists the distinct versions of the brokers, oldest first.
func brokerVersions(brokers []kafka.Broker) []string {
	seen := map[string]bool{}
	out := []string{}
	for _, b := range brokers {
		if b.Version != "" && !seen[b.Version] {
			seen[b.Version] = true
			out = append(out, b.Version)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		a, _ := kafka.ParseVersion(out[i])
		b, _ := kafka.ParseVersion(out[j])
		if a.Min != b.Min {
			return a.Min.Less(b.Min)
		}
		return out[i] < out[j]
	})
	return out
}

// versionsByBroker renders the brokers of each version, for example "3.9 (101, 102), 4.0 (103)".
func versionsByBroker(brokers []kafka.Broker) string {
	ids := map[string][]string{}
	for _, b := range brokers {
		if b.Version != "" {
			ids[b.Version] = append(ids[b.Version], fmt.Sprint(b.ID))
		}
	}
	var parts []string
	for _, v := range brokerVersions(brokers) {
		parts = append(parts, fmt.Sprintf("%s (%s)", v, strings.Join(ids[v], ", ")))
	}
	return strings.Join(parts, ", ")
}

// metadataVersions maps metadata.version feature levels to release names, taken from
// MetadataVersion.java on the Kafka 4.4 branch.
var metadataVersions = map[int16]string{
	1: "3.0-IV1", 2: "3.1-IV0", 3: "3.2-IV0", 4: "3.3-IV0", 5: "3.3-IV1", 6: "3.3-IV2",
	7: "3.3-IV3", 8: "3.4-IV0", 9: "3.5-IV0", 10: "3.5-IV1", 11: "3.5-IV2", 12: "3.6-IV0", 13: "3.6-IV1",
	14: "3.6-IV2", 15: "3.7-IV0", 16: "3.7-IV1", 17: "3.7-IV2", 18: "3.7-IV3", 19: "3.7-IV4", 20: "3.8-IV0",
	21: "3.9-IV0", 22: "4.0-IV0", 23: "4.0-IV1", 24: "4.0-IV2", 25: "4.0-IV3", 26: "4.1-IV0", 27: "4.1-IV1",
	28: "4.2-IV0", 29: "4.2-IV1", 30: "4.3-IV0", 31: "4.4-IV0", 32: "4.4-IV1", 33: "4.4-IV2", 34: "4.5-IV0",
}

// MetadataVersionName renders a metadata.version level; unknown levels are shown as numbers.
func MetadataVersionName(level int16) string {
	if name, ok := metadataVersions[level]; ok {
		return name
	}
	return fmt.Sprintf("level %d", level)
}
