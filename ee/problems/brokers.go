// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package problems

import (
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/kafka"
	"github.com/brokerium/brokerium/internal/store"
)

// The rules of this file read the configurations of the brokers, which the cluster service
// reads every five minutes, and the versions and modes of the brokers. They work on KRaft and
// on ZooKeeper-based clusters.

// sourceDefault is the source of a config entry that is not set anywhere.
const sourceDefault = "DEFAULT_CONFIG"

// internalSettings are the broker settings with which Kafka creates its internal topics and the
// least value each needs on clusters with at least targetReplicas brokers.
var internalSettings = []struct {
	name  string
	least int
}{
	{"offsets.topic.replication.factor", targetReplicas},
	{"transaction.state.log.replication.factor", targetReplicas},
	{"transaction.state.log.min.isr", 2},
}

// settings are the configurations of the brokers by broker id and config name.
type settings map[int32]map[string]kafka.ConfigEntry

func brokerSettings(in *Input) settings {
	out := settings{}
	for id, entries := range in.BrokerConfigs {
		m := make(map[string]kafka.ConfigEntry, len(entries))
		for _, e := range entries {
			m[e.Name] = e
		}
		out[id] = m
	}
	return out
}

func (s settings) ids() []int32 {
	return slices.Sorted(maps.Keys(s))
}

// valuesByBroker renders the brokers of each value, the value of the lowest broker first:
// "1048588 on 101 and 103; 2097152 on 102".
func valuesByBroker(values map[string][]int32) string {
	keys := slices.Collect(maps.Keys(values))
	sort.Slice(keys, func(i, j int) bool { return slices.Min(values[keys[i]]) < slices.Min(values[keys[j]]) })
	parts := make([]string, 0, len(keys))
	for _, v := range keys {
		shown := v
		if shown == "" {
			shown = "(empty)"
		}
		ids := slices.Sorted(slices.Values(values[v]))
		parts = append(parts, shown+" on "+andList(ids))
	}
	return strings.Join(parts, "; ")
}

// andList names ids: "101", "101 and 102" or "101, 102 and 103".
func andList(ids []int32) string {
	s := make([]string, len(ids))
	for i, id := range ids {
		s[i] = strconv.Itoa(int(id))
	}
	if len(s) == 1 {
		return s[0]
	}
	return strings.Join(s[:len(s)-1], ", ") + " and " + s[len(s)-1]
}

// brokerConfigsDiffer finds configs with different values on the brokers. Keys that differ by
// design, sensitive keys, keys that some brokers do not know and keys at their default on every
// broker, whose defaults change between releases, do not count.
func brokerConfigsDiffer(in *Input, add func(Finding)) {
	cfg := brokerSettings(in)
	ids := cfg.ids()
	if len(ids) < 2 {
		return
	}
	names := map[string]bool{}
	for _, id := range ids {
		for name := range cfg[id] {
			names[name] = true
		}
	}
	var evidence []Evidence
	var keys, dynamic []string
	for _, name := range slices.Sorted(maps.Keys(names)) {
		if perBrokerKey(name) || operationKeys[name] {
			continue
		}
		values := map[string][]int32{}
		configured, readOnly, complete := false, false, true
		for _, id := range ids {
			e, ok := cfg[id][name]
			if !ok || e.Sensitive {
				complete = false
				break
			}
			values[e.Value] = append(values[e.Value], id)
			configured = configured || e.Source != sourceDefault
			readOnly = readOnly || e.ReadOnly
		}
		if !complete || !configured || len(values) < 2 {
			continue
		}
		keys = append(keys, name)
		evidence = append(evidence, Evidence{name, valuesByBroker(values)})
		if !readOnly {
			dynamic = append(dynamic, name)
		}
	}
	if len(keys) == 0 {
		return
	}
	var fixes []Fix
	if len(dynamic) > 0 && in.View.Capabilities.ManageConfigs {
		label := fmt.Sprintf("Align %d dynamic configs", len(dynamic))
		if len(dynamic) == 1 {
			label = "Align " + dynamic[0]
		}
		fixes = []Fix{{Operation: OpAlignBrokerConfigs, Label: label, Params: AlignParams{Keys: dynamic}}}
	}
	add(Finding{Code: "broker-configs-differ", Severity: SeverityWarning, Object: clusterObject(in),
		Title: "Broker configurations differ",
		Explanation: fmt.Sprintf("%d config(s) have different values on the brokers: %s. Brokers with different settings "+
			"behave differently: a partition follows other limits depending on the broker that leads it, and a problem "+
			"shows on some brokers only.", len(keys), strings.Join(keys, ", ")),
		Evidence: evidence,
		Recommendation: "Give every broker the same value: align the dynamic configs to one cluster-wide value, and change " +
			"the read-only ones in server.properties of the brokers, followed by a rolling restart.",
		Fixes: fixes})
}

// brokerVersionsDiffer finds brokers on different Kafka releases.
func brokerVersionsDiffer(in *Input, add func(Finding)) {
	s := in.View.Snapshot
	if s == nil || !s.MixedVersions {
		return
	}
	byVersion := map[string][]int32{}
	for _, b := range s.Brokers {
		if b.Version != "" {
			byVersion[b.Version] = append(byVersion[b.Version], b.ID)
		}
	}
	versions := slices.Collect(maps.Keys(byVersion))
	sort.Slice(versions, func(i, j int) bool {
		a, _ := kafka.ParseVersion(versions[i])
		b, _ := kafka.ParseVersion(versions[j])
		if a.Min != b.Min {
			return a.Min.Less(b.Min)
		}
		return versions[i] < versions[j]
	})
	evidence := make([]Evidence, 0, len(versions))
	parts := make([]string, 0, len(versions))
	for _, v := range versions {
		ids := slices.Sorted(slices.Values(byVersion[v]))
		evidence = append(evidence, Evidence{"Kafka " + v, brokerList(ids)})
		parts = append(parts, fmt.Sprintf("%s on %s", v, andList(ids)))
	}
	add(Finding{Code: "broker-versions-differ", Severity: SeverityWarning, Object: clusterObject(in),
		Title: "Brokers on different Kafka versions",
		Explanation: fmt.Sprintf("The brokers run different Kafka releases: %s. Mixed releases belong to a rolling upgrade: "+
			"until every broker runs the same release, the features of the newer one stay off, and a cluster that stays "+
			"mixed runs a combination that is rarely tested.", strings.Join(parts, ", ")),
		Evidence: evidence,
		Recommendation: "Finish the rolling upgrade, so that every broker runs the same release; then raise metadata.version " +
			"(KRaft) or inter.broker.protocol.version (ZooKeeper)."})
}

// metadataVersionBehind finds a KRaft cluster whose metadata.version is below the level the
// brokers support. Brokers on different releases support different levels, so the rule waits
// until they run one release.
func metadataVersionBehind(in *Input, add func(Finding)) {
	s := in.View.Snapshot
	if s == nil || s.Mode != kafka.ModeKRaft || s.MixedVersions {
		return
	}
	for _, f := range s.Features {
		if f.Name != "metadata.version" || f.Finalized <= 0 || f.Finalized >= f.SupportedMax {
			continue
		}
		finalized, supported := cluster.MetadataVersionName(f.Finalized), cluster.MetadataVersionName(f.SupportedMax)
		var fixes []Fix
		if in.View.Capabilities.FinalizeFeatures {
			fixes = []Fix{{Operation: "finalize-upgrade", Label: "Finalize the upgrade", Params: struct{}{}}}
		}
		add(Finding{Code: "metadata-version-behind", Severity: SeverityInfo, Object: clusterObject(in),
			Title: "metadata.version behind the brokers",
			Explanation: fmt.Sprintf("The brokers support metadata.version %s, but the cluster is finalized at %s. The "+
				"features of the newer metadata versions stay off until the upgrade is finalized. Finalizing cannot be "+
				"undone for most levels, which is why Kafka leaves it to the operator.", supported, finalized),
			Evidence: []Evidence{{"metadata.version", finalized}, {"supported by the brokers", supported}},
			Recommendation: "When the brokers and the controllers run the new release and the cluster works as expected, " +
				"finalize the upgrade to raise metadata.version and the other features.",
			Fixes: fixes})
	}
}

// protocolRelease reads the release of an inter.broker.protocol.version such as 3.5-IV2.
func protocolRelease(v string) (kafka.Release, bool) {
	v, _, _ = strings.Cut(v, "-")
	parts := strings.Split(v, ".")
	if len(parts) < 2 {
		return kafka.Release{}, false
	}
	major, err1 := strconv.Atoi(parts[0])
	minor, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil {
		return kafka.Release{}, false
	}
	return kafka.Release{Major: major, Minor: minor}, true
}

// interBrokerProtocolBehind finds brokers of a ZooKeeper-based cluster whose
// inter.broker.protocol.version is older than every release they may run.
func interBrokerProtocolBehind(in *Input, add func(Finding)) {
	s := in.View.Snapshot
	if s == nil || !cluster.ZooKeeperBased(s.Mode) {
		return
	}
	var ids []int32
	var evidence []Evidence
	for _, b := range s.Brokers {
		ibp, ok := protocolRelease(b.InterBrokerProtocolVersion)
		r, known := kafka.ParseVersion(b.Version)
		if !ok || !known || !ibp.Less(kafka.Release{Major: r.Min.Major, Minor: r.Min.Minor}) {
			continue
		}
		ids = append(ids, b.ID)
		evidence = append(evidence, Evidence{fmt.Sprintf("broker %d", b.ID),
			fmt.Sprintf("inter.broker.protocol.version %s, Kafka %s", b.InterBrokerProtocolVersion, b.Version)})
	}
	if len(ids) == 0 {
		return
	}
	add(Finding{Code: "inter-broker-protocol-behind", Severity: SeverityInfo, Object: clusterObject(in),
		Title: "inter.broker.protocol.version behind the brokers",
		Explanation: fmt.Sprintf("The inter.broker.protocol.version of %s is older than the Kafka release %s. The "+
			"brokers keep the older protocol between them, so the features of the newer release stay off, and a "+
			"migration to KRaft needs a current protocol version.", brokerList(ids), plural(len(ids), "it runs", "they run")),
		Evidence: evidence,
		Recommendation: "When every broker runs the new release and the cluster works as expected, set " +
			"inter.broker.protocol.version to that release in server.properties and restart the brokers one at a time."})
}

// listener is a listener of a broker with its security protocol.
type listener struct{ name, protocol string }

func splitList(v string) []string {
	var out []string
	for _, s := range strings.Split(v, ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// clientListeners returns the listeners of a broker other than the controller listeners, with
// their protocols from listener.security.protocol.map; a listener missing there is named after
// its protocol.
func clientListeners(c map[string]kafka.ConfigEntry) []listener {
	protocols := map[string]string{}
	for _, pair := range splitList(c["listener.security.protocol.map"].Value) {
		if name, protocol, ok := strings.Cut(pair, ":"); ok {
			protocols[strings.ToUpper(strings.TrimSpace(name))] = strings.ToUpper(strings.TrimSpace(protocol))
		}
	}
	controllers := map[string]bool{}
	for _, name := range splitList(c["controller.listener.names"].Value) {
		controllers[strings.ToUpper(name)] = true
	}
	var out []listener
	for _, l := range splitList(c["listeners"].Value) {
		name, _, ok := strings.Cut(l, "://")
		if !ok {
			continue
		}
		name = strings.ToUpper(strings.TrimSpace(name))
		if controllers[name] {
			continue
		}
		protocol := protocols[name]
		if protocol == "" {
			protocol = name
		}
		out = append(out, listener{name: name, protocol: protocol})
	}
	return out
}

// Why the authorizer of a broker lets unauthenticated clients in.
const (
	openNoAuthorizer  = "no authorizer"
	openAllowEveryone = "allow.everyone.if.no.acl.found=true"
	openAnonymous     = "Brokerium is authorized without authentication"
)

// anonymousAccess reports whether Brokerium connects to the cluster without authentication, as
// User:ANONYMOUS like every client of a PLAINTEXT listener. Reading the broker configurations
// needs DESCRIBE_CONFIGS on the cluster, so brokers whose configurations Brokerium read this way
// authorize unauthenticated clients.
func anonymousAccess(c *store.Cluster) bool {
	return c != nil && (c.Security.Protocol == "" || strings.EqualFold(c.Security.Protocol, kafka.ProtocolPlaintext))
}

// openAccess returns why the authorizer of a broker lets unauthenticated clients in, or "".
// Kafka shows allow.everyone.if.no.acl.found and super.users as sensitive, without their values,
// so a value of the first counts only where a broker shows it.
func openAccess(c map[string]kafka.ConfigEntry, anonymous bool) string {
	allow := c["allow.everyone.if.no.acl.found"]
	switch {
	case c["authorizer.class.name"].Value == "":
		return openNoAuthorizer
	case !allow.Sensitive && strings.EqualFold(allow.Value, "true"):
		return openAllowEveryone
	case anonymous:
		return openAnonymous
	}
	return ""
}

// plaintextOpen finds PLAINTEXT listeners on brokers that let unauthenticated clients in: no
// authorizer, one that allows everything that has no ACL, or one that authorizes Brokerium while
// it connects without authentication.
func plaintextOpen(in *Input, add func(Finding)) {
	cfg := brokerSettings(in)
	anonymous := anonymousAccess(in.View.Cluster)
	var ids []int32
	var evidence []Evidence
	reasons := map[string]bool{}
	for _, id := range cfg.ids() {
		c := cfg[id]
		reason := openAccess(c, anonymous)
		if reason == "" {
			continue
		}
		var names []string
		for _, l := range clientListeners(c) {
			if l.protocol == kafka.ProtocolPlaintext {
				names = append(names, l.name)
			}
		}
		if len(names) == 0 {
			continue
		}
		ids = append(ids, id)
		reasons[reason] = true
		evidence = append(evidence, Evidence{fmt.Sprintf("broker %d", id), strings.Join(names, ", ") + "; " + reason})
	}
	if len(ids) == 0 {
		return
	}
	var risks []string
	if reasons[openNoAuthorizer] {
		risks = append(risks, "without an authorizer nothing checks their requests, so anyone who reaches these ports "+
			"can read, write and delete every topic and change the cluster")
	}
	if reasons[openAllowEveryone] {
		risks = append(risks, "the authorizer allows every request that no ACL covers (allow.everyone.if.no.acl.found=true), "+
			"so anyone who reaches these ports can use every topic, group and cluster action that no ACL protects")
	}
	if reasons[openAnonymous] {
		risks = append(risks, "Brokerium connects without authentication, as User:ANONYMOUS like these clients, and the "+
			"authorizer lets it read the broker configurations, so unauthenticated clients have at least that access, "+
			"through allow.everyone.if.no.acl.found=true, super.users or ACLs of User:ANONYMOUS (Kafka does not show the "+
			"values of the first two)")
	}
	add(Finding{Code: "listener-plaintext-open", Severity: SeverityWarning, Object: clusterObject(in),
		Title: "Unauthenticated listeners without access control",
		Explanation: fmt.Sprintf("%s %s unauthenticated PLAINTEXT connections: %s.",
			capitalize(brokerList(ids)), plural(len(ids), "accepts", "accept"), strings.Join(risks, "; ")),
		Evidence: evidence,
		Recommendation: "Require authentication on the listeners that clients reach (SASL_SSL, or SSL with client " +
			"certificates), or keep PLAINTEXT listeners on a private network; set allow.everyone.if.no.acl.found=false, " +
			"keep User:ANONYMOUS out of super.users and grant access with ACLs, and connect Brokerium with its own credentials."})
}

// saslPlainCleartext finds SASL_PLAINTEXT listeners that accept the PLAIN mechanism, which sends
// passwords in clear text.
func saslPlainCleartext(in *Input, add func(Finding)) {
	cfg := brokerSettings(in)
	var ids []int32
	var evidence []Evidence
	for _, id := range cfg.ids() {
		c := cfg[id]
		var names []string
		for _, l := range clientListeners(c) {
			if l.protocol != kafka.ProtocolSASLPlaintext {
				continue
			}
			mechanisms := c["sasl.enabled.mechanisms"].Value
			if e, ok := c["listener.name."+strings.ToLower(l.name)+".sasl.enabled.mechanisms"]; ok && e.Value != "" {
				mechanisms = e.Value
			}
			if slices.ContainsFunc(splitList(mechanisms), func(m string) bool { return strings.EqualFold(m, "PLAIN") }) {
				names = append(names, l.name)
			}
		}
		if len(names) > 0 {
			ids = append(ids, id)
			evidence = append(evidence, Evidence{fmt.Sprintf("broker %d", id), strings.Join(names, ", ")})
		}
	}
	if len(ids) == 0 {
		return
	}
	add(Finding{Code: "listener-sasl-plain-cleartext", Severity: SeverityWarning, Object: clusterObject(in),
		Title: "SASL PLAIN without TLS",
		Explanation: fmt.Sprintf("%s %s the SASL mechanism PLAIN on SASL_PLAINTEXT listeners: clients send their "+
			"passwords in clear text, and anyone on the network path can read them.", capitalize(brokerList(ids)),
			plural(len(ids), "accepts", "accept")),
		Evidence: evidence,
		Recommendation: "Offer PLAIN only on SASL_SSL listeners, or use SCRAM, which does not send the password; then " +
			"remove PLAIN from sasl.enabled.mechanisms of the SASL_PLAINTEXT listeners."})
}

// internalTopicSettings finds the broker settings that create the internal topics with too few
// replicas or too low a minimum of in-sync replicas.
func internalTopicSettings(in *Input, add func(Finding)) {
	s := in.View.Snapshot
	if s == nil || len(s.Brokers) < targetReplicas {
		return
	}
	cfg := brokerSettings(in)
	var evidence []Evidence
	for _, setting := range internalSettings {
		low := map[string][]int32{}
		for _, id := range cfg.ids() {
			e, ok := cfg[id][setting.name]
			if !ok {
				continue
			}
			if n, err := strconv.Atoi(e.Value); err == nil && n < setting.least {
				low[e.Value] = append(low[e.Value], id)
			}
		}
		if len(low) > 0 {
			evidence = append(evidence, Evidence{setting.name, valuesByBroker(low)})
		}
	}
	if len(evidence) == 0 {
		return
	}
	add(Finding{Code: "internal-topic-settings", Severity: SeverityWarning, Object: clusterObject(in),
		Title: "Broker settings for internal topics too low",
		Explanation: fmt.Sprintf("Kafka creates __consumer_offsets with offsets.topic.replication.factor replicas, and "+
			"__transaction_state with transaction.state.log.replication.factor replicas and min.insync.replicas "+
			"transaction.state.log.min.isr. On a cluster with %d brokers, fewer than 3 replicas let one or two broker "+
			"failures stop consumer groups or transactions, and a minimum below 2 lets one broker failure lose "+
			"transaction state.", len(s.Brokers)),
		Evidence: evidence,
		Recommendation: "Set offsets.topic.replication.factor=3, transaction.state.log.replication.factor=3 and " +
			"transaction.state.log.min.isr=2 in server.properties and restart the brokers one at a time. Topics that " +
			"exist keep their replication factor: raise it with the fixes of internal-topic-rf-low."})
}
