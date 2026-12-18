// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package problems

import (
	"encoding/json"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/brokerium/brokerium/internal/kafkacompat"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// Thresholds of the host rules, documented in docs/guide/problems.md.
const (
	// hostFactsMaxAge is how old host facts may be for the rules to read them.
	hostFactsMaxAge = time.Hour
	// A log directory grows fast when the files it gained between consecutive host facts amount
	// to logGrowthPerDay a day, measured over at least logGrowthSpan of the last logGrowthWindow;
	// gaps longer than maxFactsGap between two facts do not count.
	logGrowthPerDay = 1 << 30
	logGrowthWindow = time.Hour
	logGrowthSpan   = 50 * time.Minute
	maxFactsGap     = 15 * time.Minute
	// mapsPerSegment are the memory maps of a log segment: its offset index and its time index.
	mapsPerSegment = 2
	// The estimated maps of the segments warn above mapCountWarn of vm.max_map_count.
	mapCountWarn = 0.8
	// defaultSegmentBytes is the default of segment.bytes.
	defaultSegmentBytes = 1 << 30
	// maxSwappiness is the highest vm.swappiness of a host with swap that passes.
	maxSwappiness = 1
)

// oldKernel is the oldest kernel line that passes: 4.18, the kernel of Red Hat Enterprise Linux 8,
// the oldest line of the Linux distributions that still have standard support.
var oldKernel = [2]int{4, 18}

// HostSample is the size of the Kafka log directory of a node when the agent read its host facts.
type HostSample struct {
	At          time.Time
	LogDirBytes int64
	LogDirFiles int64
}

// hostFacts are the host facts of a node as the server keeps them (agentgw.HostFactsJSON):
// kernel settings are -1 and process limits 0 when the agent could not read them.
type hostFacts struct {
	CollectedMs          int64    `json:"collectedMs"`
	OS                   string   `json:"os"`
	Kernel               string   `json:"kernel"`
	SwapBytes            int64    `json:"swapBytes"`
	TransparentHugepages string   `json:"transparentHugepages"`
	NetCoreRmemMax       int64    `json:"netCoreRmemMax"`
	NetCoreWmemMax       int64    `json:"netCoreWmemMax"`
	VMMaxMapCount        int64    `json:"vmMaxMapCount"`
	VMSwappiness         int64    `json:"vmSwappiness"`
	KafkaUnitEnabled     string   `json:"kafkaUnitEnabled"`
	KafkaJars            []string `json:"kafkaJars"`
	LogDirBytes          int64    `json:"logDirBytes"`
	LogDirFiles          int64    `json:"logDirFiles"`
}

// parseFacts reads the host facts of a node; false when it has none.
func parseFacts(raw json.RawMessage) (hostFacts, bool) {
	f := hostFacts{NetCoreRmemMax: -1, NetCoreWmemMax: -1, VMMaxMapCount: -1, VMSwappiness: -1}
	if len(raw) == 0 || json.Unmarshal(raw, &f) != nil || f.CollectedMs <= 0 {
		return hostFacts{}, false
	}
	return f, true
}

// hostStatus is what the host rules read from the status of an agent.
type hostStatus struct {
	Running       bool   `json:"running"`
	ActiveVersion string `json:"activeVersion"`
	JavaVersion   string `json:"javaVersion"`
	Adopted       bool   `json:"adopted"`
	KafkaProcess  *struct {
		Version       string `json:"version"`
		MixedVersions bool   `json:"mixedVersions"`
	} `json:"kafkaProcess"`
	Paths *struct {
		LogDir string `json:"logDir"`
	} `json:"paths"`
}

// kafkaVersion is the release the node runs: the one of its Kafka process, else the active one.
func (st hostStatus) kafkaVersion() string {
	if st.KafkaProcess != nil && st.KafkaProcess.Version != "" {
		return st.KafkaProcess.Version
	}
	return st.ActiveVersion
}

// host is an agent node of the cluster with recent host facts.
type host struct {
	node   *store.Node
	facts  hostFacts
	status hostStatus
}

func (h host) object() Object { return Object{Kind: ObjectNode, ID: h.node.ID, Name: h.node.Name} }

// kafkaNode names the Kafka node of the host for explanations: "node kafka-1 (broker 101)".
func (h host) kafkaNode() string {
	if h.node.KafkaNodeID == nil || h.node.Role == "" {
		return "node " + h.node.Name
	}
	return fmt.Sprintf("node %s (%s %d)", h.node.Name, h.node.Role, *h.node.KafkaNodeID)
}

// broker is the Kafka node id of a host that runs a broker.
func (h host) broker() (int32, bool) {
	if h.node.KafkaNodeID == nil || (h.node.Role != "broker" && h.node.Role != "combined") {
		return 0, false
	}
	return *h.node.KafkaNodeID, true
}

// hosts returns the agent nodes of the cluster whose host facts are at most hostFactsMaxAge old.
// Agents before 0.5.0 report none, so the host rules skip their nodes.
func hosts(in *Input) []host {
	var out []host
	for _, n := range in.Nodes {
		if n.ClusterID == nil || *n.ClusterID != in.View.Cluster.ID {
			continue
		}
		f, ok := parseFacts(n.HostFacts)
		if !ok || in.Now.Sub(time.UnixMilli(f.CollectedMs)) > hostFactsMaxAge {
			continue
		}
		var st hostStatus
		_ = json.Unmarshal(n.Status, &st)
		out = append(out, host{node: n, facts: f, status: st})
	}
	return out
}

var jarRe = regexp.MustCompile(`^(kafka[A-Za-z0-9_.-]*?)-(\d+\.\d+\.\d+)(?:-[A-Za-z0-9.]+)?\.jar$`)

// hostKafkaJarsMixed finds Kafka installations whose libs hold jars of several Kafka releases.
func hostKafkaJarsMixed(in *Input, add func(Finding)) {
	for _, h := range hosts(in) {
		byVersion := map[string][]string{}
		releases := map[string][]string{}
		for _, jar := range h.facts.KafkaJars {
			m := jarRe.FindStringSubmatch(jar)
			if m == nil {
				continue
			}
			byVersion[m[2]] = append(byVersion[m[2]], jar)
			releases[m[1]] = append(releases[m[1]], m[2])
		}
		if len(byVersion) < 2 {
			continue
		}
		versions := slices.SortedFunc(maps.Keys(byVersion), compareVersions)
		var evidence []Evidence
		for _, v := range versions {
			evidence = append(evidence, Evidence{"jars of " + v, strings.Join(byVersion[v], ", ")})
		}
		var twice []string
		for _, name := range slices.Sorted(maps.Keys(releases)) {
			if len(releases[name]) > 1 {
				twice = append(twice, name)
			}
		}
		example := ""
		if len(twice) > 0 {
			example = fmt.Sprintf(" %s %s there in more than one release.", kafkacompat.List(twice), plural(len(twice), "is", "are"))
		}
		if p := h.status.KafkaProcess; p != nil && p.MixedVersions {
			evidence = append(evidence, Evidence{"classpath of the running process", "mixes Kafka releases"})
		}
		add(Finding{Code: "host-kafka-jars-mixed", Severity: SeverityWarning, Object: h.object(),
			Title: "Kafka jars of several releases in libs",
			Explanation: fmt.Sprintf("The libs directory of the Kafka installation of %s has jars of Kafka %s.%s Kafka puts every jar "+
				"of libs on its classpath, so classes of the releases mix, which fails at runtime with errors such as NoSuchMethodError.",
				h.kafkaNode(), kafkacompat.List(versions), example),
			Evidence: evidence,
			Recommendation: "Delete the jars of the other releases from libs, or install the release again into an empty directory: " +
				"upgrades with Brokerium install every release into a directory of its own."})
	}
}

// compareVersions orders Kafka releases such as 3.9.1 and 4.0.0.
func compareVersions(a, b string) int {
	va, okA := kafkacompat.ParseVersion(a)
	vb, okB := kafkacompat.ParseVersion(b)
	if !okA || !okB {
		return strings.Compare(a, b)
	}
	return va.Compare(vb)
}

// socketBuffers are the socket buffers of brokers with the kernel limit that caps them.
var socketBuffers = []struct {
	key, limit string
	of         func(hostFacts) int64
}{
	{"socket.send.buffer.bytes", "net.core.wmem_max", func(f hostFacts) int64 { return f.NetCoreWmemMax }},
	{"socket.receive.buffer.bytes", "net.core.rmem_max", func(f hostFacts) int64 { return f.NetCoreRmemMax }},
	{"replica.socket.receive.buffer.bytes", "net.core.rmem_max", func(f hostFacts) int64 { return f.NetCoreRmemMax }},
}

// hostSocketBuffersCapped finds brokers whose socket buffers exceed what the kernel of their host
// allows: Linux caps them silently.
func hostSocketBuffersCapped(in *Input, add func(Finding)) {
	configs := brokerSettings(in)
	for _, h := range hosts(in) {
		id, ok := h.broker()
		if !ok || configs[id] == nil {
			continue
		}
		var capped, keys []string
		var evidence []Evidence
		for _, b := range socketBuffers {
			limit := b.of(h.facts)
			value, err := strconv.ParseInt(configs[id][b.key].Value, 10, 64)
			if err != nil || value <= 0 || limit <= 0 || value <= limit {
				continue
			}
			capped = append(capped, fmt.Sprintf("%s is %d but %s is %d", b.key, value, b.limit, limit))
			keys = append(keys, b.key)
			evidence = append(evidence, Evidence{b.key, strconv.FormatInt(value, 10)}, Evidence{b.limit, strconv.FormatInt(limit, 10)})
		}
		if len(capped) == 0 {
			continue
		}
		add(Finding{Code: "host-socket-buffers-capped", Severity: SeverityWarning, Object: h.object(),
			Title: "Socket buffers above the limits of the kernel",
			Explanation: fmt.Sprintf("On %s %s. The kernel caps the socket buffers of Kafka at its limits, so %s %s no effect "+
				"beyond them and the connections get smaller buffers than configured.", h.kafkaNode(), kafkacompat.List(capped),
				kafkacompat.List(keys), plural(len(keys), "has", "have")),
			Evidence: evidence,
			Recommendation: "Raise net.core.wmem_max and net.core.rmem_max on the host to at least the buffers of Kafka " +
				"(sysctl -w, and a file in /etc/sysctl.d to keep them after a reboot); new connections get the larger buffers. " +
				"Or lower the buffers of Kafka to the limits of the kernel."})
	}
}

// logGrowth sums what the log directory gained between consecutive samples of the last
// logGrowthWindow, and the time those samples cover.
func logGrowth(samples []HostSample) (gained int64, span time.Duration) {
	if len(samples) == 0 {
		return 0, 0
	}
	from := samples[len(samples)-1].At.Add(-logGrowthWindow)
	for i := 1; i < len(samples); i++ {
		prev, cur := samples[i-1], samples[i]
		gap := cur.At.Sub(prev.At)
		if prev.At.Before(from) || gap <= 0 || gap > maxFactsGap {
			continue
		}
		span += gap
		if d := cur.LogDirBytes - prev.LogDirBytes; d > 0 {
			gained += d
		}
	}
	return gained, span
}

// hostLogDirGrowing finds Kafka log directories that grow fast between consecutive host facts.
func hostLogDirGrowing(in *Input, add func(Finding)) {
	for _, h := range hosts(in) {
		if h.facts.LogDirFiles <= 0 {
			continue
		}
		gained, span := logGrowth(in.HostSamples[h.node.ID])
		if span < logGrowthSpan {
			continue
		}
		perDay := float64(gained) * float64(24*time.Hour) / float64(span)
		if perDay < logGrowthPerDay {
			continue
		}
		dir := "The log directory of Kafka"
		if h.status.Paths != nil && h.status.Paths.LogDir != "" {
			dir += " " + h.status.Paths.LogDir
		}
		minutes := int(span.Round(time.Minute) / time.Minute)
		add(Finding{Code: "host-log-dir-growing", Severity: SeverityWarning, Object: h.object(),
			Title: "Kafka log files growing fast",
			Explanation: fmt.Sprintf("%s on %s gained %s in %d minutes, %s a day at this rate; it holds %s in %d files. Unless "+
				"something stops it, the logs fill the file system of the directory, and Kafka stops when it cannot write them.",
				dir, h.kafkaNode(), ops.HumanBytes(gained), minutes, ops.HumanBytes(int64(perDay)), ops.HumanBytes(h.facts.LogDirBytes), h.facts.LogDirFiles),
			Evidence: []Evidence{{"gained", ops.HumanBytes(gained)}, {"measured over", fmt.Sprintf("%d minutes", minutes)},
				{"rate", ops.HumanBytes(int64(perDay)) + " a day"}, {"log directory", ops.HumanBytes(h.facts.LogDirBytes)},
				{"files", strconv.FormatInt(h.facts.LogDirFiles, 10)}},
			Recommendation: "Find the log that grows, usually server.log or controller.log: a logger at DEBUG or TRACE, or an error " +
				"repeated in a loop. Lower the level or fix the cause, and keep fewer rolled files with the log limits of the " +
				"Configuration tab."})
	}
}

// hostJavaOld finds nodes whose Java runtime is older than the Kafka line they run supports.
func hostJavaOld(in *Input, add func(Finding)) {
	for _, h := range hosts(in) {
		java := kafkacompat.JavaFeature(h.status.JavaVersion)
		v, ok := kafkacompat.ParseVersion(h.status.kafkaVersion())
		if java == 0 || !ok {
			continue
		}
		line, err := kafkacompat.LineFor(v)
		if err != nil || line.Runs(java) {
			continue
		}
		add(Finding{Code: "host-java-old", Severity: SeverityWarning, Object: h.object(),
			Title: "Java older than the Kafka release supports",
			Explanation: fmt.Sprintf("%s runs Kafka %s on Java %s. Brokers and controllers of Kafka %s need Java %d or later; the "+
				"documentation of the release supports Java %s. Older runtimes are deprecated or untested, and the next Kafka release "+
				"may not start on them.", capitalize(h.kafkaNode()), v, h.status.JavaVersion, line, line.MinJava, line.JavaList()),
			Evidence:       []Evidence{{"Java", h.status.JavaVersion}, {"Kafka", v.String()}, {"oldest Java of the release", strconv.Itoa(line.MinJava)}},
			Recommendation: fmt.Sprintf("Install Java %s on the host and restart Kafka on it, one node at a time.", line.JavaList())})
	}
}

var kernelRe = regexp.MustCompile(`^(\d+)\.(\d+)`)

// hostKernelOld finds hosts with a kernel older than oldKernel.
func hostKernelOld(in *Input, add func(Finding)) {
	for _, h := range hosts(in) {
		m := kernelRe.FindStringSubmatch(h.facts.Kernel)
		if m == nil {
			continue
		}
		major, _ := strconv.Atoi(m[1])
		minor, _ := strconv.Atoi(m[2])
		if major > oldKernel[0] || (major == oldKernel[0] && minor >= oldKernel[1]) {
			continue
		}
		system := ""
		if h.facts.OS != "" {
			system = " (" + h.facts.OS + ")"
		}
		add(Finding{Code: "host-kernel-old", Severity: SeverityInfo, Object: h.object(), Title: "Old Linux kernel",
			Explanation: fmt.Sprintf("The host of %s runs Linux %s%s, older than %d.%d, the kernel of the oldest Linux distributions "+
				"that still have standard support. Old kernels miss fixes of the page cache, the network and the file systems that "+
				"Kafka relies on.", h.kafkaNode(), h.facts.Kernel, system, oldKernel[0], oldKernel[1]),
			Evidence:       []Evidence{{"kernel", h.facts.Kernel}, {"operating system", h.facts.OS}},
			Recommendation: "Move the host to a supported release of its distribution, or to a newer kernel of it."})
	}
}

// hostAutostartOff finds nodes whose Kafka unit is not enabled while Kafka runs.
func hostAutostartOff(in *Input, add func(Finding)) {
	for _, h := range hosts(in) {
		state := h.facts.KafkaUnitEnabled
		if !h.status.Running || h.status.Adopted || state == "" || state == "enabled" {
			continue
		}
		add(Finding{Code: "host-autostart-off", Severity: SeverityWarning, Object: h.object(), Title: "Kafka does not start with the host",
			Explanation: fmt.Sprintf("Kafka runs on %s, but its unit brokerium-kafka.service is %s, so systemd does not start it when "+
				"the host boots. Kafka then comes back only once the agent starts it, and stays down while the agent cannot run.",
				h.kafkaNode(), state),
			Evidence: []Evidence{{"brokerium-kafka.service", state}},
			Recommendation: "Run the install command of the Nodes page on the host again: it allows the agent to enable the unit, " +
				"which the agent then does. Or enable it yourself with sudo systemctl enable brokerium-kafka.service."})
	}
}

// segmentMaps estimates the memory maps that the log segments of broker id need: two per segment,
// at least one segment per replica, the size of the replica divided by segment.bytes otherwise.
func segmentMaps(in *Input, id int32) (need, segments, replicas int64) {
	for _, t := range in.View.Snapshot.Topics {
		segmentBytes, err := strconv.ParseInt(t.Configs["segment.bytes"], 10, 64)
		if err != nil || segmentBytes <= 0 {
			segmentBytes = defaultSegmentBytes
		}
		for _, p := range t.Partitions {
			if !slices.Contains(p.Replicas, id) {
				continue
			}
			size, ok := p.ReplicaBytes[id]
			if !ok {
				size = p.SizeBytes
			}
			replicas++
			segments += max(1, int64(math.Ceil(float64(size)/float64(segmentBytes))))
		}
	}
	return segments * mapsPerSegment, segments, replicas
}

// hostMaxMapCountLow finds brokers whose host allows fewer memory maps than the indexes of their
// log segments need.
func hostMaxMapCountLow(in *Input, add func(Finding)) {
	if in.View.Snapshot == nil {
		return
	}
	for _, h := range hosts(in) {
		id, ok := h.broker()
		limit := h.facts.VMMaxMapCount
		if !ok || limit <= 0 {
			continue
		}
		need, segments, replicas := segmentMaps(in, id)
		if float64(need) < mapCountWarn*float64(limit) {
			continue
		}
		severity, state := SeverityWarning, fmt.Sprintf("more than %d%% of", int(mapCountWarn*100))
		if need >= limit {
			severity, state = SeverityCritical, "more than"
		}
		add(Finding{Code: "host-max-map-count-low", Severity: severity, Object: h.object(), Title: "vm.max_map_count too low for the log segments",
			Explanation: fmt.Sprintf("%s has %d replicas in about %d log segments, whose offset and time indexes need about %d memory "+
				"maps, %s the %d that vm.max_map_count allows. Once Kafka maps more, it fails with \"Map failed\" and stops.",
				capitalize(h.kafkaNode()), replicas, segments, need, state, limit),
			Evidence: []Evidence{{"vm.max_map_count", strconv.FormatInt(limit, 10)}, {"estimated maps", strconv.FormatInt(need, 10)},
				{"estimated segments", strconv.FormatInt(segments, 10)}, {"replicas", strconv.FormatInt(replicas, 10)}},
			Recommendation: "Raise vm.max_map_count on the host, for example to 262144 or to twice the estimate (sysctl -w, and a " +
				"file in /etc/sysctl.d to keep it after a reboot). Larger segments (segment.bytes) need fewer maps."})
	}
}

// hostSwap finds hosts with swap whose kernel swaps more than vm.swappiness 1.
func hostSwap(in *Input, add func(Finding)) {
	for _, h := range hosts(in) {
		if h.facts.SwapBytes <= 0 || h.facts.VMSwappiness <= maxSwappiness {
			continue
		}
		add(Finding{Code: "host-swap", Severity: SeverityWarning, Object: h.object(), Title: "Swap with a high vm.swappiness",
			Explanation: fmt.Sprintf("The host of %s has %s of swap and vm.swappiness %d: under memory pressure the kernel moves pages "+
				"of the Kafka heap to swap, garbage collections then take seconds, and the broker can lose its session with the "+
				"controllers.", h.kafkaNode(), ops.HumanBytes(h.facts.SwapBytes), h.facts.VMSwappiness),
			Evidence: []Evidence{{"swap", ops.HumanBytes(h.facts.SwapBytes)}, {"vm.swappiness", strconv.FormatInt(h.facts.VMSwappiness, 10)}},
			Recommendation: "Set vm.swappiness to 1 (sysctl -w vm.swappiness=1, and a file in /etc/sysctl.d to keep it after a " +
				"reboot), or turn swap off."})
	}
}

// hostTHPAlways finds hosts where transparent huge pages are always on.
func hostTHPAlways(in *Input, add func(Finding)) {
	for _, h := range hosts(in) {
		if h.facts.TransparentHugepages != "always" {
			continue
		}
		add(Finding{Code: "host-thp-always", Severity: SeverityInfo, Object: h.object(), Title: "Transparent huge pages always on",
			Explanation: fmt.Sprintf("On the host of %s transparent huge pages are always on: the kernel compacts memory in the "+
				"background to give the heap of Kafka huge pages, which stalls the JVM now and then.", h.kafkaNode()),
			Evidence: []Evidence{{"transparent_hugepage/enabled", "always"}},
			Recommendation: "Set transparent huge pages to madvise or never: write it to " +
				"/sys/kernel/mm/transparent_hugepage/enabled, and add transparent_hugepage=madvise to the kernel command line to " +
				"keep it after a reboot."})
	}
}
