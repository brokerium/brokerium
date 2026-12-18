// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package configuration

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"github.com/brokerium/brokerium/internal/agentcfg"
	"github.com/brokerium/brokerium/internal/kafkaconfig"
	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/store"
)

// Desired is the desired configuration of a cluster as the API shows and takes it.
type Desired struct {
	// Cluster holds values of broker keys for the whole cluster.
	Cluster map[string]string `json:"cluster"`
	// Brokers holds values of dynamic keys for single brokers, by node id.
	Brokers map[int32]map[string]string `json:"brokers"`
	// BrokerHeap is the heap of brokers and combined nodes, ControllerHeap the one of controllers,
	// such as "-Xms1g -Xmx1g"; empty for the default.
	BrokerHeap     string `json:"brokerHeap"`
	ControllerHeap string `json:"controllerHeap"`
	// Logging limits the rolled files of the Kafka application logs of the nodes; nil for the
	// defaults, 7 days and 100 files of each log.
	Logging *store.LogLimits `json:"logging"`
}

// Problem is a value of a configuration that cannot be applied. Broker is set for a value of one
// broker; the heap has the key brokerHeap or controllerHeap.
type Problem struct {
	Key     string `json:"key"`
	Broker  *int32 `json:"broker,omitempty"`
	Message string `json:"message"`
}

// InvalidError lists the problems of a configuration.
type InvalidError struct {
	Problems []Problem
}

func (e *InvalidError) Error() string {
	parts := make([]string, 0, len(e.Problems))
	for _, p := range e.Problems {
		parts = append(parts, p.Message)
	}
	return fmt.Sprintf("the configuration has %d problem(s): %s", len(e.Problems), strings.Join(parts, "; "))
}

// Code is the code of the error in answers of the API.
func (e *InvalidError) Code() string { return "invalid_configuration" }

// ProblemList returns the problems for answers of the API, which list them next to the error.
func (e *InvalidError) ProblemList() any { return e.Problems }

// checker validates a desired configuration against the catalog of the release of a cluster.
type checker struct {
	catalog *kafkaconfig.Catalog
	// static is why static keys and the heap cannot change on the cluster; nil when they can.
	static error
	// brokers are the registered brokers.
	brokers map[int32]bool
	// defaults are the values Brokerium renders when the configuration sets none.
	defaults map[string]nodes.Default
	// heaps are the heap options the cluster settings name now: brokers and controllers.
	heaps [2]string
	// logging are the stored limits of the Kafka logs.
	logging *store.LogLimits
	// stored is the stored configuration, whose values a takeover may have kept although the
	// configuration cannot set them (ADR 0028).
	stored *store.KafkaConfiguration
}

// kept reports whether a value is stored unchanged for the cluster, or for node id when it is not
// nil. Values that a takeover kept from the operator's server.properties stay until they change,
// also where the configuration cannot set them: unknown keys, static keys of single nodes and the
// values of controllers.
func (k checker) kept(id *int32, name, value string) bool {
	if k.stored == nil {
		return false
	}
	values := k.stored.Cluster
	if id != nil {
		values = k.stored.Brokers[*id]
	}
	v, ok := values[name]
	return ok && v == value
}

// dynamicAlternatives are the dynamic keys that do what a static one does.
var dynamicAlternatives = map[string]string{
	"log.retention.hours":   "log.retention.ms",
	"log.retention.minutes": "log.retention.ms",
	"log.roll.hours":        "log.roll.ms",
	"log.roll.jitter.hours": "log.roll.jitter.ms",
}

// check returns the configuration with its values in the form Kafka reports them, or the problems
// of its values.
func (k checker) check(d Desired) (Desired, []Problem) {
	out := Desired{Cluster: map[string]string{}, Brokers: map[int32]map[string]string{}}
	var problems []Problem
	for _, name := range slices.Sorted(maps.Keys(d.Cluster)) {
		key, value, err := k.value(name, d.Cluster[name])
		switch {
		case err != nil:
		case key.ReadOnly && k.static != nil:
			err = fmt.Errorf("%s is static, so it changes only in server.properties: %w", name, k.static)
			if alt, ok := dynamicAlternatives[name]; ok {
				err = fmt.Errorf("%w; set %s instead, which changes at runtime", err, alt)
			}
		case key.UpdateMode == kafkaconfig.PerBroker:
			err = fmt.Errorf("%s changes only for single brokers; set it per broker", name)
		}
		if err != nil && k.kept(nil, name, d.Cluster[name]) {
			value, err = d.Cluster[name], nil
		}
		if err != nil {
			problems = append(problems, Problem{Key: name, Message: err.Error()})
			continue
		}
		out.Cluster[name] = value
	}
	for _, id := range slices.Sorted(maps.Keys(d.Brokers)) {
		if !k.brokers[id] && slices.ContainsFunc(slices.Collect(maps.Keys(d.Brokers[id])), func(name string) bool {
			return !k.kept(&id, name, d.Brokers[id][name])
		}) {
			problems = append(problems, Problem{Key: "", Broker: &id, Message: fmt.Sprintf("broker %d is not registered in the cluster", id)})
			continue
		}
		for _, name := range slices.Sorted(maps.Keys(d.Brokers[id])) {
			key, value, err := k.value(name, d.Brokers[id][name])
			if err == nil && key.ReadOnly {
				err = fmt.Errorf("%s is static and applies to every node through server.properties; set it for the whole cluster", name)
			}
			if err != nil && k.kept(&id, name, d.Brokers[id][name]) {
				value, err = d.Brokers[id][name], nil
			}
			if err != nil {
				problems = append(problems, Problem{Key: name, Broker: &id, Message: fmt.Sprintf("broker %d: %v", id, err)})
				continue
			}
			if out.Brokers[id] == nil {
				out.Brokers[id] = map[string]string{}
			}
			out.Brokers[id][name] = value
		}
	}
	problems = append(problems, k.counts(out.Cluster)...)
	var err error
	if out.BrokerHeap, err = k.heap(d.BrokerHeap, k.heaps[0]); err != nil {
		problems = append(problems, Problem{Key: "brokerHeap", Message: "the heap of the brokers: " + err.Error()})
	}
	if out.ControllerHeap, err = k.heap(d.ControllerHeap, k.heaps[1]); err != nil {
		problems = append(problems, Problem{Key: "controllerHeap", Message: "the heap of the controllers: " + err.Error()})
	}
	if out.Logging, err = k.logLimits(d.Logging); err != nil {
		problems = append(problems, Problem{Key: "logging", Message: "the limits of the Kafka logs: " + err.Error()})
	}
	return out, problems
}

// logLimits checks the limits of the Kafka logs; the defaults become nil.
func (k checker) logLimits(l *store.LogLimits) (*store.LogLimits, error) {
	if l == nil || *l == nodes.DefaultLogLimits() {
		l = nil
	} else if err := agentcfg.ValidateLogging(l.MaxAgeDays, l.MaxFiles); err != nil {
		return nil, err
	}
	if k.static != nil && nodes.LogLimits(&store.KafkaConfiguration{Logging: l}) != nodes.LogLimits(&store.KafkaConfiguration{Logging: k.logging}) {
		return nil, fmt.Errorf("the agents of the nodes write them: %w", k.static)
	}
	if l == nil {
		return nil, nil
	}
	cp := *l
	return &cp, nil
}

// heap checks heap options against the options the settings name now, which it keeps when both
// set the same sizes.
func (k checker) heap(heap, current string) (string, error) {
	value, err := normalHeap(heap)
	switch {
	case err != nil:
		return "", err
	case sameHeap(value, current):
		return current, nil
	case k.static != nil:
		return value, fmt.Errorf("it is set in the environment of the nodes: %w", k.static)
	}
	return value, nil
}

// value checks one value of a key and returns it in the form Kafka reports it.
func (k checker) value(name, raw string) (kafkaconfig.Key, string, error) {
	key, ok := k.catalog.Key(kafkaconfig.Broker, name)
	if !ok {
		if _, topic := k.catalog.Key(kafkaconfig.Topic, name); topic {
			return key, "", fmt.Errorf("%s is a key of topics; the configuration of the cluster takes the broker keys that topics inherit", name)
		}
		return key, "", fmt.Errorf("%s is not a broker key of Kafka %s", name, k.catalog.Line)
	}
	if from, owned := nodes.Owned(name); owned {
		return key, "", fmt.Errorf("%s is set by Brokerium from %s; it is not part of the configuration", name, from)
	}
	if key.Sensitive || key.Type == "password" {
		return key, "", fmt.Errorf("%s holds a secret, which the configuration does not keep", name)
	}
	value, err := normalize(key, raw)
	if err != nil {
		return key, "", fmt.Errorf("%s: %w", name, err)
	}
	if err := ranges(name, key, value); err != nil {
		return key, "", fmt.Errorf("%s: %w", name, err)
	}
	return key, value, nil
}

var classRe = regexp.MustCompile(`^[A-Za-z_$][A-Za-z0-9_$]*(\.[A-Za-z_$][A-Za-z0-9_$]*)*$`)

// normalize checks a value against the type of its key and returns it in the form Kafka reports
// it: trimmed, with lowercase booleans, plain numbers and lists without spaces.
func normalize(key kafkaconfig.Key, raw string) (string, error) {
	v := strings.TrimSpace(raw)
	switch {
	case strings.IndexFunc(v, unicode.IsControl) >= 0:
		return "", errors.New("control characters are not allowed")
	case strings.Contains(v, `\`):
		return "", errors.New(`server.properties reads \ as an escape, so values cannot contain it`)
	}
	switch key.Type {
	case "boolean":
		if b := strings.ToLower(v); b == "true" || b == "false" {
			return b, nil
		}
		return "", errors.New("must be true or false")
	case "short":
		return integer(v, 16)
	case "int":
		return integer(v, 32)
	case "long":
		return integer(v, 64)
	case "double":
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
			return "", errors.New("must be a number such as 0.5")
		}
		return javaDouble(f), nil
	case "list":
		if v == "" {
			return "", nil
		}
		items := strings.Split(v, ",")
		for i, item := range items {
			if items[i] = strings.TrimSpace(item); items[i] == "" {
				return "", errors.New("the list has an empty item")
			}
		}
		return strings.Join(items, ","), nil
	case "class":
		if v != "" && !classRe.MatchString(v) {
			return "", errors.New("must be the name of a Java class such as org.example.Policy")
		}
	}
	return v, nil
}

// javaDouble writes a number as Double.toString of Java, the form in which Kafka reports doubles:
// 0.5, 1.0, 1.048576E8.
func javaDouble(f float64) string {
	if abs := math.Abs(f); abs == 0 || (abs >= 1e-3 && abs < 1e7) {
		s := strconv.FormatFloat(f, 'f', -1, 64)
		if !strings.Contains(s, ".") {
			s += ".0"
		}
		return s
	}
	mantissa, exp, _ := strings.Cut(strconv.FormatFloat(f, 'E', -1, 64), "E")
	if !strings.Contains(mantissa, ".") {
		mantissa += ".0"
	}
	e, _ := strconv.Atoi(exp)
	return mantissa + "E" + strconv.Itoa(e)
}

func integer(v string, bits int) (string, error) {
	n, err := strconv.ParseInt(v, 10, bits)
	if err != nil {
		return "", fmt.Errorf("must be a whole number from %d to %d", int64(-1)<<(bits-1), int64(1)<<(bits-1)-1)
	}
	return strconv.FormatInt(n, 10), nil
}

// atLeastOne are counts of partitions, replicas and threads that Kafka needs to be positive.
var atLeastOne = []string{"num.partitions", "default.replication.factor", "min.insync.replicas", "num.io.threads",
	"num.network.threads", "num.replica.fetchers", "num.recovery.threads.per.data.dir", "background.threads",
	"queued.max.requests"}

// ranges checks the ranges Brokerium knows beyond the type: counts that must be positive and
// ratios between 0 and 1.
func ranges(name string, key kafkaconfig.Key, value string) error {
	positive := slices.Contains(atLeastOne, name) || strings.HasSuffix(name, ".replication.factor") ||
		strings.HasSuffix(name, ".min.isr") || strings.HasSuffix(name, ".num.partitions")
	switch {
	case positive && isInteger(key.Type):
		if n, _ := strconv.ParseInt(value, 10, 64); n < 1 {
			return errors.New("must be at least 1")
		}
	case strings.HasSuffix(name, ".ratio") && key.Type == "double":
		if f, _ := strconv.ParseFloat(value, 64); f < 0 || f > 1 {
			return errors.New("must be from 0 to 1")
		}
	}
	return nil
}

func isInteger(typ string) bool { return typ == "short" || typ == "int" || typ == "long" }

// replicationPairs are the replication factors of new and internal topics with their minimum of
// in-sync replicas.
var replicationPairs = [][2]string{
	{"default.replication.factor", "min.insync.replicas"},
	{"offsets.topic.replication.factor", ""},
	{"transaction.state.log.replication.factor", "transaction.state.log.min.isr"},
	{"share.coordinator.state.topic.replication.factor", "share.coordinator.state.topic.min.isr"},
}

// counts checks the replication factors against the number of brokers and the minimum of in-sync
// replicas against the replication factor, with the values the cluster gets: the configured ones,
// else the defaults of Brokerium, else those of Kafka.
func (k checker) counts(values map[string]string) []Problem {
	effective := func(name string) (int64, bool) {
		v, ok := values[name]
		if !ok {
			if d, isDefault := k.defaults[name]; isDefault {
				v, ok = d.Value, true
			} else if key, known := k.catalog.Key(kafkaconfig.Broker, name); known && key.Default != nil {
				v, ok = *key.Default, true
			}
		}
		n, err := strconv.ParseInt(v, 10, 64)
		return n, ok && err == nil
	}
	var problems []Problem
	for _, pair := range replicationPairs {
		rf, known := effective(pair[0])
		_, set := values[pair[0]]
		if set && len(k.brokers) > 0 && rf > int64(len(k.brokers)) {
			problems = append(problems, Problem{Key: pair[0], Message: fmt.Sprintf("%s: %d is more than the %d broker(s) of the cluster",
				pair[0], rf, len(k.brokers))})
		}
		if pair[1] == "" || !known {
			continue
		}
		minISR, ok := effective(pair[1])
		_, minSet := values[pair[1]]
		if ok && (set || minSet) && minISR > rf {
			name := pair[0]
			if minSet {
				name = pair[1]
			}
			problems = append(problems, Problem{Key: name, Message: fmt.Sprintf(
				"%s %d is more than %s %d, so producers with acks=all could not write to the topics", pair[1], minISR, pair[0], rf)})
		}
	}
	return problems
}

// minHeap is the smallest -Xmx the configuration takes.
const minHeap = 256 << 20

// normalHeap checks heap options: -Xms and -Xmx once each, the initial heap no larger than the
// maximum and a maximum of at least 256 MiB. Empty options stand for the default.
func normalHeap(heap string) (string, error) {
	heap = strings.Join(strings.Fields(heap), " ")
	if heap == "" {
		return "", nil
	}
	if err := agentcfg.ValidateHeap(heap); err != nil {
		return "", err
	}
	sizes := map[string]int64{}
	for _, opt := range strings.Fields(heap) {
		if _, twice := sizes[opt[:4]]; twice {
			return "", fmt.Errorf("%s appears twice", opt[:4])
		}
		sizes[opt[:4]] = heapBytes(opt[4:])
	}
	xms, hasXms := sizes["-Xms"]
	xmx, hasXmx := sizes["-Xmx"]
	switch {
	case !hasXms || !hasXmx:
		return "", errors.New("set both -Xms and -Xmx, for example -Xms1g -Xmx1g")
	case xms > xmx:
		return "", errors.New("-Xms is larger than -Xmx")
	case xmx < minHeap:
		return "", errors.New("-Xmx must be at least 256m")
	}
	return heap, nil
}

// sameHeap reports whether two heap options set the same sizes, in any order: Brokerium writes
// -Xmx first, the dashboard -Xms.
func sameHeap(a, b string) bool {
	return heapSizes(a) == heapSizes(b)
}

// heapSizes are the -Xms and -Xmx of heap options in bytes, -1 for an option they do not set.
func heapSizes(heap string) [2]int64 {
	sizes := [2]int64{-1, -1}
	for _, opt := range strings.Fields(heap) {
		switch {
		case len(opt) <= 4:
		case strings.HasPrefix(opt, "-Xms"):
			sizes[0] = heapBytes(opt[4:])
		case strings.HasPrefix(opt, "-Xmx"):
			sizes[1] = heapBytes(opt[4:])
		}
	}
	return sizes
}

// heapBytes reads a size of a heap option such as 512m; agentcfg.ValidateHeap checked its form.
func heapBytes(size string) int64 {
	unit := int64(1)
	switch strings.ToLower(size[len(size)-1:]) {
	case "k":
		unit = 1 << 10
	case "m":
		unit = 1 << 20
	case "g":
		unit = 1 << 30
	}
	n, _ := strconv.ParseInt(strings.TrimRight(size, "kKmMgG"), 10, 64)
	if n > math.MaxInt64/unit {
		return math.MaxInt64
	}
	return n * unit
}
