// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

// Package kafkacompat holds what Brokerium knows about the Apache Kafka releases it upgrades
// clusters to (ADR 0029), as data with small functions: per release line the Java runtimes of
// brokers and controllers and the protocol and metadata versions, the upgrade paths between
// releases, the known defects that plans warn about, and the list of releases.
package kafkacompat

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// Version is a Kafka release such as 4.3.1.
type Version struct{ Major, Minor, Patch int }

// ParseVersion reads a release x.y.z.
func ParseVersion(s string) (Version, bool) {
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return Version{}, false
	}
	var n [3]int
	for i, p := range parts {
		v, err := strconv.Atoi(p)
		if err != nil || v < 0 || p != strconv.Itoa(v) {
			return Version{}, false
		}
		n[i] = v
	}
	return Version{n[0], n[1], n[2]}, true
}

func (v Version) String() string { return fmt.Sprintf("%d.%d.%d", v.Major, v.Minor, v.Patch) }

// MarshalText writes the release as x.y.z.
func (v Version) MarshalText() ([]byte, error) { return []byte(v.String()), nil }

// UnmarshalText reads a release x.y.z.
func (v *Version) UnmarshalText(text []byte) error {
	parsed, ok := ParseVersion(string(text))
	if !ok {
		return fmt.Errorf("%q is not a Kafka release x.y.z", text)
	}
	*v = parsed
	return nil
}

// Compare returns -1, 0 or +1 when v is older than, the same as or newer than o.
func (v Version) Compare(o Version) int {
	return cmp.Or(cmp.Compare(v.Major, o.Major), cmp.Compare(v.Minor, o.Minor), cmp.Compare(v.Patch, o.Patch))
}

// Less reports whether v is older than o.
func (v Version) Less(o Version) bool { return v.Compare(o) < 0 }

// SameLine reports whether v and o are releases of one line, such as 4.3.0 and 4.3.2.
func (v Version) SameLine(o Version) bool { return v.Major == o.Major && v.Minor == o.Minor }

// Line is a minor release line of Kafka, such as 4.3, with what its brokers and controllers need.
type Line struct {
	Major, Minor int
	// MinJava is the oldest Java feature release that brokers and controllers of the line run on.
	MinJava int
	// Java are the Java feature releases that the documentation of the line supports.
	Java []int
	// ZooKeeper is set for lines whose brokers can still run in ZooKeeper mode.
	ZooKeeper bool
	// InterBrokerProtocol is the newest inter.broker.protocol.version of ZooKeeper-based brokers
	// of the line; empty from 4.0, which removed ZooKeeper mode and the setting.
	InterBrokerProtocol string
	// MetadataVersion is the latest production metadata.version of the line, where
	// finalize-upgrade takes a cluster on it, and MetadataLevel its feature level.
	MetadataVersion string
	MetadataLevel   int16
	// MinMetadataLevel is the lowest metadata.version feature level that brokers of the line
	// start with.
	MinMetadataLevel int16
}

func (l Line) String() string { return fmt.Sprintf("%d.%d", l.Major, l.Minor) }

// Contains reports whether release v belongs to the line.
func (l Line) Contains(v Version) bool { return v.Major == l.Major && v.Minor == l.Minor }

// Runs reports whether brokers and controllers of the line run on Java feature release java.
func (l Line) Runs(java int) bool { return java >= l.MinJava }

// Supports reports whether the documentation of the line supports Java feature release java.
func (l Line) Supports(java int) bool { return slices.Contains(l.Java, java) }

// JavaList names the supported Java feature releases, such as "17, 21 and 25".
func (l Line) JavaList() string {
	names := make([]string, 0, len(l.Java))
	for _, j := range l.Java {
		names = append(names, strconv.Itoa(j))
	}
	return List(names)
}

// lines are the supported release lines, oldest first. The Java runtimes come from the Java
// version page of the documentation of each line (https://kafka.apache.org/<NN>/operations/java-version/),
// the metadata versions from MetadataVersion.java of the latest release of each line.
var lines = []Line{
	// The documentation of 3.x also names Java 8, deprecated since Kafka 3.0: Brokerium does not
	// upgrade brokers onto it.
	{Major: 3, Minor: 5, MinJava: 11, Java: []int{11, 17}, ZooKeeper: true, InterBrokerProtocol: "3.5-IV2",
		MetadataVersion: "3.5-IV2", MetadataLevel: 11, MinMetadataLevel: 1},
	{Major: 3, Minor: 6, MinJava: 11, Java: []int{11, 17}, ZooKeeper: true, InterBrokerProtocol: "3.6-IV2",
		MetadataVersion: "3.6-IV2", MetadataLevel: 14, MinMetadataLevel: 1},
	{Major: 3, Minor: 7, MinJava: 11, Java: []int{11, 17}, ZooKeeper: true, InterBrokerProtocol: "3.7-IV4",
		MetadataVersion: "3.7-IV4", MetadataLevel: 19, MinMetadataLevel: 1},
	{Major: 3, Minor: 8, MinJava: 11, Java: []int{11, 17}, ZooKeeper: true, InterBrokerProtocol: "3.8-IV0",
		MetadataVersion: "3.8-IV0", MetadataLevel: 20, MinMetadataLevel: 1},
	// "Java 8, 11, 17, and 21 are fully supported" from 3.9 on.
	{Major: 3, Minor: 9, MinJava: 11, Java: []int{11, 17, 21}, ZooKeeper: true, InterBrokerProtocol: "3.9-IV0",
		MetadataVersion: "3.9-IV0", MetadataLevel: 21, MinMetadataLevel: 1},
	// Kafka 4.x leaves Java 11 to clients and Streams, and its brokers start with metadata.version
	// 3.3-IV3 or later (MetadataVersion.MINIMUM_VERSION).
	{Major: 4, Minor: 0, MinJava: 17, Java: []int{17, 21}, MetadataVersion: "4.0-IV3", MetadataLevel: 25, MinMetadataLevel: 7},
	{Major: 4, Minor: 1, MinJava: 17, Java: []int{17, 21}, MetadataVersion: "4.1-IV1", MetadataLevel: 27, MinMetadataLevel: 7},
	{Major: 4, Minor: 2, MinJava: 17, Java: []int{17, 21, 25}, MetadataVersion: "4.2-IV1", MetadataLevel: 29, MinMetadataLevel: 7},
	{Major: 4, Minor: 3, MinJava: 17, Java: []int{17, 21, 25}, MetadataVersion: "4.3-IV0", MetadataLevel: 30, MinMetadataLevel: 7},
	{Major: 4, Minor: 4, MinJava: 17, Java: []int{17, 21, 25}, MetadataVersion: "4.4-IV2", MetadataLevel: 33, MinMetadataLevel: 7},
}

// Lines returns the supported release lines, oldest first.
func Lines() []Line { return slices.Clone(lines) }

// Oldest is the first release of the oldest supported line.
func Oldest() Version { return Version{lines[0].Major, lines[0].Minor, 0} }

// LineOf returns the line of release v when it is a supported line.
func LineOf(v Version) (Line, bool) {
	for _, l := range lines {
		if l.Contains(v) {
			return l, true
		}
	}
	return Line{}, false
}

// LineFor returns the line whose requirements apply to release v: its own line, or for a line
// newer than the table the newest line of the same major, since the minor releases of a major
// keep its requirements. Releases before the table and majors it does not know have none.
func LineFor(v Version) (Line, error) {
	if l, ok := LineOf(v); ok {
		return l, nil
	}
	if v.Less(Oldest()) {
		return Line{}, fmt.Errorf("%s is older than %s, the oldest Kafka release Brokerium supports", v, Oldest())
	}
	for _, l := range slices.Backward(lines) {
		if l.Major == v.Major {
			return l, nil
		}
	}
	return Line{}, fmt.Errorf("%s is a release of Kafka %d, which this version of Brokerium does not know: update Brokerium first", v, v.Major)
}

// Modes of clusters, as internal/kafka names them.
const (
	KRaft     = "kraft"
	ZooKeeper = "zookeeper"
	Migration = "migration"
)

// KRaftUpgradeFrom is the oldest release that KRaft clusters upgrade to Kafka 4.x from: "broker
// upgrades to 4.0.0 (and higher) require KRaft mode and the software and metadata versions must
// be at least 3.3.x" (upgrade notes of 4.0), the first line with production-ready KRaft.
var KRaftUpgradeFrom = Version{3, 3, 0}

// ZooKeeperBridge is the oldest release that ZooKeeper-based clusters migrate to KRaft from on
// their way to Kafka 4.x, with inter.broker.protocol.version 3.9 (ADR 0029).
var ZooKeeperBridge = Version{3, 9, 1}

// CheckPath returns why one rolling upgrade cannot take a cluster in mode from release from to
// release to, or nil when it can.
func CheckPath(mode string, from, to Version) error {
	if !from.Less(to) {
		return fmt.Errorf("%s is not newer than %s: Brokerium does not downgrade Kafka, choose a newer release", to, from)
	}
	switch mode {
	case KRaft:
		if to.Major >= 4 && from.Less(KRaftUpgradeFrom) {
			return fmt.Errorf("%s needs a KRaft cluster on %d.%d or later, not %s: upgrade to the latest 3.9 release first",
				to, KRaftUpgradeFrom.Major, KRaftUpgradeFrom.Minor, from)
		}
		return nil
	case ZooKeeper:
		if to.Major >= 4 {
			return fmt.Errorf("%s runs in KRaft mode only: a ZooKeeper-based cluster upgrades to %s or later, migrates to KRaft "+
				"(KIP-866) and then upgrades to %d.x", to, ZooKeeperBridge, to.Major)
		}
		return nil
	case Migration:
		return errors.New("the cluster is migrating from ZooKeeper to KRaft: upgrade it once the migration is finished")
	}
	return errors.New("the mode of the cluster is not known yet: wait until a broker answers")
}

// JavaFeature returns the Java feature release of a runtime version as `java -version` reports
// it, such as 21 for "21.0.8" and 8 for "1.8.0_402"; 0 when it names none.
func JavaFeature(version string) int {
	parts := strings.SplitN(version, ".", 3)
	major, err := strconv.Atoi(strings.TrimSuffix(parts[0], "-ea"))
	if err != nil {
		return 0
	}
	if major == 1 && len(parts) > 1 {
		major, _ = strconv.Atoi(parts[1])
	}
	return major
}

// List joins names for messages: "a", "a and b", "a, b and c".
func List(names []string) string {
	if len(names) < 2 {
		return strings.Join(names, "")
	}
	return strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
}
