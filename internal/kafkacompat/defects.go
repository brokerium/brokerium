// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package kafkacompat

import "slices"

// Defect is a known defect of Kafka brokers or controllers that upgrade plans warn about.
type Defect struct {
	// ID is the issue in the Apache Kafka issue tracker.
	ID string
	// Summary says what goes wrong.
	Summary string
	// Affected are the releases with the defect.
	Affected []Span
	// Fixed are the releases with the fix as the issue lists them; some may not be released yet.
	Fixed []Version
	// TargetOnly is set for defects that occur when brokers start on or upgrade to an affected
	// release. The others also occur while affected brokers run and stop, so they matter for the
	// release that a cluster runs during its upgrade too.
	TargetOnly bool
	// Setting is the broker setting without which a cluster is not exposed, such as
	// remote.log.storage.system.enable=true; empty when every cluster is.
	Setting string
}

// Span are the releases from From up to Until, which is the first release without the defect;
// a zero Until has no end.
type Span struct{ From, Until Version }

// Contains reports whether release v is in the span.
func (s Span) Contains(v Version) bool {
	return !v.Less(s.From) && (s.Until == Version{} || v.Less(s.Until))
}

// URL is the page of the defect in the Apache Kafka issue tracker.
func (d Defect) URL() string { return "https://issues.apache.org/jira/browse/" + d.ID }

// Affects reports whether release v has the defect.
func (d Defect) Affects(v Version) bool {
	return slices.ContainsFunc(d.Affected, func(s Span) bool { return s.Contains(v) })
}

// defects are the known defects that plans warn about: defects of brokers and controllers in the
// supported lines that rolling restarts and upgrades trigger, or that lose data, with the releases
// that the issues name as affected and fixed. The spans run up to the fix in each line.
var defects = []Defect{
	{ID: "KAFKA-15353", Summary: "a retried AlterPartition request, for example while the active controller changes, " +
		"carries an empty ISR, which takes the partition offline",
		Affected: []Span{{Version{3, 5, 0}, Version{3, 5, 2}}}, Fixed: []Version{{3, 5, 2}, {3, 6, 0}}},
	{ID: "KAFKA-16583", Summary: "brokers upgraded to 3.7.0 fail to write the metadata image of partitions that were reassigned before",
		Affected: []Span{{Version{3, 7, 0}, Version{3, 7, 1}}}, Fixed: []Version{{3, 7, 1}, {3, 8, 0}}, TargetOnly: true},
	{ID: "KAFKA-16814", Summary: "a broker does not start when the partition.metadata file of a replica is missing, " +
		"as after an unclean shutdown",
		Affected: []Span{{Version{3, 7, 0}, Version{3, 7, 1}}}, Fixed: []Version{{3, 7, 1}, {3, 8, 0}}, TargetOnly: true},
	{ID: "KAFKA-16886", Summary: "partition reassignments fail after the upgrade to 3.7.0",
		Affected: []Span{{Version{3, 7, 0}, Version{3, 7, 1}}}, Fixed: []Version{{3, 7, 1}, {3, 8, 0}}, TargetOnly: true},
	{ID: "KAFKA-19192", Summary: "servers fail to read a bootstrap.metadata file with a metadata.version before 3.3-IV3, " +
		"as older clusters keep it",
		Affected: []Span{{Version{4, 0, 0}, Version{4, 0, 1}}}, Fixed: []Version{{4, 0, 1}, {4, 1, 0}}, TargetOnly: true},
	{ID: "KAFKA-20322", Summary: "while brokers of older releases still run, transaction markers fail with " +
		"UnsupportedVersionException, so transactions stay open and read_committed consumers stop",
		Affected: []Span{{Version{4, 2, 0}, Version{4, 2, 1}}}, Fixed: []Version{{4, 2, 1}, {4, 3, 0}}, TargetOnly: true},
	{ID: "KAFKA-20732", Summary: "size-based retention of tiered storage deletes data within retention from both tiers after a leader election",
		Affected: []Span{{Version{3, 9, 0}, Version{4, 0, 3}}, {Version{4, 1, 0}, Version{4, 1, 3}}, {Version{4, 2, 0}, Version{4, 2, 3}},
			{Version{4, 3, 0}, Version{4, 3, 2}}},
		Fixed:   []Version{{4, 0, 3}, {4, 1, 3}, {4, 2, 3}, {4, 3, 2}, {4, 4, 0}},
		Setting: "remote.log.storage.system.enable=true"},
	// Affects 4.1.0 and 4.3.0 per the issue; 4.1.x and 4.2.x have no fix.
	{ID: "KAFKA-20979", Summary: "the truncation of time indexes is not flushed on clean shutdown, so retention may delete " +
		"recent segments after a restart",
		Affected: []Span{{Version{4, 1, 0}, Version{4, 3, 2}}}, Fixed: []Version{{4, 3, 2}, {4, 4, 0}}},
}

// Defects returns the known defects of release v.
func Defects(v Version) []Defect {
	var out []Defect
	for _, d := range defects {
		if d.Affects(v) {
			out = append(out, d)
		}
	}
	return out
}
