// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package kafkacompat

import (
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/kafkaconfig"
)

func TestParseVersion(t *testing.T) {
	t.Parallel()
	tests := []struct {
		in   string
		want Version
		ok   bool
	}{
		{"4.3.1", Version{4, 3, 1}, true},
		{"3.10.0", Version{3, 10, 0}, true},
		{"0.0.0", Version{}, true},
		{"4.3", Version{}, false},
		{"4.3.1.0", Version{}, false},
		{"4.3.1-rc0", Version{}, false},
		{"04.3.1", Version{}, false},
		{"+4.3.1", Version{}, false},
		{"4.-3.1", Version{}, false},
		{"", Version{}, false},
	}
	for _, tt := range tests {
		got, ok := ParseVersion(tt.in)
		if got != tt.want || ok != tt.ok {
			t.Errorf("ParseVersion(%q) = %v, %v; want %v, %v", tt.in, got, ok, tt.want, tt.ok)
		}
	}
}

func TestVersionOrderAndJSON(t *testing.T) {
	t.Parallel()
	tests := []struct {
		a, b Version
		want int
	}{
		{Version{4, 3, 1}, Version{4, 4, 0}, -1},
		{Version{4, 10, 0}, Version{4, 9, 9}, 1},
		{Version{3, 9, 2}, Version{4, 0, 0}, -1},
		{Version{4, 3, 1}, Version{4, 3, 1}, 0},
	}
	for _, tt := range tests {
		if got := tt.a.Compare(tt.b); got != tt.want {
			t.Errorf("%v.Compare(%v) = %d, want %d", tt.a, tt.b, got, tt.want)
		}
	}
	raw, err := json.Marshal([]Version{{4, 4, 0}})
	if err != nil || string(raw) != `["4.4.0"]` {
		t.Fatalf("json.Marshal = %s, %v", raw, err)
	}
	var back []Version
	if err := json.Unmarshal(raw, &back); err != nil || !slices.Equal(back, []Version{{4, 4, 0}}) {
		t.Errorf("json.Unmarshal = %v, %v", back, err)
	}
	if err := json.Unmarshal([]byte(`["4.4"]`), &back); err == nil {
		t.Error("a minor release decoded as a release")
	}
}

// TestLines checks the table against itself, the metadata.version names of the cluster health and
// the configuration catalogs, which have one file per supported line.
func TestLines(t *testing.T) {
	t.Parallel()
	names := map[int16]string{}
	for level := int16(1); level <= 40; level++ {
		names[level] = cluster.MetadataVersionName(level)
	}
	var catalogs []string
	for _, l := range lines {
		catalogs = append(catalogs, l.String())
	}
	if want := kafkaconfig.Lines(); !slices.Equal(catalogs, want) {
		t.Errorf("lines %v, configuration catalogs %v", catalogs, want)
	}
	for i, l := range lines {
		if i > 0 {
			prev := lines[i-1]
			if !(Version{prev.Major, prev.Minor, 0}).Less(Version{l.Major, l.Minor, 0}) || l.MetadataLevel <= prev.MetadataLevel ||
				l.MinJava < prev.MinJava || (l.ZooKeeper && !prev.ZooKeeper) {
				t.Errorf("%s does not follow %s", l, prev)
			}
		}
		if !l.Supports(l.MinJava) || !slices.IsSorted(l.Java) {
			t.Errorf("%s: Java %v from %d", l, l.Java, l.MinJava)
		}
		if names[l.MetadataLevel] != l.MetadataVersion || l.MinMetadataLevel < 1 || l.MinMetadataLevel > l.MetadataLevel {
			t.Errorf("%s: metadata.version %s at level %d (named %s), from level %d", l, l.MetadataVersion, l.MetadataLevel,
				names[l.MetadataLevel], l.MinMetadataLevel)
		}
		if l.ZooKeeper != (l.InterBrokerProtocol != "") || (l.ZooKeeper && l.InterBrokerProtocol != l.MetadataVersion) {
			t.Errorf("%s: ZooKeeper %v with inter.broker.protocol.version %q", l, l.ZooKeeper, l.InterBrokerProtocol)
		}
		if l.Major >= 4 && (l.ZooKeeper || l.MinJava != 17 || names[l.MinMetadataLevel] != "3.3-IV3") {
			t.Errorf("%s: Kafka 4.x runs KRaft only, on Java 17 and later, from metadata.version 3.3-IV3", l)
		}
		catalog, exact := kafkaconfig.For(l.String())
		if !exact || !slices.Contains(builtin, mustParse(t, catalog.Version)) {
			t.Errorf("%s: the built-in releases lack %s, the release its configuration catalog comes from", l, catalog.Version)
		}
	}
}

func mustParse(t *testing.T, s string) Version {
	t.Helper()
	v, ok := ParseVersion(s)
	if !ok {
		t.Fatalf("%q is not a release", s)
	}
	return v
}

func TestLineFor(t *testing.T) {
	t.Parallel()
	tests := []struct {
		version string
		line    string
		err     string
	}{
		{"3.5.0", "3.5", ""},
		{"3.9.2", "3.9", ""},
		{"4.4.0", "4.4", ""},
		{"4.7.1", "4.4", ""},
		{"3.4.1", "", "older than 3.5.0, the oldest Kafka release Brokerium supports"},
		{"5.0.0", "", "5.0.0 is a release of Kafka 5, which this version of Brokerium does not know"},
	}
	for _, tt := range tests {
		l, err := LineFor(mustParse(t, tt.version))
		switch {
		case tt.err == "" && (err != nil || l.String() != tt.line):
			t.Errorf("LineFor(%s) = %s, %v; want %s", tt.version, l, err, tt.line)
		case tt.err != "" && (err == nil || !strings.Contains(err.Error(), tt.err)):
			t.Errorf("LineFor(%s) error %v, want %q", tt.version, err, tt.err)
		}
	}
	if _, ok := LineOf(Version{4, 7, 1}); ok {
		t.Error("LineOf knows 4.7")
	}
}

func TestJava(t *testing.T) {
	t.Parallel()
	l39, _ := LineOf(Version{3, 9, 2})
	l44, _ := LineOf(Version{4, 4, 0})
	tests := []struct {
		line      Line
		java      int
		runs, ok  bool
		supported string
	}{
		{l39, 8, false, false, "11, 17 and 21"},
		{l39, 11, true, true, "11, 17 and 21"},
		{l39, 25, true, false, "11, 17 and 21"},
		{l44, 11, false, false, "17, 21 and 25"},
		{l44, 21, true, true, "17, 21 and 25"},
		{l44, 26, true, false, "17, 21 and 25"},
	}
	for _, tt := range tests {
		if tt.line.Runs(tt.java) != tt.runs || tt.line.Supports(tt.java) != tt.ok || tt.line.JavaList() != tt.supported {
			t.Errorf("%s on Java %d: runs %v, supported %v (%s)", tt.line, tt.java, tt.line.Runs(tt.java),
				tt.line.Supports(tt.java), tt.line.JavaList())
		}
	}
}

func TestJavaFeature(t *testing.T) {
	t.Parallel()
	for version, want := range map[string]int{"21.0.8": 21, "17": 17, "25-ea": 25, "1.8.0_402": 8, "11.0.24": 11, "": 0, "garbage": 0} {
		if got := JavaFeature(version); got != want {
			t.Errorf("JavaFeature(%q) = %d, want %d", version, got, want)
		}
	}
}

func TestCheckPath(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		mode     string
		from, to string
		err      string
	}{
		{"a patch", KRaft, "4.3.1", "4.3.2", ""},
		{"several lines at once", KRaft, "3.5.2", "4.4.0", ""},
		{"KRaft from 3.3", KRaft, "3.3.2", "4.0.2", ""},
		{"KRaft before 3.3 to 3.x", KRaft, "3.2.3", "3.9.2", ""},
		{"KRaft before 3.3 to 4.x", KRaft, "3.2.3", "4.0.0", "4.0.0 needs a KRaft cluster on 3.3 or later, not 3.2.3: upgrade to the latest 3.9 release first"},
		{"the same release", KRaft, "4.3.1", "4.3.1", "4.3.1 is not newer than 4.3.1"},
		{"a downgrade", KRaft, "4.4.0", "4.3.2", "Brokerium does not downgrade Kafka"},
		{"ZooKeeper within 3.x", ZooKeeper, "3.5.2", "3.9.2", ""},
		{"ZooKeeper to 4.x", ZooKeeper, "3.9.2", "4.0.0", "a ZooKeeper-based cluster upgrades to 3.9.1 or later, migrates to KRaft (KIP-866) and then upgrades to 4.x"},
		{"during the migration", Migration, "3.9.2", "3.9.3", "the cluster is migrating from ZooKeeper to KRaft"},
		{"unknown mode", "", "4.3.1", "4.4.0", "the mode of the cluster is not known yet"},
	}
	for _, tt := range tests {
		err := CheckPath(tt.mode, mustParse(t, tt.from), mustParse(t, tt.to))
		if (tt.err == "") != (err == nil) || (err != nil && !strings.Contains(err.Error(), tt.err)) {
			t.Errorf("%s: CheckPath(%s, %s, %s) = %v, want %q", tt.name, tt.mode, tt.from, tt.to, err, tt.err)
		}
	}
}

func TestList(t *testing.T) {
	t.Parallel()
	for want, names := range map[string][]string{"": nil, "a": {"a"}, "a and b": {"a", "b"}, "a, b and c": {"a", "b", "c"}} {
		if got := List(names); got != want {
			t.Errorf("List(%q) = %q, want %q", names, got, want)
		}
	}
}
