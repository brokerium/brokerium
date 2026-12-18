// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package kafkacompat

import (
	"slices"
	"strings"
	"testing"
)

func TestDefects(t *testing.T) {
	t.Parallel()
	tests := []struct {
		version string
		ids     []string
	}{
		{"3.5.1", []string{"KAFKA-15353"}},
		{"3.5.2", nil},
		{"3.7.0", []string{"KAFKA-16583", "KAFKA-16814", "KAFKA-16886"}},
		{"3.7.1", nil},
		{"3.9.2", []string{"KAFKA-20732"}},
		{"4.0.0", []string{"KAFKA-19192", "KAFKA-20732"}},
		{"4.0.2", []string{"KAFKA-20732"}},
		{"4.0.3", nil},
		{"4.1.0", []string{"KAFKA-20732", "KAFKA-20979"}},
		{"4.2.0", []string{"KAFKA-20322", "KAFKA-20732", "KAFKA-20979"}},
		{"4.2.2", []string{"KAFKA-20732", "KAFKA-20979"}},
		{"4.3.1", []string{"KAFKA-20732", "KAFKA-20979"}},
		{"4.3.2", nil},
		{"4.4.0", nil},
	}
	for _, tt := range tests {
		var ids []string
		for _, d := range Defects(mustParse(t, tt.version)) {
			ids = append(ids, d.ID)
		}
		if !slices.Equal(ids, tt.ids) {
			t.Errorf("Defects(%s) = %v, want %v", tt.version, ids, tt.ids)
		}
	}
}

func TestDefectData(t *testing.T) {
	t.Parallel()
	seen := map[string]bool{}
	for _, d := range defects {
		if seen[d.ID] || !strings.HasPrefix(d.ID, "KAFKA-") || d.Summary == "" || len(d.Affected) == 0 || len(d.Fixed) == 0 {
			t.Errorf("incomplete or duplicate defect %+v", d)
		}
		seen[d.ID] = true
		if d.URL() != "https://issues.apache.org/jira/browse/"+d.ID {
			t.Errorf("%s: URL %s", d.ID, d.URL())
		}
		for i, s := range d.Affected {
			if (s.Until != Version{} && !s.From.Less(s.Until)) || (i > 0 && s.From.Less(d.Affected[i-1].Until)) {
				t.Errorf("%s: span %v after %v", d.ID, s, d.Affected[:i])
			}
		}
		for _, f := range d.Fixed {
			if d.Affects(f) {
				t.Errorf("%s: %s fixes it but is affected", d.ID, f)
			}
		}
		if d.Setting != "" && !strings.Contains(d.Setting, "=") {
			t.Errorf("%s: setting %q is not key=value", d.ID, d.Setting)
		}
	}
}

func TestSpan(t *testing.T) {
	t.Parallel()
	open := Span{From: Version{4, 1, 0}}
	closed := Span{From: Version{4, 1, 0}, Until: Version{4, 3, 2}}
	for v, want := range map[Version][2]bool{
		{4, 0, 9}: {false, false}, {4, 1, 0}: {true, true}, {4, 3, 1}: {true, true}, {4, 3, 2}: {true, false}, {9, 0, 0}: {true, false},
	} {
		if got := [2]bool{open.Contains(v), closed.Contains(v)}; got != want {
			t.Errorf("%s: open span %v, closed span %v; want %v", v, got[0], got[1], want)
		}
	}
}
