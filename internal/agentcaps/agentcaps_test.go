// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

package agentcaps

import (
	"errors"
	"strings"
	"testing"
)

func TestRequire(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name         string
		have         []string
		capability   string
		agentVersion string
		want         []string
	}{
		{"present", []string{Paths, SealedFiles}, SealedFiles, "0.5.0", nil},
		{"an older agent", nil, SealedFiles, "0.3.2",
			[]string{"kafka-1 runs brokerium-agent 0.3.2", "cannot write files and secrets for Kafka", "brokerium-agent 0.5.0 or later",
				"install command"}},
		{"an agent that reported no version", nil, Artifacts, "", []string{"runs an agent before 0.5.0", "capability artifacts"}},
		{"a newer agent without the capability", []string{SealedFiles}, Autostart, "0.5.0",
			[]string{"brokerium-agent 0.5.0, which cannot enable the Kafka unit for autostart"}},
		{"an unknown capability", nil, "teleport", "0.5.0", []string{"does not support teleport"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := Require(tt.have, tt.capability, "kafka-1", tt.agentVersion)
			if tt.want == nil {
				if err != nil {
					t.Fatalf("Require = %v", err)
				}
				return
			}
			var missing *Missing
			if !errors.As(err, &missing) || missing.Capability != tt.capability {
				t.Fatalf("Require = %v, want a *Missing error for %s", err, tt.capability)
			}
			for _, w := range tt.want {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("%q lacks %q", err, w)
				}
			}
		})
	}
}

func TestEveryCapabilityHasAVersion(t *testing.T) {
	t.Parallel()
	for _, c := range All() {
		if Since(c) == "" {
			t.Errorf("capability %s has no first version", c)
		}
	}
	if len(All()) != len(known) {
		t.Errorf("All lists %d capabilities, %d are known", len(All()), len(known))
	}
}
