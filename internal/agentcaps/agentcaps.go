// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

// Package agentcaps names what an agent supports beyond the commands of agents before 0.5.0
// (ADR 0027). Agents announce their capabilities in the hello of every session; the server
// refuses a feature on a node whose agent lacks its capability and names the agent version it
// needs.
package agentcaps

import (
	"fmt"
	"slices"
)

// Capabilities of agents from 0.5.0.
const (
	// SealedFiles: WriteFiles, with plain and sealed content.
	SealedFiles = "sealed-files"
	// Artifacts: InstallArtifact, RemoveArtifacts and KAFKA_OPTS in WriteConfig.
	Artifacts = "artifacts"
	// Autostart: the Kafka unit is enabled while the node runs. Only agents that run Kafka as a
	// systemd unit have it.
	Autostart = "autostart"
	// HostFacts: the status reports host facts.
	HostFacts = "host-facts"
	// Paths: the status reports every directory; several data directories, a metadata directory
	// and LOG_DIR in WriteConfig.
	Paths = "paths"
	// Logging: bounded Kafka log files through the logging limits of WriteConfig.
	Logging = "logging"
	// SealedConfig: sealed properties in WriteConfig and sealed SCRAM credentials in FormatStorage
	// (ADR 0026).
	SealedConfig = "sealed-config"
	// Takeover: InspectKafka, SwitchUnit and the takeover fields of InstallKafka and WriteConfig
	// (ADR 0028). Only agents that run Kafka as a systemd unit have it.
	Takeover = "takeover"
)

// capability is what the server needs to know about a capability: the first agent version with
// it, and what it lets Brokerium do for messages.
type capability struct {
	since string
	does  string
}

var known = map[string]capability{
	SealedFiles:  {"0.5.0", "write files and secrets for Kafka"},
	Artifacts:    {"0.5.0", "install artifacts such as the JMX exporter"},
	Autostart:    {"0.5.0", "enable the Kafka unit for autostart"},
	HostFacts:    {"0.5.0", "report host facts"},
	Paths:        {"0.5.0", "report several data directories and the metadata and log directories"},
	Logging:      {"0.5.0", "bound the Kafka log files"},
	SealedConfig: {"0.5.0", "write passwords into the Kafka configuration and create SCRAM users when it formats the storage"},
	Takeover:     {"0.5.0", "take over the Kafka unit, configuration and installation of an adopted node"},
}

// All lists the capabilities in a fixed order.
func All() []string {
	return []string{SealedFiles, Artifacts, Autostart, HostFacts, Paths, Logging, SealedConfig, Takeover}
}

// Since is the first agent version with a capability, empty for unknown ones.
func Since(name string) string { return known[name].since }

// Missing is the error of a node whose agent lacks a capability.
type Missing struct {
	Node, Capability, AgentVersion string
}

func (m *Missing) Error() string {
	c, ok := known[m.Capability]
	if !ok {
		return fmt.Sprintf("the agent of %s does not support %s", m.Node, m.Capability)
	}
	agent := "an agent before " + c.since
	if m.AgentVersion != "" {
		agent = "brokerium-agent " + m.AgentVersion
	}
	return fmt.Sprintf("%s runs %s, which cannot %s (capability %s); this needs brokerium-agent %s or later: "+
		"run the install command of the Nodes page on the host again", m.Node, agent, c.does, m.Capability, c.since)
}

// Require returns a *Missing error unless have contains the capability.
func Require(have []string, capability, node, agentVersion string) error {
	if slices.Contains(have, capability) {
		return nil
	}
	return &Missing{Node: node, Capability: capability, AgentVersion: agentVersion}
}
