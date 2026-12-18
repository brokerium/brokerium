// SPDX-License-Identifier: LicenseRef-PolyForm-Shield-1.0.0

// Package jmxexporter holds the configurations of the Prometheus JMX exporter that Brokerium runs
// on the Kafka nodes it manages (ADR 0024, ADR 0027): the example configurations of the exporter
// for KRaft clusters and for ZooKeeper-based brokers, whose metric names the monitoring panels
// chart. The directory profiles holds only files of the exporter: the configurations, unchanged
// apart from a header, and the license and notice files that make notices reproduces for them
// (internal/tools/notices), which also names the release they come from.
package jmxexporter

import (
	_ "embed"
	"slices"

	"github.com/brokerium/brokerium/internal/kafkacompat"
)

// File is the name of the configuration of the exporter in the managed directory of the agent.
const File = "jmx-exporter.yaml"

// Profile is a configuration of the exporter, named after the example configuration it is.
type Profile struct {
	Name   string
	config []byte
}

// Config returns the configuration file of the profile.
func (p Profile) Config() []byte { return slices.Clone(p.config) }

var (
	//go:embed profiles/kafka-kraft-3_0_0.yml
	kraftConfig []byte
	//go:embed profiles/kafka-2_0_0.yml
	zooKeeperConfig []byte
)

var (
	// KRaft is the profile of brokers, combined nodes and controllers of KRaft clusters: the rules
	// of ZooKeeper plus those of the raft, raft channel and broker metadata metrics.
	KRaft = Profile{Name: "kafka-kraft-3_0_0", config: kraftConfig}
	// ZooKeeper is the profile of brokers that run on ZooKeeper.
	ZooKeeper = Profile{Name: "kafka-2_0_0", config: zooKeeperConfig}
)

// For returns the profile of a node of a role in a cluster of a mode: ZooKeeper for brokers in
// ZooKeeper mode, also while they migrate to KRaft, and KRaft for every other node.
func For(mode, role string) Profile {
	if role != "controller" && (mode == kafkacompat.ZooKeeper || mode == kafkacompat.Migration) {
		return ZooKeeper
	}
	return KRaft
}
