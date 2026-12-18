// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package configuration

import "github.com/brokerium/brokerium/internal/kafkaconfig"

// Section is a group of keys of the Configuration tab, in the order the tab shows them.
type Section struct {
	ID    string   `json:"id"`
	Title string   `json:"title"`
	Keys  []string `json:"keys"`
}

// sections are the sections of keys of the Configuration tab. The heap, the paths and the listeners
// have sections of their own; every key is in the view of all keys.
var sections = []Section{
	{ID: "storage", Title: "Storage and retention", Keys: []string{
		"log.retention.hours", "log.retention.minutes", "log.retention.ms", "log.retention.bytes", "log.segment.bytes",
		"log.roll.hours", "log.roll.ms", "log.cleanup.policy", "log.retention.check.interval.ms", "log.segment.delete.delay.ms",
		"log.flush.interval.messages", "log.flush.interval.ms", "message.max.bytes", "compression.type",
		"log.message.timestamp.type", "log.index.size.max.bytes",
	}},
	{ID: "cleaner", Title: "Log cleaner", Keys: []string{
		"log.cleaner.enable", "log.cleaner.threads", "log.cleaner.dedupe.buffer.size", "log.cleaner.io.buffer.size",
		"log.cleaner.io.max.bytes.per.second", "log.cleaner.min.cleanable.ratio", "log.cleaner.min.compaction.lag.ms",
		"log.cleaner.max.compaction.lag.ms", "log.cleaner.delete.retention.ms", "log.cleaner.backoff.ms",
	}},
	{ID: "threads", Title: "Threads and socket buffers", Keys: []string{
		"num.network.threads", "num.io.threads", "num.replica.fetchers", "num.recovery.threads.per.data.dir",
		"background.threads", "num.replica.alter.log.dirs.threads", "queued.max.requests", "socket.send.buffer.bytes",
		"socket.receive.buffer.bytes", "socket.request.max.bytes", "replica.socket.receive.buffer.bytes",
		"replica.fetch.max.bytes",
	}},
	{ID: "defaults", Title: "Topic and group defaults", Keys: []string{
		"auto.create.topics.enable", "num.partitions", "default.replication.factor", "min.insync.replicas",
		"unclean.leader.election.enable", "delete.topic.enable", "group.initial.rebalance.delay.ms",
		"offsets.topic.replication.factor", "offsets.topic.num.partitions", "offsets.retention.minutes",
		"transaction.state.log.replication.factor", "transaction.state.log.min.isr", "transaction.state.log.num.partitions",
		"share.coordinator.state.topic.replication.factor", "share.coordinator.state.topic.min.isr",
	}},
}

// sectionsOf returns the sections with the keys the catalog lists, and the section of each key.
func sectionsOf(cat *kafkaconfig.Catalog) ([]Section, map[string]string) {
	out := make([]Section, 0, len(sections))
	of := map[string]string{}
	for _, s := range sections {
		keys := make([]string, 0, len(s.Keys))
		for _, k := range s.Keys {
			if _, ok := cat.Key(kafkaconfig.Broker, k); ok {
				keys = append(keys, k)
				of[k] = s.ID
			}
		}
		out = append(out, Section{ID: s.ID, Title: s.Title, Keys: keys})
	}
	return out, of
}
