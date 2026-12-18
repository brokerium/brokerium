// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

// Package grouptools implements the consumer group tools of Brokerium Enterprise: deleting
// committed offsets and resetting the offsets of several topics at once, also by a shift or a
// duration.
package grouptools

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/brokerium/brokerium/internal/kafka"
)

// TopicSelection chooses partitions of a topic; no partitions means every partition.
type TopicSelection struct {
	Topic      string  `json:"topic"`
	Partitions []int32 `json:"partitions,omitempty"`
}

var (
	// ErrBadRequest is returned for requests that do not say clearly what to change.
	ErrBadRequest = errors.New("invalid request")
	// ErrNotFound is returned for topics that do not exist or that the group has no offsets of.
	ErrNotFound = errors.New("not found")
	// ErrGroupActive is returned for groups with members: Kafka lets only the members of such a
	// group commit its offsets.
	ErrGroupActive = errors.New("the group has active members; stop the consumers before resetting offsets")

	errNoAnswer = errors.New("no answer from Kafka for the partition")
)

// partitionOffsets maps topics to partitions to offsets.
type partitionOffsets map[string]map[int32]int64

func (o partitionOffsets) set(topic string, partition int32, offset int64) {
	if o[topic] == nil {
		o[topic] = map[int32]int64{}
	}
	o[topic][partition] = offset
}

func (o partitionOffsets) lookup(topic string, partition int32) (int64, bool) {
	offset, ok := o[topic][partition]
	return offset, ok
}

// topics returns the topics in name order.
func (o partitionOffsets) topics() []string {
	return slices.Sorted(maps.Keys(o))
}

// committedOffsets returns the committed offsets of a consumer group, or the start offsets of the
// share-partitions of a share group.
func committedOffsets(ctx context.Context, cl *kafka.Client, group string, share bool) (partitionOffsets, error) {
	out := partitionOffsets{}
	if share {
		described, err := cl.Adm.DescribeShareGroupOffsets(ctx, group)
		if err != nil {
			return nil, err
		}
		d := described[group]
		if d.Err != nil {
			return nil, d.Err
		}
		for topic, parts := range d.Offsets {
			for p, o := range parts {
				if o.Err != nil {
					return nil, fmt.Errorf("partition %d of %s: %w", p, topic, o.Err)
				}
				if o.StartOffset >= 0 {
					out.set(topic, p, o.StartOffset)
				}
			}
		}
		return out, nil
	}
	fetched, err := cl.Adm.FetchOffsets(ctx, group)
	if err != nil {
		return nil, err
	}
	var firstErr error
	fetched.Each(func(o kadm.OffsetResponse) {
		switch {
		case o.Err != nil && firstErr == nil:
			firstErr = fmt.Errorf("partition %d of %s: %w", o.Partition, o.Topic, o.Err)
		case o.Err == nil && o.At >= 0:
			out.set(o.Topic, o.Partition, o.At)
		}
	})
	if firstErr != nil {
		return nil, firstErr
	}
	return out, nil
}

// checkSelection refuses empty selections, topics listed twice and invalid partitions.
func checkSelection(topics []TopicSelection) error {
	if len(topics) == 0 {
		return fmt.Errorf("%w: choose at least one topic", ErrBadRequest)
	}
	seen := map[string]bool{}
	for _, t := range topics {
		if t.Topic == "" {
			return fmt.Errorf("%w: a topic has no name", ErrBadRequest)
		}
		if seen[t.Topic] {
			return fmt.Errorf("%w: topic %s is listed twice", ErrBadRequest, t.Topic)
		}
		seen[t.Topic] = true
		parts := map[int32]bool{}
		for _, p := range t.Partitions {
			if p < 0 {
				return fmt.Errorf("%w: partition %d of %s is negative", ErrBadRequest, p, t.Topic)
			}
			if parts[p] {
				return fmt.Errorf("%w: partition %d of %s is listed twice", ErrBadRequest, p, t.Topic)
			}
			parts[p] = true
		}
	}
	return nil
}

// byPartition orders partitions by topic and number.
func byPartition(topicA string, partA int32, topicB string, partB int32) int {
	return cmp.Or(cmp.Compare(topicA, topicB), cmp.Compare(partA, partB))
}
