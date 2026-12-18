// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package grouptools

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/brokerium/brokerium/internal/kafka"
)

// DeleteRequest says which committed offsets of a group to delete.
type DeleteRequest struct {
	Topics []TopicSelection `json:"topics"`
}

// DeletedOffset is the deletion of the committed offset of one partition.
type DeletedOffset struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	// Offset is the committed offset before the deletion; -1 when there was none.
	Offset int64  `json:"offset"`
	Error  string `json:"error,omitempty"`
}

// DeleteResult describes a deletion of committed offsets.
type DeleteResult struct {
	Partitions []DeletedOffset `json:"partitions"`
	Deleted    int             `json:"deleted"`
	Failed     int             `json:"failed"`
	// Subscribed lists the topics whose offsets Kafka kept because the group is subscribed to them.
	Subscribed []string `json:"subscribed,omitempty"`

	// firstErr is the first error of a partition other than GROUP_SUBSCRIBED_TO_TOPIC.
	firstErr error
}

// SubscribedError is returned when Kafka kept every offset because the group is subscribed to
// the topics.
type SubscribedError struct {
	Group  string
	Topics []string
}

func (e *SubscribedError) Error() string {
	return fmt.Sprintf("group %s is subscribed to %s, and Kafka keeps the committed offsets of the topics a group "+
		"consumes; stop its consumers or remove the topics from their subscription first", e.Group, strings.Join(e.Topics, ", "))
}

// DeleteOffsets deletes the committed offsets of whole topics or of chosen partitions of a group
// with Kafka's OffsetDelete. Kafka refuses the topics that a consumer group is subscribed to and
// marks their partitions with GROUP_SUBSCRIBED_TO_TOPIC. Share groups delete the offsets of whole
// topics, and only without members.
func DeleteOffsets(ctx context.Context, cl *kafka.Client, group string, share bool, req DeleteRequest) (*DeleteResult, error) {
	if err := checkSelection(req.Topics); err != nil {
		return nil, err
	}
	if share {
		for _, t := range req.Topics {
			if len(t.Partitions) > 0 {
				return nil, fmt.Errorf("%w: share groups delete the offsets of whole topics; leave out the partitions of %s",
					ErrBadRequest, t.Topic)
			}
		}
	}
	committed, err := committedOffsets(ctx, cl, group, share)
	if err != nil {
		return nil, err
	}
	chosen := kadm.TopicsSet{}
	for _, t := range req.Topics {
		switch {
		case len(t.Partitions) > 0:
			chosen.Add(t.Topic, t.Partitions...)
		case len(committed[t.Topic]) == 0:
			return nil, fmt.Errorf("%w: group %s has no committed offsets for topic %s", ErrNotFound, group, t.Topic)
		default:
			for p := range committed[t.Topic] {
				chosen.Add(t.Topic, p)
			}
		}
	}
	errs, err := deleteOffsets(ctx, cl, group, share, chosen)
	if err != nil {
		return nil, err
	}
	res := &DeleteResult{Partitions: []DeletedOffset{}}
	chosen.Each(func(topic string, p int32) {
		d := DeletedOffset{Topic: topic, Partition: p, Offset: -1}
		if at, ok := committed.lookup(topic, p); ok {
			d.Offset = at
		}
		perr, answered := errs.Lookup(topic, p)
		if !answered {
			perr = errNoAnswer
		}
		switch {
		case perr == nil:
			res.Deleted++
		case errors.Is(perr, kerr.GroupSubscribedToTopic):
			if !slices.Contains(res.Subscribed, topic) {
				res.Subscribed = append(res.Subscribed, topic)
			}
		case res.firstErr == nil:
			res.firstErr = perr
		}
		if perr != nil {
			d.Error = perr.Error()
			res.Failed++
		}
		res.Partitions = append(res.Partitions, d)
	})
	slices.SortFunc(res.Partitions, func(a, b DeletedOffset) int { return byPartition(a.Topic, a.Partition, b.Topic, b.Partition) })
	slices.Sort(res.Subscribed)
	return res, nil
}

// deleteOffsets sends OffsetDelete for a consumer group or DeleteShareGroupOffsets for a share
// group and returns the error of every partition.
func deleteOffsets(ctx context.Context, cl *kafka.Client, group string, share bool, chosen kadm.TopicsSet) (kadm.DeleteOffsetsResponses, error) {
	if !share {
		return cl.Adm.DeleteOffsets(ctx, group, chosen)
	}
	resp, err := cl.Adm.DeleteShareGroupOffsets(ctx, group, chosen.Topics()...)
	if err != nil {
		return nil, err
	}
	out := kadm.DeleteOffsetsResponses{}
	chosen.Each(func(topic string, p int32) {
		if out[topic] == nil {
			out[topic] = map[int32]error{}
		}
		if terr, ok := resp.Lookup(topic); ok {
			out[topic][p] = terr
		}
	})
	return out, nil
}

// Err returns the error to answer with when Kafka deleted nothing: a *SubscribedError when the
// group is subscribed to every chosen topic, otherwise the first error of a partition.
func (r *DeleteResult) Err(group string) error {
	switch {
	case r.Deleted > 0 || r.Failed == 0:
		return nil
	case r.firstErr != nil:
		return r.firstErr
	default:
		return &SubscribedError{Group: group, Topics: r.Subscribed}
	}
}
