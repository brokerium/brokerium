// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package grouptools

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/brokerium/brokerium/internal/api"
	"github.com/brokerium/brokerium/internal/kafka"
)

// Reset strategies.
const (
	ToEarliest  = "earliest"
	ToLatest    = "latest"
	ToTimestamp = "timestamp"
	ToOffset    = "offset"
	ToShift     = "shift"
	ToDuration  = "duration"
)

// ResetRequest says which offsets of a group to reset and where to; exactly one of Topics and
// AllTopics is set.
type ResetRequest struct {
	// Topics are the topics to reset; a topic without partitions is reset in every partition.
	Topics []TopicSelection `json:"topics,omitempty"`
	// AllTopics resets every topic that the group has committed offsets for.
	AllTopics bool `json:"allTopics,omitempty"`
	// To is the strategy: earliest, latest, timestamp, offset, shift or duration.
	To string `json:"to"`
	// Timestamp, for timestamp, is a time in Unix milliseconds: the group goes on with the first
	// record at or after it.
	Timestamp *int64 `json:"timestamp,omitempty"`
	// Offset, for offset, is the new offset of the only chosen partition.
	Offset *int64 `json:"offset,omitempty"`
	// Shift, for shift, moves the committed offset of every partition by this many records:
	// forward when positive, back when negative.
	Shift *int64 `json:"shift,omitempty"`
	// Duration, for duration, goes back this long from now, in Go syntax such as 90m or 36h.
	Duration string `json:"duration,omitempty"`
	DryRun   bool   `json:"dryRun"`
}

// OffsetChange is the reset of one partition.
type OffsetChange struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	// From is the committed offset (the share-partition start offset of a share group) before the
	// reset; -1 when there was none.
	From int64 `json:"from"`
	To   int64 `json:"to"`
	// Start and End are the log start and end offsets of the partition.
	Start int64 `json:"start"`
	End   int64 `json:"end"`
	// LagBefore and LagAfter count the records the group has yet to read; without a committed
	// offset the group reads from the start of the log.
	LagBefore int64 `json:"lagBefore"`
	LagAfter  int64 `json:"lagAfter"`
	// Clamped is set when the start or the end of the log limited the new offset.
	Clamped bool   `json:"clamped,omitempty"`
	Error   string `json:"error,omitempty"`
}

// SkippedPartition is a chosen partition that the reset leaves alone.
type SkippedPartition struct {
	Topic     string `json:"topic"`
	Partition int32  `json:"partition"`
	Reason    string `json:"reason"`
}

// ResetResult describes a planned or performed reset.
type ResetResult struct {
	Offsets   []OffsetChange     `json:"offsets"`
	Skipped   []SkippedPartition `json:"skipped,omitempty"`
	LagBefore int64              `json:"lagBefore"`
	LagAfter  int64              `json:"lagAfter"`
	Failed    int                `json:"failed"`
	DryRun    bool               `json:"dryRun"`

	// firstErr is the first error of a partition that is not about members of the group.
	firstErr error
}

// strategy is a checked strategy; at is the time of timestamp and duration in Unix milliseconds.
type strategy struct {
	to     string
	offset int64
	shift  int64
	at     int64
}

func newStrategy(req ResetRequest, now time.Time) (strategy, error) {
	s := strategy{to: req.To}
	param := ""
	switch req.To {
	case ToEarliest, ToLatest:
	case ToTimestamp:
		param = "timestamp"
		if req.Timestamp == nil || *req.Timestamp < 0 {
			return s, fmt.Errorf("%w: timestamp must be a time in Unix milliseconds", ErrBadRequest)
		}
		s.at = *req.Timestamp
	case ToOffset:
		param = "offset"
		if req.Offset == nil || *req.Offset < 0 {
			return s, fmt.Errorf("%w: offset must be an offset of 0 or more", ErrBadRequest)
		}
		s.offset = *req.Offset
	case ToShift:
		param = "shift"
		if req.Shift == nil || *req.Shift == 0 {
			return s, fmt.Errorf("%w: shift must be a number of records other than 0, negative to go back", ErrBadRequest)
		}
		s.shift = *req.Shift
	case ToDuration:
		param = "duration"
		d, err := time.ParseDuration(req.Duration)
		if err != nil || d <= 0 {
			return s, fmt.Errorf("%w: duration must be a positive duration such as 30m, 1h or 36h", ErrBadRequest)
		}
		s.at = max(now.Add(-d).UnixMilli(), 0)
	default:
		return s, fmt.Errorf("%w: to must be earliest, latest, timestamp, offset, shift or duration", ErrBadRequest)
	}
	for _, p := range []struct {
		name string
		set  bool
	}{{"timestamp", req.Timestamp != nil}, {"offset", req.Offset != nil}, {"shift", req.Shift != nil}, {"duration", req.Duration != ""}} {
		if p.set && p.name != param {
			return s, fmt.Errorf("%w: %s does not apply to to=%s", ErrBadRequest, p.name, req.To)
		}
	}
	return s, nil
}

// partitionState is what the reset of one partition starts from.
type partitionState struct {
	topic     string
	partition int32
	// committed is -1 without a committed offset.
	committed  int64
	start, end int64
	// atTime is the first offset at or after the time of timestamp and duration.
	atTime int64
}

// target returns the offset that the strategy moves a partition to and whether the start or the
// end of the log limited it; skip says why the partition keeps its offset.
func (s strategy) target(p partitionState) (to int64, clamped bool, skip string) {
	var want int64
	switch s.to {
	case ToEarliest:
		return p.start, false, ""
	case ToLatest:
		return p.end, false, ""
	case ToTimestamp, ToDuration:
		want = p.atTime
	case ToOffset:
		want = s.offset
	case ToShift:
		if p.committed < 0 {
			return 0, false, "no committed offset to shift"
		}
		want = p.committed + s.shift
		if s.shift > 0 && p.committed > math.MaxInt64-s.shift {
			want = math.MaxInt64
		}
	}
	to = min(max(want, p.start), p.end)
	return to, to != want, ""
}

// lag counts the records a group at an offset has yet to read; -1 reads from the start.
func lag(offset, start, end int64) int64 {
	if offset < 0 {
		offset = start
	}
	return max(end-max(offset, start), 0)
}

// plan computes the reset of every partition.
func plan(s strategy, states []partitionState) *ResetResult {
	res := &ResetResult{Offsets: []OffsetChange{}}
	for _, p := range states {
		to, clamped, skip := s.target(p)
		if skip != "" {
			res.Skipped = append(res.Skipped, SkippedPartition{Topic: p.topic, Partition: p.partition, Reason: skip})
			continue
		}
		c := OffsetChange{Topic: p.topic, Partition: p.partition, From: p.committed, To: to, Start: p.start, End: p.end,
			LagBefore: lag(p.committed, p.start, p.end), LagAfter: lag(to, p.start, p.end), Clamped: clamped}
		res.LagBefore += c.LagBefore
		res.LagAfter += c.LagAfter
		res.Offsets = append(res.Offsets, c)
	}
	return res
}

// Reset plans the reset of the offsets of a group and commits it unless the request is a dry
// run. Like the reset of one topic, it commits only while the group has no members.
func Reset(ctx context.Context, cl *kafka.Client, group string, share bool, req ResetRequest, now time.Time) (*ResetResult, error) {
	s, err := newStrategy(req, now)
	if err != nil {
		return nil, err
	}
	if req.AllTopics == (len(req.Topics) > 0) {
		return nil, fmt.Errorf("%w: choose topics or set allTopics", ErrBadRequest)
	}
	if !req.AllTopics {
		if err := checkSelection(req.Topics); err != nil {
			return nil, err
		}
	}
	if s.to == ToOffset && (len(req.Topics) != 1 || len(req.Topics[0].Partitions) != 1) {
		return nil, fmt.Errorf("%w: to=offset sets the offset of one partition; choose one topic and one of its partitions", ErrBadRequest)
	}
	if !req.DryRun {
		members, err := api.GroupMembers(ctx, cl, group, share)
		if err != nil {
			return nil, err
		}
		if members > 0 {
			return nil, ErrGroupActive
		}
	}
	committed, err := committedOffsets(ctx, cl, group, share)
	if err != nil {
		return nil, err
	}
	selection := req.Topics
	if req.AllTopics {
		for _, t := range committed.topics() {
			selection = append(selection, TopicSelection{Topic: t})
		}
		if len(selection) == 0 {
			return nil, fmt.Errorf("%w: group %s has no committed offsets", ErrNotFound, group)
		}
	}
	states, err := partitionStates(ctx, cl.Adm, s, selection, committed)
	if err != nil {
		return nil, err
	}
	res := plan(s, states)
	res.DryRun = req.DryRun
	if req.DryRun || len(res.Offsets) == 0 {
		return res, nil
	}
	if err := commit(ctx, cl, group, share, res); err != nil {
		return nil, err
	}
	return res, nil
}

// partitionStates reads the offsets of the chosen partitions that the strategy needs.
func partitionStates(ctx context.Context, adm *kadm.Client, s strategy, selection []TopicSelection,
	committed partitionOffsets) ([]partitionState, error) {
	topics := make([]string, 0, len(selection))
	for _, t := range selection {
		topics = append(topics, t.Topic)
	}
	starts, err := listed(adm.ListStartOffsets(ctx, topics...))
	if err != nil {
		return nil, err
	}
	ends, err := listed(adm.ListEndOffsets(ctx, topics...))
	if err != nil {
		return nil, err
	}
	atTime := partitionOffsets{}
	if s.to == ToTimestamp || s.to == ToDuration {
		if atTime, err = listed(adm.ListOffsetsAfterMilli(ctx, s.at, topics...)); err != nil {
			return nil, err
		}
	}
	var states []partitionState
	for _, t := range selection {
		parts := t.Partitions
		if len(parts) == 0 {
			parts = slices.Sorted(maps.Keys(ends[t.Topic]))
		}
		for _, p := range parts {
			end, ok := ends.lookup(t.Topic, p)
			if !ok {
				return nil, fmt.Errorf("%w: partition %d of topic %s does not exist", ErrBadRequest, p, t.Topic)
			}
			st := partitionState{topic: t.Topic, partition: p, committed: -1, start: starts[t.Topic][p], end: end, atTime: end}
			if at, ok := committed.lookup(t.Topic, p); ok {
				st.committed = at
			}
			if at, ok := atTime.lookup(t.Topic, p); ok {
				st.atTime = at
			}
			states = append(states, st)
		}
	}
	slices.SortFunc(states, func(a, b partitionState) int { return byPartition(a.topic, a.partition, b.topic, b.partition) })
	return states, nil
}

// listed turns listed offsets into offsets per topic and partition.
func listed(offsets kadm.ListedOffsets, err error) (partitionOffsets, error) {
	if err != nil {
		return nil, err
	}
	out := partitionOffsets{}
	var firstErr error
	offsets.Each(func(o kadm.ListedOffset) {
		switch {
		case firstErr != nil:
		case errors.Is(o.Err, kerr.UnknownTopicOrPartition):
			firstErr = fmt.Errorf("%w: topic %s does not exist", ErrNotFound, o.Topic)
		case o.Err != nil:
			firstErr = fmt.Errorf("partition %d of %s: %w", o.Partition, o.Topic, o.Err)
		default:
			out.set(o.Topic, o.Partition, o.Offset)
		}
	})
	if firstErr != nil {
		return nil, firstErr
	}
	return out, nil
}

// commit commits the planned offsets and records the error of every partition.
func commit(ctx context.Context, cl *kafka.Client, group string, share bool, res *ResetResult) error {
	offsets := kadm.Offsets{}
	for _, c := range res.Offsets {
		offsets.AddOffset(c.Topic, c.Partition, c.To, -1)
	}
	errs := map[string]map[int32]error{}
	if share {
		resp, err := cl.Adm.AlterShareGroupOffsets(ctx, group, offsets)
		if err != nil {
			return err
		}
		errs = resp
	} else {
		resp, err := cl.Adm.CommitOffsets(ctx, group, offsets)
		if err != nil {
			return err
		}
		resp.Each(func(o kadm.OffsetResponse) {
			if errs[o.Topic] == nil {
				errs[o.Topic] = map[int32]error{}
			}
			errs[o.Topic][o.Partition] = o.Err
		})
	}
	for i := range res.Offsets {
		c := &res.Offsets[i]
		perr, answered := errs[c.Topic][c.Partition]
		if !answered {
			perr = errNoAnswer
		}
		if perr == nil {
			continue
		}
		c.Error = perr.Error()
		res.Failed++
		if res.firstErr == nil && !membersError(perr) {
			res.firstErr = perr
		}
	}
	return nil
}

// membersError reports whether Kafka refused a commit because the group has members.
func membersError(err error) bool {
	for _, target := range []error{kerr.UnknownMemberID, kerr.IllegalGeneration, kerr.RebalanceInProgress,
		kerr.FencedMemberEpoch, kerr.StaleMemberEpoch, kerr.NonEmptyGroup} {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

// Err returns the error to answer with when Kafka committed nothing: ErrGroupActive when members
// of the group were in the way, otherwise the first error of a partition.
func (r *ResetResult) Err() error {
	switch {
	case r.Failed == 0 || r.Failed < len(r.Offsets):
		return nil
	case r.firstErr != nil:
		return r.firstErr
	default:
		return ErrGroupActive
	}
}
