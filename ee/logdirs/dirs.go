// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package logdirs

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"

	"github.com/twmb/franz-go/pkg/kadm"
)

// replica is the replica of a partition in a log directory of a broker. A future replica is the
// copy that AlterReplicaLogDirs fills; it replaces the current one once it has caught up.
type replica struct {
	Topic     string
	Partition int32
	Size      int64
	Future    bool
}

func (r replica) key() string { return r.Topic + "-" + strconv.Itoa(int(r.Partition)) }

// logDir is a log directory of a broker as DescribeLogDirs reports it.
type logDir struct {
	// Usable is the free space of its volume; -1 when the broker does not report it.
	Usable   int64
	Replicas []replica
	Err      error
}

// describe reads the log directories of a broker.
func describe(ctx context.Context, adm admin, broker int32) (map[string]logDir, error) {
	resp, err := adm.DescribeBrokerLogDirs(ctx, broker, nil)
	if err != nil {
		return nil, fmt.Errorf("describing the log directories of broker %d: %w", broker, err)
	}
	out := make(map[string]logDir, len(resp))
	for dir, d := range resp {
		ld := logDir{Usable: d.UsableBytes, Err: d.Err}
		for topic, parts := range d.Topics {
			for p, rp := range parts {
				ld.Replicas = append(ld.Replicas, replica{Topic: topic, Partition: p, Size: rp.Size, Future: rp.IsFuture})
			}
		}
		out[dir] = ld
	}
	return out, nil
}

// checkDirs fails for directories that the broker reports as offline. Directories it does not
// report hold no replicas.
func checkDirs(dirs map[string]logDir, names []string) error {
	for _, d := range names {
		if ld, ok := dirs[d]; ok && ld.Err != nil {
			return fmt.Errorf("the log directory %s is offline: %w", d, ld.Err)
		}
	}
	return nil
}

// move is a replica to move to another log directory of its broker.
type move struct {
	replica
	Dir string
}

// planMoves chooses a directory of to for every current replica in a directory of from that is
// not on its way to one of them yet: the largest replicas first, each to the directory with the
// most free space left, or with the least data when the broker does not report free space.
func planMoves(dirs map[string]logDir, from, to []string) ([]move, error) {
	if err := checkDirs(dirs, append(slices.Clone(from), to...)); err != nil {
		return nil, err
	}
	if len(to) == 0 {
		return nil, errors.New("no log directory receives the replicas")
	}
	moving := map[string]bool{}
	for _, d := range to {
		for _, r := range dirs[d].Replicas {
			if r.Future {
				moving[r.key()] = true
			}
		}
	}
	var todo []replica
	for _, d := range from {
		for _, r := range dirs[d].Replicas {
			if !r.Future && !moving[r.key()] {
				todo = append(todo, r)
			}
		}
	}
	slices.SortFunc(todo, func(a, b replica) int {
		return cmp.Or(cmp.Compare(b.Size, a.Size), cmp.Compare(a.Topic, b.Topic), cmp.Compare(a.Partition, b.Partition))
	})
	room := make(map[string]int64, len(to))
	free := true
	for _, d := range to {
		ld, ok := dirs[d]
		free = free && ok && ld.Usable >= 0
		room[d] = ld.Usable
	}
	if !free {
		for _, d := range to {
			room[d] = 0
			for _, r := range dirs[d].Replicas {
				room[d] -= r.Size
			}
		}
	}
	moves := make([]move, 0, len(todo))
	for _, r := range todo {
		best := ""
		for _, d := range to {
			if best == "" || room[d] > room[best] {
				best = d
			}
		}
		room[best] -= r.Size
		moves = append(moves, move{replica: r, Dir: best})
	}
	return moves, nil
}

// startMoves asks the broker to move replicas to other log directories; the errors of single
// partitions are joined.
func startMoves(ctx context.Context, adm admin, broker int32, moves []move) error {
	if len(moves) == 0 {
		return nil
	}
	var req kadm.AlterReplicaLogDirsReq
	for _, m := range moves {
		var set kadm.TopicsSet
		set.Add(m.Topic, m.Partition)
		req.Add(m.Dir, set)
	}
	resp, err := adm.AlterBrokerReplicaLogDirs(ctx, broker, req)
	if err != nil {
		return fmt.Errorf("moving replicas of broker %d: %w", broker, err)
	}
	var errs []error
	for _, topic := range slices.Sorted(maps.Keys(resp)) {
		for _, p := range slices.Sorted(maps.Keys(resp[topic])) {
			if r := resp[topic][p]; r.Err != nil {
				errs = append(errs, fmt.Errorf("moving %s-%d to %s: %w", topic, p, r.Dir, r.Err))
			}
		}
	}
	return errors.Join(errs...)
}

// progress is what is left of the moves off some log directories of a broker.
type progress struct {
	// Left are the current replicas in those directories and their size.
	Left      int   `json:"left"`
	LeftBytes int64 `json:"leftBytes"`
	// Moving are the future replicas of the broker that have not replaced their current ones yet.
	Moving int `json:"moving"`
}

func progressOf(dirs map[string]logDir, from []string) progress {
	var p progress
	for _, d := range from {
		for _, r := range dirs[d].Replicas {
			if !r.Future {
				p.Left++
				p.LeftBytes += r.Size
			}
		}
	}
	for _, ld := range dirs {
		for _, r := range ld.Replicas {
			if r.Future {
				p.Moving++
			}
		}
	}
	return p
}

// setThrottle limits the moves between the log directories of a broker to rate bytes per
// second; a rate of zero removes the limit.
func setThrottle(ctx context.Context, adm admin, broker int32, rate int64) error {
	op := kadm.AlterConfig{Op: kadm.DeleteConfig, Name: ThrottleKey}
	if rate > 0 {
		v := strconv.FormatInt(rate, 10)
		op = kadm.AlterConfig{Op: kadm.SetConfig, Name: ThrottleKey, Value: &v}
	}
	resp, err := adm.AlterBrokerConfigs(ctx, []kadm.AlterConfig{op}, broker)
	if err != nil {
		return fmt.Errorf("%s of broker %d: %w", ThrottleKey, broker, err)
	}
	for _, r := range resp {
		if r.Err != nil {
			return fmt.Errorf("%s of broker %d: %w %s", ThrottleKey, broker, r.Err, r.ErrMessage)
		}
	}
	return nil
}

// outOfSync counts the partitions with a replica on the broker that is not in their ISR.
func outOfSync(ctx context.Context, adm admin, broker int32) (int, error) {
	m, err := adm.Metadata(ctx)
	if err != nil {
		return 0, fmt.Errorf("reading the partitions: %w", err)
	}
	n := 0
	for _, t := range m.Topics {
		for _, p := range t.Partitions {
			if slices.Contains(p.Replicas, broker) && !slices.Contains(p.ISR, broker) {
				n++
			}
		}
	}
	return n, nil
}
