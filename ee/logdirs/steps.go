// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package logdirs

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/brokerium/brokerium/internal/nodes"
	"github.com/brokerium/brokerium/internal/ops"
	"github.com/brokerium/brokerium/internal/store"
)

// waitAgentArgs wait until the agent of a node reports data directories; Command gives them to
// the host.
type waitAgentArgs struct {
	Node           string   `json:"node"`
	Name           string   `json:"name"`
	Dirs           []string `json:"dirs"`
	Command        string   `json:"command,omitempty"`
	TimeoutSeconds int      `json:"timeoutSeconds,omitempty"`
}

// saveArgs set the data directories in log.dirs of the node of a broker. Retired directories
// must hold no replicas of the broker before they leave log.dirs.
type saveArgs struct {
	Node     string   `json:"node"`
	BrokerID int32    `json:"brokerId"`
	Dirs     []string `json:"dirs"`
	Retired  []string `json:"retired,omitempty"`
}

// throttleArgs limit the moves between the log directories of a broker; no rate removes the
// limit.
type throttleArgs struct {
	BrokerID        int32 `json:"brokerId"`
	RateBytesPerSec int64 `json:"rateBytesPerSec,omitempty"`
}

// moveArgs move the replicas of a broker off the directories of From to those of To.
type moveArgs struct {
	BrokerID       int32    `json:"brokerId"`
	From           []string `json:"from"`
	To             []string `json:"to"`
	TimeoutSeconds int      `json:"timeoutSeconds,omitempty"`
}

func decode[T any](raw json.RawMessage) (T, error) {
	var v T
	err := json.Unmarshal(raw, &v)
	return v, err
}

func timeoutOf(seconds int, fallback time.Duration) time.Duration {
	if seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	return fallback
}

func sleep(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// unreported are the directories of dirs that the agent of n does not report as data
// directories.
func unreported(n *store.Node, dirs []string) []string {
	reported, _ := nodes.ReportedPaths(n)
	var out []string
	for _, d := range dirs {
		if !slices.Contains(reported.DataDirs, d) {
			out = append(out, d)
		}
	}
	return out
}

func (s *Service) stepWaitAgent(ctx context.Context, x *ops.Exec, raw json.RawMessage) (any, error) {
	a, err := decode[waitAgentArgs](raw)
	if err != nil {
		return nil, err
	}
	timeout := timeoutOf(a.TimeoutSeconds, 24*time.Hour)
	deadline := time.Now().Add(timeout)
	for {
		n, err := s.Nodes.GetNode(ctx, a.Node)
		if err != nil {
			return nil, err
		}
		missing := unreported(n, a.Dirs)
		if len(missing) == 0 {
			return map[string]any{"reported": a.Dirs}, nil
		}
		x.Progress(map[string]any{"waitingFor": missing, "command": a.Command})
		if time.Now().After(deadline) {
			return map[string]any{"missing": missing}, fmt.Errorf("the agent of %s does not report %s after %s; run this command on the host: %s",
				a.Name, strings.Join(missing, ", "), timeout, a.Command)
		}
		if err := sleep(ctx, s.every()); err != nil {
			return nil, err
		}
	}
}

func (s *Service) stepSave(ctx context.Context, x *ops.Exec, raw json.RawMessage) (any, error) {
	a, err := decode[saveArgs](raw)
	if err != nil {
		return nil, err
	}
	if len(a.Retired) > 0 {
		dirs, err := describe(ctx, s.adminOf(x), a.BrokerID)
		if err != nil {
			return nil, err
		}
		if err := checkDirs(dirs, a.Retired); err != nil {
			return nil, err
		}
		if p := progressOf(dirs, a.Retired); p.Left > 0 {
			return map[string]any{"left": p.Left}, fmt.Errorf("%d replica(s) of broker %d are in %s again, where Kafka placed them after "+
				"the move; plan move-log-dirs again", p.Left, a.BrokerID, strings.Join(a.Retired, ", "))
		}
	}
	n, err := s.Nodes.GetNode(ctx, a.Node)
	if err != nil {
		return nil, err
	}
	if missing := unreported(n, a.Dirs); len(missing) > 0 {
		return nil, fmt.Errorf("the agent of %s does not report %s", n.Name, strings.Join(missing, ", "))
	}
	if err := s.Nodes.SetNodeLogDirs(ctx, n.ID, a.Dirs); err != nil {
		return nil, err
	}
	return map[string]any{"node": n.Name, "logDirs": a.Dirs}, nil
}

func (s *Service) stepThrottle(ctx context.Context, x *ops.Exec, raw json.RawMessage) (any, error) {
	a, err := decode[throttleArgs](raw)
	if err != nil {
		return nil, err
	}
	if err := setThrottle(ctx, s.adminOf(x), a.BrokerID, a.RateBytesPerSec); err != nil {
		return nil, err
	}
	return map[string]any{"brokerId": a.BrokerID, ThrottleKey: a.RateBytesPerSec}, nil
}

func (s *Service) stepClearThrottle(ctx context.Context, x *ops.Exec, raw json.RawMessage) (any, error) {
	a, err := decode[throttleArgs](raw)
	if err != nil {
		return nil, err
	}
	if err := setThrottle(ctx, s.adminOf(x), a.BrokerID, 0); err != nil {
		return nil, err
	}
	return map[string]any{"brokerId": a.BrokerID, "removed": ThrottleKey}, nil
}

func (s *Service) stepMove(ctx context.Context, x *ops.Exec, raw json.RawMessage) (any, error) {
	a, err := decode[moveArgs](raw)
	if err != nil {
		return nil, err
	}
	adm := s.adminOf(x)
	dirs, err := describe(ctx, adm, a.BrokerID)
	if err != nil {
		return nil, err
	}
	moves, err := planMoves(dirs, a.From, a.To)
	if err != nil {
		return nil, err
	}
	if err := startMoves(ctx, adm, a.BrokerID, moves); err != nil {
		return nil, err
	}
	targets := map[string]int{}
	var size int64
	for _, m := range moves {
		targets[m.Dir]++
		size += m.Size
	}
	return map[string]any{"started": len(moves), "bytes": size, "targets": targets}, nil
}

// stepWaitMoves waits until the directories of From hold no replicas of the broker, no future
// replica is left and every partition of the broker is in sync. Replicas that Kafka places in
// those directories meanwhile are moved too.
func (s *Service) stepWaitMoves(ctx context.Context, x *ops.Exec, raw json.RawMessage) (any, error) {
	a, err := decode[moveArgs](raw)
	if err != nil {
		return nil, err
	}
	adm := s.adminOf(x)
	timeout := timeoutOf(a.TimeoutSeconds, 6*time.Hour)
	deadline := time.Now().Add(timeout)
	started := 0
	for {
		dirs, err := describe(ctx, adm, a.BrokerID)
		if err != nil {
			return nil, err
		}
		moves, err := planMoves(dirs, a.From, a.To)
		if err != nil {
			return nil, err
		}
		if err := startMoves(ctx, adm, a.BrokerID, moves); err != nil {
			return nil, err
		}
		started += len(moves)
		p := progressOf(dirs, a.From)
		behind, err := outOfSync(ctx, adm, a.BrokerID)
		if err != nil {
			return nil, err
		}
		if p.Left == 0 && p.Moving == 0 && behind == 0 {
			return map[string]any{"empty": a.From, "startedWhileWaiting": started}, nil
		}
		state := map[string]any{"left": p.Left, "leftBytes": p.LeftBytes, "moving": p.Moving, "outOfSync": behind}
		x.Progress(state)
		if time.Now().After(deadline) {
			return state, fmt.Errorf("after %s, %d replica(s) of broker %d are still in %s, %d move(s) are running and %d partition(s) are out of sync",
				timeout, p.Left, a.BrokerID, strings.Join(a.From, ", "), p.Moving, behind)
		}
		if err := sleep(ctx, s.every()); err != nil {
			return nil, err
		}
	}
}
