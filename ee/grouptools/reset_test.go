// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package grouptools

import (
	"errors"
	"math"
	"slices"
	"strings"
	"testing"
	"time"
)

func ptr[T any](v T) *T { return &v }

func TestNewStrategy(t *testing.T) {
	t.Parallel()
	now := time.UnixMilli(1_700_000_000_000)
	tests := []struct {
		name    string
		req     ResetRequest
		want    strategy
		wantErr string
	}{
		{"earliest", ResetRequest{To: ToEarliest}, strategy{to: ToEarliest}, ""},
		{"latest", ResetRequest{To: ToLatest}, strategy{to: ToLatest}, ""},
		{"timestamp", ResetRequest{To: ToTimestamp, Timestamp: ptr(int64(1_600_000_000_000))},
			strategy{to: ToTimestamp, at: 1_600_000_000_000}, ""},
		{"timestamp 0", ResetRequest{To: ToTimestamp, Timestamp: ptr(int64(0))}, strategy{to: ToTimestamp}, ""},
		{"offset", ResetRequest{To: ToOffset, Offset: ptr(int64(42))}, strategy{to: ToOffset, offset: 42}, ""},
		{"shift back", ResetRequest{To: ToShift, Shift: ptr(int64(-100))}, strategy{to: ToShift, shift: -100}, ""},
		{"shift forward", ResetRequest{To: ToShift, Shift: ptr(int64(5))}, strategy{to: ToShift, shift: 5}, ""},
		{"one hour back", ResetRequest{To: ToDuration, Duration: "1h"},
			strategy{to: ToDuration, at: now.Add(-time.Hour).UnixMilli()}, ""},
		{"a duration before 1970", ResetRequest{To: ToDuration, Duration: "500000h"}, strategy{to: ToDuration}, ""},
		{"unknown strategy", ResetRequest{To: "middle"}, strategy{}, "to must be earliest"},
		{"no strategy", ResetRequest{}, strategy{}, "to must be earliest"},
		{"timestamp missing", ResetRequest{To: ToTimestamp}, strategy{}, "timestamp must be"},
		{"negative timestamp", ResetRequest{To: ToTimestamp, Timestamp: ptr(int64(-2))}, strategy{}, "timestamp must be"},
		{"offset missing", ResetRequest{To: ToOffset}, strategy{}, "offset must be"},
		{"negative offset", ResetRequest{To: ToOffset, Offset: ptr(int64(-1))}, strategy{}, "offset must be"},
		{"shift missing", ResetRequest{To: ToShift}, strategy{}, "shift must be"},
		{"shift by 0", ResetRequest{To: ToShift, Shift: ptr(int64(0))}, strategy{}, "shift must be"},
		{"duration missing", ResetRequest{To: ToDuration}, strategy{}, "duration must be"},
		{"duration in days", ResetRequest{To: ToDuration, Duration: "2d"}, strategy{}, "duration must be"},
		{"negative duration", ResetRequest{To: ToDuration, Duration: "-1h"}, strategy{}, "duration must be"},
		{"parameter of another strategy", ResetRequest{To: ToEarliest, Shift: ptr(int64(3))}, strategy{},
			"shift does not apply to to=earliest"},
		{"two parameters", ResetRequest{To: ToShift, Shift: ptr(int64(3)), Duration: "1h"}, strategy{},
			"duration does not apply to to=shift"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := newStrategy(tt.req, now)
			if tt.wantErr != "" {
				if !errors.Is(err, ErrBadRequest) || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("newStrategy = %v, want ErrBadRequest with %q", err, tt.wantErr)
				}
				return
			}
			if err != nil || got != tt.want {
				t.Fatalf("newStrategy = %+v, %v; want %+v", got, err, tt.want)
			}
		})
	}
}

func TestTarget(t *testing.T) {
	t.Parallel()
	// The log of the partition holds the offsets 100 to 199; the group committed 150.
	p := partitionState{topic: "orders", partition: 0, committed: 150, start: 100, end: 200, atTime: 170}
	uncommitted := p
	uncommitted.committed = -1
	tests := []struct {
		name    string
		s       strategy
		p       partitionState
		to      int64
		clamped bool
		skipped bool
	}{
		{"earliest", strategy{to: ToEarliest}, p, 100, false, false},
		{"latest", strategy{to: ToLatest}, p, 200, false, false},
		{"timestamp", strategy{to: ToTimestamp}, p, 170, false, false},
		{"duration", strategy{to: ToDuration}, p, 170, false, false},
		{"timestamp after the last record", strategy{to: ToTimestamp}, partitionState{start: 100, end: 200, atTime: 200}, 200, false, false},
		{"offset", strategy{to: ToOffset, offset: 120}, p, 120, false, false},
		{"offset before the start", strategy{to: ToOffset, offset: 3}, p, 100, true, false},
		{"offset past the end", strategy{to: ToOffset, offset: 900}, p, 200, true, false},
		{"shift back", strategy{to: ToShift, shift: -30}, p, 120, false, false},
		{"shift forward", strategy{to: ToShift, shift: 30}, p, 180, false, false},
		{"shift back to the start exactly", strategy{to: ToShift, shift: -50}, p, 100, false, false},
		{"shift back past the start", strategy{to: ToShift, shift: -51}, p, 100, true, false},
		{"shift forward to the end exactly", strategy{to: ToShift, shift: 50}, p, 200, false, false},
		{"shift forward past the end", strategy{to: ToShift, shift: 51}, p, 200, true, false},
		{"shift forward by the largest number", strategy{to: ToShift, shift: math.MaxInt64}, p, 200, true, false},
		{"shift back by the smallest number", strategy{to: ToShift, shift: math.MinInt64}, p, 100, true, false},
		{"shift without a committed offset", strategy{to: ToShift, shift: -5}, uncommitted, 0, false, true},
		{"earliest without a committed offset", strategy{to: ToEarliest}, uncommitted, 100, false, false},
		{"shift in an empty log", strategy{to: ToShift, shift: -5}, partitionState{committed: 0}, 0, true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			to, clamped, skip := tt.s.target(tt.p)
			if (skip != "") != tt.skipped {
				t.Fatalf("skip = %q, want skipped %v", skip, tt.skipped)
			}
			if !tt.skipped && (to != tt.to || clamped != tt.clamped) {
				t.Fatalf("target = %d (clamped %v), want %d (clamped %v)", to, clamped, tt.to, tt.clamped)
			}
		})
	}
}

func TestLag(t *testing.T) {
	t.Parallel()
	tests := []struct {
		offset, start, end, want int64
	}{
		{150, 100, 200, 50},
		{200, 100, 200, 0},
		{-1, 100, 200, 100},
		{20, 100, 200, 100},
		{250, 100, 200, 0},
		{0, 0, 0, 0},
	}
	for _, tt := range tests {
		if got := lag(tt.offset, tt.start, tt.end); got != tt.want {
			t.Errorf("lag(%d, %d, %d) = %d, want %d", tt.offset, tt.start, tt.end, got, tt.want)
		}
	}
}

func TestPlan(t *testing.T) {
	t.Parallel()
	states := []partitionState{
		{topic: "orders", partition: 0, committed: 150, start: 100, end: 200},
		{topic: "orders", partition: 1, committed: -1, start: 0, end: 40},
		{topic: "payments", partition: 0, committed: 10, start: 0, end: 10},
	}
	res := plan(strategy{to: ToShift, shift: -20}, states)
	want := []OffsetChange{
		{Topic: "orders", Partition: 0, From: 150, To: 130, Start: 100, End: 200, LagBefore: 50, LagAfter: 70},
		{Topic: "payments", Partition: 0, From: 10, To: 0, Start: 0, End: 10, LagBefore: 0, LagAfter: 10, Clamped: true},
	}
	if !slices.Equal(res.Offsets, want) {
		t.Fatalf("offsets =\n%+v\nwant\n%+v", res.Offsets, want)
	}
	if len(res.Skipped) != 1 || res.Skipped[0].Topic != "orders" || res.Skipped[0].Partition != 1 {
		t.Errorf("skipped = %+v", res.Skipped)
	}
	if res.LagBefore != 50 || res.LagAfter != 80 {
		t.Errorf("lag %d -> %d, want 50 -> 80", res.LagBefore, res.LagAfter)
	}

	latest := plan(strategy{to: ToLatest}, states)
	if len(latest.Offsets) != 3 || latest.LagBefore != 90 || latest.LagAfter != 0 || len(latest.Skipped) != 0 {
		t.Errorf("reset to latest = %+v", latest)
	}
}

func TestResetErr(t *testing.T) {
	t.Parallel()
	two := []OffsetChange{{Topic: "orders"}, {Topic: "orders", Partition: 1}}
	if err := (&ResetResult{Offsets: two}).Err(); err != nil {
		t.Errorf("no failures: %v", err)
	}
	if err := (&ResetResult{Offsets: two, Failed: 1}).Err(); err != nil {
		t.Errorf("one of two failed: %v", err)
	}
	if err := (&ResetResult{Offsets: two, Failed: 2}).Err(); !errors.Is(err, ErrGroupActive) {
		t.Errorf("both refused because of members: %v", err)
	}
	other := errors.New("broken")
	if err := (&ResetResult{Offsets: two, Failed: 2, firstErr: other}).Err(); !errors.Is(err, other) {
		t.Errorf("both failed: %v", err)
	}
}
