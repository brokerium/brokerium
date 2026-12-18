// SPDX-License-Identifier: LicenseRef-Brokerium-Commercial

//go:build enterprise

package problems

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/brokerium/brokerium/ee/monitoring/exposition"
	"github.com/brokerium/brokerium/internal/cluster"
	"github.com/brokerium/brokerium/internal/edition"
)

type licensed bool

func (l licensed) Allows(feature string) bool        { return bool(l) && feature == edition.Problems }
func (licensed) Info() *edition.LicenseInfo          { return nil }
func (licensed) Clear(context.Context, string) error { return errors.New("not implemented") }
func (licensed) Set(context.Context, string, string) (*edition.LicenseInfo, error) {
	return nil, errors.New("not implemented")
}

// The test replaces the process-wide license manager and therefore does not run in parallel.
func TestMetrics(t *testing.T) {
	t.Cleanup(func() { edition.SetManager(nil) })
	v := view(brokers(3), topic("orders", 1, 3, "2"), topic("payments", 1, 3, "1"), topic("audit", 1, 3, "1"))
	st := &fakeStore{}
	views := &fakeViews{views: []*cluster.View{v}}
	s := newService(st, views, slog.New(slog.DiscardHandler))
	s.now = func() time.Time { return testNow }
	ctx := t.Context()
	problems, _, err := s.Problems(ctx, "c1")
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range problems {
		if p.Code == "topic-rf-one" && p.Object.ID == "audit" {
			if _, err := st.MuteProblem(ctx, "c1", p.key(), testNow.Add(time.Hour), testNow); err != nil {
				t.Fatal(err)
			}
		}
	}

	edition.SetManager(licensed(false))
	if got := s.collectMetrics(ctx); got != nil {
		t.Errorf("metrics without a license: %+v", got)
	}

	edition.SetManager(licensed(true))
	ctx2, cancel := context.WithCancel(ctx)
	defer cancel()
	s.Start(ctx2)
	var out bytes.Buffer
	if err := exposition.Write(&out, exposition.Default.Gather(ctx)); err != nil {
		t.Fatal(err)
	}
	want := `# HELP brokerium_cluster_problems Problems of the cluster with a code and a severity, without the muted ones.
# TYPE brokerium_cluster_problems gauge
brokerium_cluster_problems{cluster="lab",code="topic-rf-below-min-isr",severity="critical"} 1
brokerium_cluster_problems{cluster="lab",code="topic-rf-one",severity="warning"} 1
`
	if got := out.String(); !strings.Contains(got, want) {
		t.Errorf("GET /metrics without the muted problem:\n%s\nwant\n%s", got, want)
	}
}
