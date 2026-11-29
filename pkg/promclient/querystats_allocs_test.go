//go:build !race

// Race instrumentation changes the allocation counts, so these run only
// without -race.

package promclient

import (
	"context"
	"testing"
	"time"

	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"

	"github.com/sirupsen/logrus"
)

// baseAllocsCrossGroupMerge is the per-call count of the same test run on
// ac4c27b9, the parent of the first query-trace commit. AllocsPerRun is
// deterministic at GOMAXPROCS(1); a count that moves without a change here
// points at the merge path, not at noise.
const (
	baseAllocsCrossGroupQueryRange = 128
	baseAllocsCrossGroupGetValue   = 117
)

func allocsOverlapStream(group string, ts ...int64) *model.SampleStream {
	vals := make([]model.SamplePair, len(ts))
	for i, t := range ts {
		vals[i] = model.SamplePair{Timestamp: model.Time(t), Value: 1}
	}
	return &model.SampleStream{
		Metric: model.Metric{"__name__": "cpu", "instance": "x", "server_group": model.LabelValue(group)},
		Values: vals,
	}
}

func allocsOverlapMulti(t *testing.T) *MultiAPI {
	t.Helper()
	// g0 has a hole at 3000..4000 that g1 fills, so both the dedup and the
	// gap-fill path run.
	g0 := allocsOverlapStream("g0", 1000, 2000, 5000)
	g1 := allocsOverlapStream("g1", 1000, 2000, 3000, 4000, 5000)
	mk := func(s *model.SampleStream) *stubAPI {
		return &stubAPI{
			queryRange: func(string, v1.Range) model.Value { return model.Matrix{s} },
			getValue:   func() model.Value { return model.Matrix{s} },
		}
	}
	backends := []CrossGroupBackend{
		{API: mk(g0), Name: "g0", Labels: model.LabelSet{"server_group": "g0"}},
		{API: mk(g1), Name: "g1", Labels: model.LabelSet{"server_group": "g1"}},
	}
	return newCrossGroupForTest(t, backends, CrossGroupOpts{FillGaps: true, Gap: 1500})
}

func TestQueryStatsCrossGroupMergeAllocsWithoutRecorderMatchBase(t *testing.T) {
	// Debug logging (set by other tests in this package) allocates; the base
	// counts were taken at the default level.
	level := logrus.GetLevel()
	logrus.SetLevel(logrus.InfoLevel)
	t.Cleanup(func() { logrus.SetLevel(level) })

	m := allocsOverlapMulti(t)
	ctx := context.Background()
	r := v1.Range{Start: time.Unix(1, 0), End: time.Unix(5, 0), Step: time.Second}

	for _, tc := range []struct {
		name string
		want float64
		run  func() error
	}{
		{"QueryRange", baseAllocsCrossGroupQueryRange, func() error {
			mat, err := SeriesSetToMatrix(m.QueryRange(ctx, "cpu", r))
			if err == nil && (len(mat) != 1 || len(mat[0].Values) != 5) {
				t.Fatalf("merge result = %v, want one series with the gap filled", mat)
			}
			return err
		}},
		{"GetValue", baseAllocsCrossGroupGetValue, func() error {
			ss := m.GetValue(ctx, time.Unix(1, 0), time.Unix(5, 0), nil)
			for ss.Next() {
			}
			return ss.Err()
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := testing.AllocsPerRun(100, func() {
				if err := tc.run(); err != nil {
					t.Fatal(err)
				}
			})
			t.Logf("allocs/run = %v", got)
			if got != tc.want {
				t.Fatalf("%s without recorder: %v allocs/run, want %v (the count on base ac4c27b9)", tc.name, got, tc.want)
			}
		})
	}
}
