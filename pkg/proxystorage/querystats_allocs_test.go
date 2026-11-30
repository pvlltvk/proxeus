//go:build !race

// Race instrumentation changes the allocation counts, so these run only
// without -race.

package proxystorage

import (
	"context"
	"testing"

	"github.com/prometheus/prometheus/promql/parser"

	"github.com/sirupsen/logrus"
)

// With no recorder in the context, NodeReplacer must allocate what it did
// before the query trace existed. The expected counts were measured on
// ac4c27b9 (the parent of the first query-trace commit), with the same test
// run in a worktree of that commit. They depend on the engine's parser and
// the stub backends, so a count that moves without a change here points at
// the code under test, not at noise: AllocsPerRun is deterministic at
// GOMAXPROCS(1).
func TestQueryStatsNodeReplacerAllocsWithoutRecorderMatchBase(t *testing.T) {
	// Debug logging (set by other tests in this package) allocates; the base
	// counts were taken at the default level.
	level := logrus.GetLevel()
	logrus.SetLevel(logrus.InfoLevel)
	t.Cleanup(func() { logrus.SetLevel(level) })

	for _, tc := range []struct {
		name, expr string
		exact      bool
		want       float64
	}{
		{"pushed aggregate", "sum by (job) (rate(x[5m]))", false, baseAllocsPushedAggregate},
		{"fallback call", "histogram_quantile(0.9, y_bucket)", false, baseAllocsFallbackCall},
		{"exact mode fallback", "sum(x)", true, baseAllocsExactFallback},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newQueryStatsSetup(t, queryStatsStubs(2), tc.exact, false)
			ctx := context.Background()

			got := testingAllocsPerNodeReplacer(t, s, ctx, tc.expr)
			t.Logf("allocs/run = %v", got)
			if got != tc.want {
				t.Fatalf("NodeReplacer(%s) without recorder: %v allocs/run, want %v (the count on base ac4c27b9)", tc.expr, got, tc.want)
			}
		})
	}
}

func testingAllocsPerNodeReplacer(t *testing.T, s *queryStatsSetup, ctx context.Context, expr string) float64 {
	t.Helper()
	return testing.AllocsPerRun(100, func() {
		parsed, err := parser.ParseExpr(expr)
		if err != nil {
			t.Fatal(err)
		}
		stmt := &parser.EvalStmt{Expr: parsed, Start: queryStatsNow, End: queryStatsNow}
		if _, err := s.ps.NodeReplacer(ctx, stmt, parsed, nil); err != nil {
			t.Fatal(err)
		}
	})
}

const (
	baseAllocsPushedAggregate = 157
	// 148 on ac4c27b9, plus the 11 allocations of stripping the metric name from
	// the two groups' results of a name-dropping call.
	baseAllocsFallbackCall  = 159
	baseAllocsExactFallback = 26
)
