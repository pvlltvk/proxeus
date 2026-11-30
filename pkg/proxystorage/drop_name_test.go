package proxystorage

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/promqltest"
)

// TestDropsMetricNameMatchesEngine evaluates expressions on the embedded
// engine, with and without delayed name removal, and checks that
// dropsMetricName predicts whether the result carries a metric name. Every
// function the parser knows must appear, so a Prometheus upgrade that adds one
// fails here until it is classified.
func TestDropsMetricNameMatchesEngine(t *testing.T) {
	parser.EnableExperimentalFunctions = true
	t.Cleanup(func() { parser.EnableExperimentalFunctions = false })

	st := promqltest.LoadedStorage(t, "load 1m\n\tx{job=\"a\"} 1+1x20")
	t.Cleanup(func() { st.Close() })

	exprs := []string{
		// instant vector in, vector out
		`abs(x)`, `acos(x)`, `acosh(x)`, `asin(x)`, `asinh(x)`, `atan(x)`, `atanh(x)`, `ceil(x)`,
		`cos(x)`, `cosh(x)`, `deg(x)`, `exp(x)`, `floor(x)`, `ln(x)`, `log10(x)`, `log2(x)`, `rad(x)`,
		`sgn(x)`, `sin(x)`, `sinh(x)`, `sqrt(x)`, `tan(x)`, `tanh(x)`, `timestamp(x)`,
		`day_of_month(x)`, `days_in_month(x)`, `day_of_week(x)`, `day_of_year(x)`, `hour(x)`,
		`minute(x)`, `month(x)`, `year(x)`,
		`clamp(x, 0, 100)`, `clamp_max(x, 100)`, `clamp_min(x, 0)`, `round(x, 5)`, `round(x)`,
		// range vector in
		`avg_over_time(x[5m])`, `changes(x[5m])`, `count_over_time(x[5m])`, `delta(x[5m])`,
		`deriv(x[5m])`, `double_exponential_smoothing(x[5m], 0.5, 0.5)`, `idelta(x[5m])`,
		`increase(x[5m])`, `irate(x[5m])`, `last_over_time(x[5m])`, `mad_over_time(x[5m])`,
		`max_over_time(x[5m])`, `min_over_time(x[5m])`, `predict_linear(x[5m], 60)`,
		`present_over_time(x[5m])`, `quantile_over_time(0.9, x[5m])`, `rate(x[5m])`,
		`resets(x[5m])`, `stddev_over_time(x[5m])`, `stdvar_over_time(x[5m])`,
		`sum_over_time(x[5m])`, `ts_of_last_over_time(x[5m])`, `ts_of_max_over_time(x[5m])`,
		`ts_of_min_over_time(x[5m])`,
		// functions on the series list
		`label_replace(x, "a", "b", "", "")`, `label_join(x, "a", ",", "job")`,
		`sort(x)`, `sort_desc(x)`, `sort_by_label(x, "job")`, `sort_by_label_desc(x, "job")`,
		`info(x)`,
		// nesting, subqueries, operators
		`label_replace(rate(x[5m]), "a", "b", "", "")`,
		`label_replace(last_over_time(x[5m]), "a", "b", "", "")`,
		`label_replace(x, "__name__", "y", "", "")`,
		`label_join(x, "__name__", ",", "job")`,
		`sort(label_replace(x, "__name__", "y", "", ""))`,
		`round(last_over_time(x[5m]))`,
		`sort(round(x))`,
		`last_over_time(x[5m:1m])`,
		`last_over_time(rate(x[5m])[10m:1m])`,
		`last_over_time(last_over_time(x[5m])[10m:1m])`,
		`(last_over_time(x[5m]))`,
		`-x`, `+x`, `sort(-x)`, `sort(x * 2)`, `sort(2 * x)`, `sort(x > 0)`, `sort(0 < x)`,
		`sort(x > bool 0)`, `sort(x and x)`,
	}
	// Not observable on a float series: histogram functions return nothing,
	// scalar() and vector() produce no series of the input's.
	unobservable := map[string]bool{
		"histogram_avg": true, "histogram_count": true, "histogram_fraction": true,
		"histogram_quantile": true, "histogram_stddev": true, "histogram_stdvar": true,
		"histogram_sum": true, "absent": true, "absent_over_time": true, "pi": true,
		"scalar": true, "time": true, "vector": true,
	}

	covered := map[string]bool{}
	for _, e := range exprs {
		parsed, err := parser.ParseExpr(e)
		if err != nil {
			t.Fatalf("%s: %v", e, err)
		}
		parser.Inspect(context.Background(), &parser.EvalStmt{Expr: parsed}, func(n parser.Node, _ []parser.Node) error { //nolint:errcheck
			if c, ok := n.(*parser.Call); ok {
				covered[c.Func.Name] = true
			}
			return nil
		}, nil)
	}
	for name := range parser.Functions {
		if !covered[name] && !unobservable[name] {
			t.Errorf("function %s is not classified", name)
		}
	}

	for _, delayed := range []bool{false, true} {
		eng := promql.NewEngine(promql.EngineOpts{
			MaxSamples:               1e6,
			Timeout:                  10 * time.Second,
			LookbackDelta:            5 * time.Minute,
			EnableDelayedNameRemoval: delayed,
		})
		for _, e := range exprs {
			t.Run(e, func(t *testing.T) {
				if delayed && e == `last_over_time(rate(x[5m])[10m:1m])` {
					t.Skip("delayed name removal loses DropName across a subquery; proxeus runs the engine without it")
				}
				parsed, err := parser.ParseExpr(e)
				if err != nil {
					t.Fatal(err)
				}
				q, err := eng.NewInstantQuery(context.Background(), st, nil, e, time.Unix(600, 0))
				if err != nil {
					t.Fatal(err)
				}
				res := q.Exec(context.Background())
				if res.Err != nil {
					t.Fatal(res.Err)
				}
				vec, err := res.Vector()
				if err != nil {
					t.Fatal(err)
				}
				if len(vec) == 0 {
					t.Fatal("no series to observe")
				}
				for _, s := range vec {
					if got, want := s.Metric.Has(model.MetricNameLabel), !dropsMetricName(parsed); got != want {
						t.Errorf("delayed=%v: engine result %v has name = %v, dropsMetricName says name = %v", delayed, s.Metric, got, want)
					}
				}
			})
		}
	}
}
