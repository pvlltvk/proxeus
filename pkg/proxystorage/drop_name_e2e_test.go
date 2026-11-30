package proxystorage

import (
	"context"
	"strings"
	"testing"
	"time"

	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"

	"github.com/pvlltvk/proxeus/pkg/promapi"
	"github.com/pvlltvk/proxeus/pkg/promclient"
)

// nameStub answers every pushed-down query with one series per entry of
// metricNames, each carrying job="a" and, when keepName is set, its metric name.
type nameStub struct {
	stubAPI
	metricNames []string
	keepName    bool
}

func (a *nameStub) result() storage.SeriesSet {
	series := make([]storage.Series, len(a.metricNames))
	for i, name := range a.metricNames {
		b := labels.NewBuilder(labels.FromStrings("job", "a"))
		if a.keepName {
			b.Set(model.MetricNameLabel, name)
		}
		series[i] = promapi.NewSeries(b.Labels(), []chunks.Sample{promapi.FloatSample(decisionNowMs, 1)})
	}
	return promapi.NewSeriesSet(series, nil, nil)
}

func (a *nameStub) Query(context.Context, string, time.Time) storage.SeriesSet {
	return a.result()
}

func (a *nameStub) QueryRange(context.Context, string, v1.Range) storage.SeriesSet {
	return a.result()
}

func newGroupsStorage(t *testing.T, backends ...*nameStub) (*ProxyStorage, *promql.Engine) {
	t.Helper()
	cgb := make([]promclient.CrossGroupBackend, len(backends))
	for i, b := range backends {
		cgb[i] = promclient.CrossGroupBackend{API: b, Name: string(rune('a' + i))}
	}
	m, err := promclient.NewCrossGroupMultiAPI(cgb, promclient.CrossGroupOpts{})
	if err != nil {
		t.Fatal(err)
	}
	ps, eng := newProxyStorage(t, m)
	return ps, eng
}

func instantLabels(t *testing.T, ps *ProxyStorage, eng *promql.Engine, expr string) ([]labels.Labels, error) {
	t.Helper()
	q, err := eng.NewInstantQuery(context.Background(), ps, nil, expr, time.Unix(decisionNow, 0))
	if err != nil {
		t.Fatal(err)
	}
	res := q.Exec(context.Background())
	if res.Err != nil {
		return nil, res.Err
	}
	vec, err := res.Vector()
	if err != nil {
		t.Fatal(err)
	}
	out := make([]labels.Labels, len(vec))
	for i, s := range vec {
		out[i] = s.Metric
	}
	return out, nil
}

// TestPushdownMetricName pushes each expression to two groups that disagree on
// the metric name the way VictoriaMetrics (always kept) and Thanos (dropped
// where Prometheus drops it) do, and checks the result is the single series
// the local engine would produce.
func TestPushdownMetricName(t *testing.T) {
	for _, tc := range []struct {
		expr     string
		wantName bool
		extra    []string
	}{
		{`round(x, 5)`, false, nil},
		{`ceil(x)`, false, nil},
		{`clamp(x, 0, 1)`, false, nil},
		{`clamp_min(x, 0)`, false, nil},
		{`clamp_max(x, 1)`, false, nil},
		{`abs(x)`, false, nil},
		{`timestamp(x)`, false, nil},
		{`rate(x[5m])`, false, nil},
		{`avg_over_time(x[5m])`, false, nil},
		{`min_over_time(x[5m])`, false, nil},
		{`max_over_time(x[5m])`, false, nil},
		{`quantile_over_time(0.9, x[5m])`, false, nil},
		{`predict_linear(x[5m], 60)`, false, nil},
		{`last_over_time(x[5m])`, true, nil},
		{`sort(x)`, true, nil},
		{`sort_desc(x)`, true, nil},
		{`sort(round(x))`, false, nil},
		{`round(last_over_time(x[5m]))`, false, nil},
		{`last_over_time(rate(x[5m])[10m:1m])`, false, nil},
		{`last_over_time(last_over_time(x[5m])[10m:1m])`, true, nil},
		{`abs(label_replace(x, "a", "b", "", ""))`, false, nil},
		{`label_replace(rate(x[5m]), "a", "b", "", "")`, false, []string{"a", "b"}},
		{`label_replace(round(x), "a", "b", "", "")`, false, []string{"a", "b"}},
		{`label_replace(last_over_time(x[5m]), "a", "b", "", "")`, true, []string{"a", "b"}},
		{`label_join(last_over_time(x[5m]), "a", ",", "job")`, true, []string{"a", "a"}},
		{`sort(-x)`, false, nil},
		{`sort(x * 2)`, false, nil},
		{`sort(x > 0)`, true, nil},
		{`sort(x > bool 0)`, false, nil},
		{`x > 0`, true, nil},
		{`sum by (job, __name__) (x)`, true, nil},
		{`sum by (job) (rate(x[5m]))`, false, nil},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			vm := &nameStub{metricNames: []string{"x"}, keepName: true}
			thanos := &nameStub{metricNames: []string{"x"}, keepName: tc.wantName}

			b := labels.NewBuilder(labels.FromStrings("job", "a").
				Copy())
			for i := 0; i < len(tc.extra); i += 2 {
				b.Set(tc.extra[i], tc.extra[i+1])
			}
			if tc.wantName {
				b.Set(model.MetricNameLabel, "x")
			}
			want := b.Labels()

			ps, eng := newGroupsStorage(t, thanos, vm)
			got, err := instantLabels(t, ps, eng, tc.expr)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != 1 || !labels.Equal(got[0], want) {
				t.Fatalf("got %v, want [%v]", got, want)
			}

			ps, eng = newGroupsStorage(t, vm)
			got, err = instantLabels(t, ps, eng, tc.expr)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != 1 || !labels.Equal(got[0], want) {
				t.Fatalf("single group: got %v, want [%v]", got, want)
			}
		})
	}
}

// TestPushdownMetricNameSameLabelset checks that dropping the name from a
// group's result which then holds two series of one labelset fails the query
// the way the local engine does.
func TestPushdownMetricNameSameLabelset(t *testing.T) {
	for _, tc := range []struct {
		expr    string
		wantErr bool
	}{
		{`rate({__name__=~"x|y"}[5m])`, true},
		{`round({__name__=~"x|y"})`, true},
		{`last_over_time({__name__=~"x|y"}[5m])`, false},
	} {
		t.Run(tc.expr, func(t *testing.T) {
			vm := &nameStub{metricNames: []string{"x", "y"}, keepName: true}
			ps, eng := newGroupsStorage(t, vm)
			got, err := instantLabels(t, ps, eng, tc.expr)
			if !tc.wantErr {
				if err != nil || len(got) != 2 {
					t.Fatalf("got %v, %v; want two series", got, err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "vector cannot contain metrics with the same labelset") {
				t.Fatalf("got %v, %v; want same-labelset error", got, err)
			}
		})
	}
}
