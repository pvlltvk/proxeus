package promclient

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/common/model"
)

func TestMultiAPIDropName(t *testing.T) {
	withName := model.Metric{"__name__": "up", "job": "node"}
	noName := model.Metric{"job": "node"}
	vector := func(m model.Metric, v model.SampleValue) func() model.Value {
		return func() model.Value { return model.Vector{{Metric: m, Value: v, Timestamp: 100}} }
	}

	backends := func(thanos, vm model.Metric) []CrossGroupBackend {
		return []CrossGroupBackend{
			{API: &stubAPI{query: vector(thanos, 1)}, Name: "thanos"},
			{API: &stubAPI{query: vector(vm, 1)}, Name: "vm"},
		}
	}

	t.Run("backends that disagree on the name dedup to one series", func(t *testing.T) {
		m := newCrossGroupForTest(t, backends(noName, withName), CrossGroupOpts{})
		ss := m.Query(WithDropName(context.Background()), "avg_over_time(up[5m])", time.Now())
		mat, err := SeriesSetToMatrix(ss)
		if err != nil {
			t.Fatal(err)
		}
		if len(mat) != 1 || mat[0].Metric.String() != `{job="node"}` {
			t.Fatalf("got %v, want one series {job=\"node\"}", mat)
		}
	})

	t.Run("without the marker the name stays", func(t *testing.T) {
		m := newCrossGroupForTest(t, backends(noName, withName), CrossGroupOpts{})
		mat, err := SeriesSetToMatrix(m.Query(context.Background(), "up", time.Now()))
		if err != nil {
			t.Fatal(err)
		}
		if len(mat) != 2 {
			t.Fatalf("got %v, want the two differing series", mat)
		}
	})

	t.Run("plain multi api strips every member", func(t *testing.T) {
		m := NewMustMultiAPI([]API{&stubAPI{query: vector(withName, 1)}}, 0, false, nil, 1, false)
		mat, err := SeriesSetToMatrix(m.Query(WithDropName(context.Background()), "round(up)", time.Now()))
		if err != nil {
			t.Fatal(err)
		}
		if len(mat) != 1 || mat[0].Metric.String() != `{job="node"}` {
			t.Fatalf("got %v, want one series {job=\"node\"}", mat)
		}
	})

	t.Run("name removal leaving one labelset twice is the query's error", func(t *testing.T) {
		both := func() model.Value {
			return model.Vector{
				{Metric: model.Metric{"__name__": "a", "job": "node"}, Value: 1, Timestamp: 100},
				{Metric: model.Metric{"__name__": "b", "job": "node"}, Value: 1, Timestamp: 100},
			}
		}
		m := NewMustMultiAPI([]API{&stubAPI{query: both}}, 0, false, nil, 1, false)
		ss := m.Query(WithDropName(context.Background()), "round({__name__=~\"a|b\"})", time.Now())
		err := ss.Err()
		if err == nil || !strings.Contains(err.Error(), "vector cannot contain metrics with the same labelset") {
			t.Fatalf("got %v, want the same-labelset error", err)
		}
		if !isBackendQueryError(err) || strings.Contains(err.Error(), "Unable to fetch") {
			t.Fatalf("error %q is framed as a backend failure", err)
		}
	})
}
