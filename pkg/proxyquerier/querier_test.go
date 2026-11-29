package proxyquerier

import (
	"context"
	"slices"
	"testing"
	"time"

	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"

	"github.com/pvlltvk/proxeus/pkg/promapi"
	"github.com/pvlltvk/proxeus/pkg/promclient"
)

// unsortedAPI returns series in descending name order on both paths.
type unsortedAPI struct {
	promclient.API
}

func (unsortedAPI) Series(context.Context, []string, time.Time, time.Time) ([]model.LabelSet, v1.Warnings, error) {
	return []model.LabelSet{
		{"__name__": "c"},
		{"__name__": "b"},
		{"__name__": "a"},
	}, nil, nil
}

func (unsortedAPI) GetValue(context.Context, time.Time, time.Time, []*labels.Matcher) storage.SeriesSet {
	return promapi.NewSeriesSet([]storage.Series{
		storage.NewListSeries(labels.FromStrings("__name__", "c"), nil),
		storage.NewListSeries(labels.FromStrings("__name__", "b"), nil),
		storage.NewListSeries(labels.FromStrings("__name__", "a"), nil),
	}, nil, nil)
}

func names(t *testing.T, set storage.SeriesSet) []string {
	t.Helper()
	var out []string
	for set.Next() {
		out = append(out, set.At().Labels().Get(labels.MetricName))
	}
	if err := set.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestSelectSortSeries(t *testing.T) {
	q := &ProxyQuerier{Client: unsortedAPI{}}
	matcher := labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, ".+")

	paths := map[string]*storage.SelectHints{
		"series": {Start: 0, End: 1000, Func: "series"},
		"data":   {Start: 0, End: 1000},
	}
	for name, hints := range paths {
		t.Run(name+"/sorted", func(t *testing.T) {
			got := names(t, q.Select(context.Background(), true, hints, matcher))
			if want := []string{"a", "b", "c"}; !slices.Equal(got, want) {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
		t.Run(name+"/arrival order", func(t *testing.T) {
			got := names(t, q.Select(context.Background(), false, hints, matcher))
			if want := []string{"c", "b", "a"}; !slices.Equal(got, want) {
				t.Fatalf("got %v, want %v", got, want)
			}
		})
	}
}
