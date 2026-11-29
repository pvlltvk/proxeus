package promclient

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
	model "github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
)

func TestMergeLabelValues(t *testing.T) {
	tests := []struct {
		a      []model.LabelValue
		b      []model.LabelValue
		merged []model.LabelValue
	}{
		{
			a:      []model.LabelValue{"a"},
			b:      []model.LabelValue{"b"},
			merged: []model.LabelValue{"a", "b"},
		},
	}

	for i, test := range tests {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			merged := MergeLabelValues(test.a, test.b)

			if !reflect.DeepEqual(merged, test.merged) {
				t.Fatalf("doesn't match\nexpected=%v\nactual=%v", test.merged, merged)
			}
		})
	}
}

func TestMergeLabelSets(t *testing.T) {
	tests := []struct {
		a      []model.LabelSet
		b      []model.LabelSet
		merged []model.LabelSet
	}{
		// Basic merge
		{
			a: []model.LabelSet{
				{model.MetricNameLabel: model.LabelValue("hosta")},
			},
			b: []model.LabelSet{
				{model.MetricNameLabel: model.LabelValue("hostb")},
			},
			merged: []model.LabelSet{
				{model.MetricNameLabel: model.LabelValue("hosta")},
				{model.MetricNameLabel: model.LabelValue("hostb")},
			},
		},
		// No merge
		{
			a: []model.LabelSet{
				{model.MetricNameLabel: model.LabelValue("hosta")},
			},
			b: []model.LabelSet{},
			merged: []model.LabelSet{
				{model.MetricNameLabel: model.LabelValue("hosta")},
			},
		},
		// Dupe
		{
			a: []model.LabelSet{
				{model.MetricNameLabel: model.LabelValue("hosta")},
			},
			b: []model.LabelSet{
				{model.MetricNameLabel: model.LabelValue("hosta")},
			},
			merged: []model.LabelSet{
				{model.MetricNameLabel: model.LabelValue("hosta")},
			},
		},
	}

	for i, test := range tests {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			merged := MergeLabelSets(test.a, test.b)

			if !reflect.DeepEqual(merged, test.merged) {
				t.Fatalf("doesn't match\nexpected=%v\nactual=%v", test.merged, merged)
			}
		})
	}
}

type labelStubAPI struct {
	series []model.LabelSet
}

func (a *labelStubAPI) LabelNames(ctx context.Context, matchers []string, startTime time.Time, endTime time.Time) ([]string, v1.Warnings, error) {
	series := append([]model.LabelSet{}, a.series...)
	for _, m := range matchers {
		selectors, err := parser.ParseMetricSelector(m)
		if err != nil {
			return nil, nil, err
		}
		for _, selector := range selectors {
			for i, s := range series {
				v, ok := s[model.LabelName(selector.Name)]
				if !ok || !selector.Matches(string(v)) {
					series = append(series[:i], series[i+1:]...)
				}
			}
		}
	}

	names := make(map[string]struct{})
	for _, s := range series {
		for k := range s {
			if strings.HasPrefix(string(k), model.ReservedLabelPrefix) {
				continue
			}
			names[string(k)] = struct{}{}
		}
	}
	ret := make([]string, 0, len(names))
	for k := range names {
		ret = append(ret, k)
	}
	return ret, nil, nil
}

func (a *labelStubAPI) LabelValues(ctx context.Context, label string, matchers []string, startTime time.Time, endTime time.Time) (model.LabelValues, v1.Warnings, error) {
	series := append([]model.LabelSet{}, a.series...)
	for _, m := range matchers {
		selectors, err := parser.ParseMetricSelector(m)
		if err != nil {
			return nil, nil, err
		}
		for _, selector := range selectors {
			for i, s := range series {
				v, ok := s[model.LabelName(selector.Name)]
				if !ok || !selector.Matches(string(v)) {
					series = append(series[:i], series[i+1:]...)
				}
			}
		}
	}
	values := make(map[string]struct{})
	for _, s := range series {
		for k, v := range s {
			if strings.HasPrefix(string(k), model.ReservedLabelPrefix) {
				continue
			}
			values[string(v)] = struct{}{}
		}
	}
	ret := make(model.LabelValues, 0, len(values))
	for k := range values {
		ret = append(ret, model.LabelValue(k))
	}
	return ret, nil, nil
}

// Query performs a query for the given time.
func (a *labelStubAPI) Query(ctx context.Context, query string, ts time.Time) storage.SeriesSet {
	return storage.ErrSeriesSet(fmt.Errorf("not implemented"))

}

// QueryRange performs a query for the given range.
func (a *labelStubAPI) QueryRange(ctx context.Context, query string, r v1.Range) storage.SeriesSet {
	return storage.ErrSeriesSet(fmt.Errorf("not implemented"))
}

// Series finds series by label matchers.
func (a *labelStubAPI) Series(ctx context.Context, matches []string, startTime time.Time, endTime time.Time) ([]model.LabelSet, v1.Warnings, error) {
	return nil, nil, fmt.Errorf("not implemented")

}

// GetValue loads the raw data for a given set of matchers in the time range
func (a *labelStubAPI) GetValue(ctx context.Context, start, end time.Time, matchers []*labels.Matcher) storage.SeriesSet {
	return storage.ErrSeriesSet(fmt.Errorf("not implemented"))

}

// Metadata returns metadata about metrics currently scraped by the metric name.
func (a *labelStubAPI) Metadata(ctx context.Context, metric, limit string) (map[string][]v1.Metadata, error) {
	return nil, fmt.Errorf("not implemented")
}

// QueryExemplars performs a query for exemplars by the given query and time range.
func (a *labelStubAPI) QueryExemplars(ctx context.Context, query string, startTime, endTime time.Time) ([]v1.ExemplarQueryResult, error) {
	return nil, fmt.Errorf("not implemented")
}
func TestAddLabelClient(t *testing.T) {

	stub := &labelStubAPI{
		series: []model.LabelSet{{model.MetricNameLabel: "testmetric", "a": "1"}},
	}

	tests := []struct {
		labelSet    model.LabelSet
		err         bool
		matchers    []string
		labelValues []string
		labelNames  []string
	}{
		{
			labelSet:    model.LabelSet{"b": "1"},
			labelValues: []string{"1"},
			labelNames:  []string{"a", "b"},
		},
		{
			labelSet:    model.LabelSet{"b": "1"},
			labelValues: []string{"1"},
			labelNames:  []string{"a", "b"},
			matchers:    []string{`{b="1"}`},
		},
		{
			labelSet:    model.LabelSet{"b": "1", "c": "1"},
			labelValues: []string{"1"},
			labelNames:  []string{"a", "b", "c"},
			matchers:    []string{`{b="1", c="1"}`},
		},
		{
			labelSet:    model.LabelSet{"b": "1", "c": "1", "d": "1"},
			labelValues: []string{"1"},
			labelNames:  []string{"a", "b", "c", "d"},
			matchers:    []string{`{b="1", c="1"}`},
		},
		{
			labelSet:    model.LabelSet{"b": "1", "c": "1", "d": "1"},
			labelValues: []string{"1"},
			labelNames:  []string{"a", "b", "c", "d"},
			matchers:    []string{`{a="1", b="1", c="1"}`},
		},
	}

	for i, test := range tests {
		a := &AddLabelClient{stub, test.labelSet}
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			t.Run("LabelNames", func(t *testing.T) {
				v, _, err := a.LabelValues(context.TODO(), "a", test.matchers, time.Time{}, time.Time{})
				if err != nil != test.err {
					if test.err {
						t.Fatalf("missing expected err")
					} else {
						t.Fatalf("Unexpected Err: %v", err)
					}
				}
				if err == nil {
					if len(v) != len(test.labelValues) {
						t.Fatalf("mismatch in len: \nexpected=%v\nactual=%v", test.labelValues, v)
					}

					for i, actualV := range v {
						if actualV != model.LabelValue(test.labelValues[i]) {
							t.Fatalf("mismatch in value: \nexpected=%v\nactual=%v", test.labelValues, v)
						}
					}
				}
			})

			t.Run("LabelValues", func(t *testing.T) {
				v, _, err := a.LabelNames(context.TODO(), test.matchers, time.Time{}, time.Time{})
				if err != nil != test.err {
					if test.err {
						t.Fatalf("missing expected err")
					} else {
						t.Fatalf("Unexpected Err: %v", err)
					}
				}
				if err == nil {
					if len(v) != len(test.labelNames) {
						t.Fatalf("mismatch in len: \nexpected=%v\nactual=%v", test.labelNames, v)
					}

					for _, actualV := range v {
						if !slices.Contains(test.labelNames, actualV) {
							t.Fatalf("mismatch in value: \nexpected=%v\nactual=%v", test.labelNames, v)
						}
					}
				}
			})

		})
	}
}

// TestMergeLabelSetsDeterministic verifies F2's reduced-fingerprint dedup for
// /api/v1/series. Two labelsets matching modulo `IgnoreLabels` collapse to one;
// the lower-ordinal source wins and keeps its full labelset.
func TestMergeLabelSetsDeterministic(t *testing.T) {
	ignore := map[model.LabelName]struct{}{"backend": {}}

	t.Run("collision_lowest_ordinal_wins", func(t *testing.T) {
		a := []model.LabelSet{{"__name__": "up", "instance": "x", "backend": "sg0"}}
		b := []model.LabelSet{{"__name__": "up", "instance": "x", "backend": "sg1"}}
		got, stats := mergeLabelSetsDeterministic([]OrdinalLabelSets{{Ordinal: 0, Sets: a}, {Ordinal: 1, Sets: b}}, ignore)
		if len(got) != 1 {
			t.Fatalf("expected 1 series, got %d: %v", len(got), got)
		}
		if got[0]["backend"] != "sg0" {
			t.Fatalf("expected sg0 to win, got backend=%q", got[0]["backend"])
		}
		if stats.Collisions != 1 {
			t.Fatalf("expected 1 collision, got %d", stats.Collisions)
		}
	})

	t.Run("collision_swap_when_b_has_lower_ordinal", func(t *testing.T) {
		a := []model.LabelSet{{"__name__": "up", "instance": "x", "backend": "sg5"}}
		b := []model.LabelSet{{"__name__": "up", "instance": "x", "backend": "sg2"}}
		got, _ := mergeLabelSetsDeterministic([]OrdinalLabelSets{{Ordinal: 5, Sets: a}, {Ordinal: 2, Sets: b}}, ignore)
		if got[0]["backend"] != "sg2" {
			t.Fatalf("expected b (ordinal 2) to win, got backend=%q", got[0]["backend"])
		}
	})

	t.Run("disjoint_series_both_kept_no_collisions", func(t *testing.T) {
		a := []model.LabelSet{{"__name__": "up", "instance": "x", "backend": "sg0"}}
		b := []model.LabelSet{{"__name__": "up", "instance": "y", "backend": "sg1"}}
		got, stats := mergeLabelSetsDeterministic([]OrdinalLabelSets{{Ordinal: 0, Sets: a}, {Ordinal: 1, Sets: b}}, ignore)
		if len(got) != 2 || stats.Collisions != 0 {
			t.Fatalf("expected 2 distinct series and 0 collisions, got %d/%d", len(got), stats.Collisions)
		}
	})

	t.Run("empty_ignore_falls_back_to_union", func(t *testing.T) {
		a := []model.LabelSet{{"__name__": "up", "instance": "x", "backend": "sg0"}}
		b := []model.LabelSet{{"__name__": "up", "instance": "x", "backend": "sg1"}}
		got, stats := mergeLabelSetsDeterministic([]OrdinalLabelSets{{Ordinal: 0, Sets: a}, {Ordinal: 1, Sets: b}}, nil)
		if len(got) != 2 {
			t.Fatalf("with no IgnoreLabels expected union (2), got %d", len(got))
		}
		if stats.Collisions != 0 {
			t.Fatalf("fast path must report 0 collisions, got %d", stats.Collisions)
		}
	})

	t.Run("exact_full_fp_duplicate_collapses_no_collision", func(t *testing.T) {
		a := []model.LabelSet{{"__name__": "up", "instance": "x", "backend": "sg0"}}
		b := []model.LabelSet{{"__name__": "up", "instance": "x", "backend": "sg0"}}
		got, stats := mergeLabelSetsDeterministic([]OrdinalLabelSets{{Ordinal: 0, Sets: a}, {Ordinal: 1, Sets: b}}, ignore)
		if len(got) != 1 || stats.Collisions != 0 {
			t.Fatalf("exact duplicate must collapse without collision; got len=%d collisions=%d", len(got), stats.Collisions)
		}
	})
}

// TestMergeLabelSetsHashedCollision forces every reduced labelset onto one hash:
// distinct labelsets must both survive, while real duplicates still collapse.
func TestMergeLabelSetsHashedCollision(t *testing.T) {
	ignore := map[model.LabelName]struct{}{"backend": {}}
	sameHash := func(model.LabelSet) model.Fingerprint { return 1 }

	inputs := []OrdinalLabelSets{
		{Ordinal: 0, Sets: []model.LabelSet{
			{"__name__": "up", "instance": "x", "backend": "sg0"},
			{"__name__": "up", "instance": "y", "backend": "sg0"},
		}},
		{Ordinal: 1, Sets: []model.LabelSet{
			{"__name__": "up", "instance": "z", "backend": "sg1"},
			{"__name__": "up", "instance": "y", "backend": "sg1"},
		}},
	}

	got, stats := mergeLabelSetsHashed(inputs, ignore, sameHash)
	if len(got) != 3 {
		t.Fatalf("expected x, y and z kept, got %d: %v", len(got), got)
	}
	if stats.Collisions != 1 {
		t.Fatalf("expected only the y/y duplicate to collide, got %d", stats.Collisions)
	}
	for _, ls := range got {
		if ls["instance"] == "y" && ls["backend"] != "sg0" {
			t.Fatalf("expected sg0 to win for y, got backend=%q", ls["backend"])
		}
	}
}
