package promclient

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/storage"
)

// contribStub answers every call with one `up` series, or fails with err.
type contribStub struct {
	API
	err error
}

func (s *contribStub) vector() model.Value {
	return model.Vector{{Metric: model.Metric{"__name__": "up", "job": "node"}, Value: 1, Timestamp: 100}}
}

func (s *contribStub) Query(context.Context, string, time.Time) storage.SeriesSet {
	if s.err != nil {
		return storage.ErrSeriesSet(s.err)
	}
	return ModelValueToSeriesSet(s.vector(), nil, nil)
}

func (s *contribStub) QueryRange(context.Context, string, v1.Range) storage.SeriesSet {
	if s.err != nil {
		return storage.ErrSeriesSet(s.err)
	}
	return ModelValueToSeriesSet(s.vector(), nil, nil)
}

func (s *contribStub) GetValue(context.Context, time.Time, time.Time, []*labels.Matcher) storage.SeriesSet {
	if s.err != nil {
		return storage.ErrSeriesSet(s.err)
	}
	return ModelValueToSeriesSet(s.vector(), nil, nil)
}

func (s *contribStub) Series(context.Context, []string, time.Time, time.Time) ([]model.LabelSet, v1.Warnings, error) {
	if s.err != nil {
		return nil, nil, s.err
	}
	return []model.LabelSet{{"__name__": "up", "job": "node"}}, nil, nil
}

func (s *contribStub) LabelNames(context.Context, []string, time.Time, time.Time) ([]string, v1.Warnings, error) {
	if s.err != nil {
		return nil, nil, s.err
	}
	return []string{"__name__", "job"}, nil, nil
}

func (s *contribStub) LabelValues(context.Context, string, []string, time.Time, time.Time) (model.LabelValues, v1.Warnings, error) {
	if s.err != nil {
		return nil, nil, s.err
	}
	return model.LabelValues{"node"}, nil, nil
}

// contribOutcome is what one call through the cross-group fan-out returned.
type contribOutcome struct {
	err      error
	n        int
	warnings []string
}

// contribCalls runs a selector through each fan-out method.
var contribCalls = map[string]func(m *MultiAPI, selector string) contribOutcome{
	"Query": func(m *MultiAPI, sel string) contribOutcome {
		return drainOutcome(m.Query(context.Background(), sel, time.Unix(100, 0)))
	},
	"QueryRange": func(m *MultiAPI, sel string) contribOutcome {
		return drainOutcome(m.QueryRange(context.Background(), sel, v1.Range{Start: time.Unix(0, 0), End: time.Unix(100, 0), Step: time.Minute}))
	},
	"GetValue": func(m *MultiAPI, sel string) contribOutcome {
		ms, err := parser.ParseMetricSelector(sel)
		if err != nil {
			panic(err)
		}
		return drainOutcome(m.GetValue(context.Background(), time.Unix(0, 0), time.Unix(100, 0), ms))
	},
	"Series": func(m *MultiAPI, sel string) contribOutcome {
		v, w, err := m.Series(context.Background(), []string{sel}, time.Unix(0, 0), time.Unix(100, 0))
		return contribOutcome{err: err, n: len(v), warnings: w}
	},
	"LabelNames": func(m *MultiAPI, sel string) contribOutcome {
		v, w, err := m.LabelNames(context.Background(), []string{sel}, time.Unix(0, 0), time.Unix(100, 0))
		return contribOutcome{err: err, n: len(v), warnings: w}
	},
	"LabelValues": func(m *MultiAPI, sel string) contribOutcome {
		v, w, err := m.LabelValues(context.Background(), "job", []string{sel}, time.Unix(0, 0), time.Unix(100, 0))
		return contribOutcome{err: err, n: len(v), warnings: w}
	},
}

func drainOutcome(ss storage.SeriesSet) contribOutcome {
	var o contribOutcome
	for ss.Next() {
		o.n++
	}
	o.err = ss.Err()
	o.warnings = warningStrings(ss.Warnings())
	return o
}

// withGroupLabel puts a stub behind the `labels` of a server group, the way every
// real target is built.
func withGroupLabel(api API, backend string) API {
	return &AddLabelClient{API: api, Labels: model.LabelSet{"backend": model.LabelValue(backend)}}
}

func contribMulti(t *testing.T, apis ...API) *MultiAPI {
	t.Helper()
	backends := make([]CrossGroupBackend, len(apis))
	for i, api := range apis {
		backends[i] = CrossGroupBackend{API: api, Name: string(rune('a' + i)), Labels: model.LabelSet{"backend": model.LabelValue(rune('a' + i))}}
	}
	return newCrossGroupForTest(t, backends, CrossGroupOpts{PartialResponse: true})
}

func requireFailed(t *testing.T, o contribOutcome) {
	t.Helper()
	if o.err == nil {
		t.Fatalf("got success with %d results and warnings %q; want an error, no group that could hold the data answered", o.n, o.warnings)
	}
}

func requirePartial(t *testing.T, o contribOutcome) {
	t.Helper()
	if o.err != nil {
		t.Fatalf("got error %v, want a partial success", o.err)
	}
	if o.n == 0 {
		t.Fatal("got no results, want the healthy group's")
	}
	if len(o.warnings) == 0 || !strings.Contains(strings.Join(o.warnings, "|"), "partial_response") {
		t.Fatalf("warnings %q, want a partial_response warning", o.warnings)
	}
}

func TestContribution_AllContributingGroupsFailed(t *testing.T) {
	down := errors.New("thanos down")
	for name, call := range contribCalls {
		t.Run(name, func(t *testing.T) {
			m := contribMulti(t,
				withGroupLabel(&contribStub{err: down}, "thanos"),
				withGroupLabel(&contribStub{}, "vm"),
			)
			requireFailed(t, call(m, `up{backend="thanos"}`))
		})
	}
}

func TestContribution_SomeContributingGroupAnswered(t *testing.T) {
	down := errors.New("thanos down")
	for name, call := range contribCalls {
		t.Run(name, func(t *testing.T) {
			m := contribMulti(t,
				withGroupLabel(&contribStub{err: down}, "thanos"),
				withGroupLabel(&contribStub{}, "vm"),
			)
			requirePartial(t, call(m, `up`))
		})
	}
}

func TestContribution_EveryGroupSkippedIsEmptySuccess(t *testing.T) {
	for name, call := range contribCalls {
		t.Run(name, func(t *testing.T) {
			m := contribMulti(t,
				withGroupLabel(&contribStub{err: errors.New("thanos down")}, "thanos"),
				withGroupLabel(&contribStub{}, "vm"),
			)
			o := call(m, `up{backend="other"}`)
			if o.err != nil || o.n != 0 {
				t.Fatalf("got %d results, err %v; want an empty success", o.n, o.err)
			}
		})
	}
}

// A group whose targets differ in their labels contributes when any target was
// asked, even if the others skipped.
func TestContribution_GroupWithOneTargetAskedContributes(t *testing.T) {
	for name, call := range contribCalls {
		t.Run(name, func(t *testing.T) {
			vm, err := NewMultiAPI([]API{
				&AddLabelClient{API: &contribStub{}, Labels: model.LabelSet{"backend": "vm", "az": "1"}},
				&AddLabelClient{API: &contribStub{}, Labels: model.LabelSet{"backend": "vm", "az": "2"}},
			}, 0, false, nil, 1, false)
			if err != nil {
				t.Fatal(err)
			}
			m := contribMulti(t,
				withGroupLabel(&contribStub{err: errors.New("thanos down")}, "thanos"),
				vm,
			)
			requirePartial(t, call(m, `up{az="1"}`))
		})
	}
}

// label_filter skips a group the same way `labels` does. It does not filter
// label names and values, so those calls reach the group and it answers.
func TestContribution_LabelFilterSkipDoesNotCount(t *testing.T) {
	for name, call := range contribCalls {
		if name == "LabelNames" || name == "LabelValues" {
			continue
		}
		t.Run(name, func(t *testing.T) {
			filtered, err := NewLabelFilterClient(context.Background(), withGroupLabel(&contribStub{}, "thanos"), &LabelFilterConfig{
				StaticLabelsInclude: map[string][]string{"__name__": {"up"}},
			})
			if err != nil {
				t.Fatal(err)
			}
			m := contribMulti(t,
				filtered,
				withGroupLabel(&contribStub{err: errors.New("vm down")}, "vm"),
			)
			requireFailed(t, call(m, `node_load1`))
		})
	}
}

// Metadata reaches a target past label_filter without going through
// AddLabelClient, so label_filter itself marks the target asked: a group with
// one filtered and one answering target speaks for the metric.
func TestContribution_MetadataPastLabelFilterContributes(t *testing.T) {
	target := func(metric string) API {
		c, err := NewLabelFilterClient(context.Background(), &contribStub{}, &LabelFilterConfig{
			StaticLabelsInclude: map[string][]string{"__name__": {metric}},
		})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	vm, err := NewMultiAPI([]API{
		&AddLabelClient{API: target("up"), Labels: model.LabelSet{"backend": "vm", "az": "1"}},
		&AddLabelClient{API: target("node_load1"), Labels: model.LabelSet{"backend": "vm", "az": "2"}},
	}, 0, false, nil, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	m := contribMulti(t, withGroupLabel(&contribStub{err: errors.New("thanos down")}, "thanos"), vm)
	got, err := m.Metadata(context.Background(), "node_load1", "")
	if err != nil {
		t.Fatalf("Metadata: %v, want vm's answer", err)
	}
	if len(got) != 1 {
		t.Fatalf("got %v, want vm's answer", got)
	}
}
