package querystats

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

func testGroups() []Group {
	return []Group{
		{Name: "victoria", Ordinal: 1, Labels: map[string]string{"backend": "victoria"}},
		{Name: "idle", Ordinal: 2, Labels: map[string]string{"backend": "idle"}},
		{Name: "thanos", Ordinal: 0, Labels: map[string]string{"backend": "thanos"}},
	}
}

func req(ordinal int, query string) Request {
	return Request{
		GroupOrdinal: ordinal,
		Op:           "query",
		Path:         PathPushdown,
		Query:        query,
		Start:        time.Unix(100, 0),
		End:          time.Unix(100, 0),
	}
}

func groupByName(t *testing.T, s Stats, name string) GroupStats {
	t.Helper()
	for _, g := range s.Groups {
		if g.Name == name {
			return g
		}
	}
	t.Fatalf("group %q not in stats", name)
	return GroupStats{}
}

func toMap(t *testing.T, v any) map[string]any {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestRequests_AreInBeginOrder_WhenFinishedInReverse(t *testing.T) {
	r := NewRecorder(testGroups())
	var entries []*Entry
	for i := 0; i < 5; i++ {
		entries = append(entries, r.Begin(req(0, fmt.Sprintf("q%d", i))))
	}
	for i := len(entries) - 1; i >= 0; i-- {
		entries[i].Finish(1, 1, nil)
	}
	s := r.Stats()
	if len(s.Requests) != 5 {
		t.Fatalf("got %d requests, want 5", len(s.Requests))
	}
	for i, rs := range s.Requests {
		if want := fmt.Sprintf("q%d", i); rs.Query != want {
			t.Errorf("requests[%d].Query = %q, want %q", i, rs.Query, want)
		}
	}
}

func TestRequests_CappedAtMax_WhenMoreBegun(t *testing.T) {
	const extra = 7
	total := MaxRequests + extra
	r := NewRecorder(testGroups())
	var entries []*Entry
	for i := 0; i < total; i++ {
		entries = append(entries, r.Begin(req(0, fmt.Sprintf("q%d", i))))
	}
	for i := len(entries) - 1; i >= 0; i-- {
		if i%3 == 0 {
			entries[i].Finish(2, 10, errors.New("boom"))
		} else {
			entries[i].Finish(2, 10, nil)
		}
	}
	s := r.Stats()
	if len(s.Requests) != MaxRequests {
		t.Fatalf("got %d requests, want %d", len(s.Requests), MaxRequests)
	}
	for i, rs := range s.Requests {
		if want := fmt.Sprintf("q%d", i); rs.Query != want {
			t.Fatalf("requests[%d].Query = %q, want %q", i, rs.Query, want)
		}
	}
	if s.RequestsTruncated != extra {
		t.Errorf("RequestsTruncated = %d, want %d", s.RequestsTruncated, extra)
	}
	wantErrors := 0
	for i := 0; i < total; i++ {
		if i%3 == 0 {
			wantErrors++
		}
	}
	g := groupByName(t, s, "thanos")
	if g.Requests != total {
		t.Errorf("group requests = %d, want %d", g.Requests, total)
	}
	if g.Series != int64(2*total) {
		t.Errorf("group series = %d, want %d", g.Series, 2*total)
	}
	if g.Samples != int64(10*total) {
		t.Errorf("group samples = %d, want %d", g.Samples, 10*total)
	}
	if g.Errors != wantErrors {
		t.Errorf("group errors = %d, want %d", g.Errors, wantErrors)
	}
}

func TestRequests_NotTruncated_WhenExactlyMax(t *testing.T) {
	r := NewRecorder(testGroups())
	for i := 0; i < MaxRequests; i++ {
		r.Begin(req(0, "q")).Finish(0, 0, nil)
	}
	s := r.Stats()
	if len(s.Requests) != MaxRequests || s.RequestsTruncated != 0 {
		t.Errorf("len=%d truncated=%d, want %d and 0", len(s.Requests), s.RequestsTruncated, MaxRequests)
	}
}

func TestGroupTotals_EqualSumOfEntries(t *testing.T) {
	r := NewRecorder(testGroups())
	e1 := r.Begin(req(0, "a"))
	e2 := r.Begin(req(1, "b"))
	e3 := r.Begin(req(0, "c"))
	e4 := r.Begin(req(0, "d"))
	time.Sleep(3 * time.Millisecond)
	e1.Finish(1, 10, nil)
	e2.Finish(5, 50, nil)
	e3.Finish(2, 20, errors.New("fail"))
	e4.Finish(3, 30, nil)

	s := r.Stats()
	sums := map[string]*GroupStats{}
	for _, rs := range s.Requests {
		g := sums[rs.Group]
		if g == nil {
			g = &GroupStats{}
			sums[rs.Group] = g
		}
		g.Requests++
		g.Series += rs.Series
		g.Samples += rs.Samples
		g.Duration += rs.Duration
		if rs.Status == StatusError {
			g.Errors++
		}
	}
	for name, want := range sums {
		got := groupByName(t, s, name)
		if got.Requests != want.Requests || got.Errors != want.Errors ||
			got.Series != want.Series || got.Samples != want.Samples {
			t.Errorf("%s: got %+v, want sums %+v", name, got, *want)
		}
		if math.Abs(got.Duration-want.Duration) > 1e-9 {
			t.Errorf("%s: duration %v, want sum %v", name, got.Duration, want.Duration)
		}
	}
	th := groupByName(t, s, "thanos")
	if th.Requests != 3 || th.Errors != 1 || th.Series != 6 || th.Samples != 60 {
		t.Errorf("thanos totals wrong: %+v", th)
	}
	if th.Duration <= 0 {
		t.Errorf("thanos duration = %v, want > 0", th.Duration)
	}
}

func TestDuration_IsPositive_AfterSleep(t *testing.T) {
	r := NewRecorder(testGroups())
	e := r.Begin(req(0, "q"))
	time.Sleep(5 * time.Millisecond)
	e.Finish(0, 0, nil)
	s := r.Stats()
	d := s.Requests[0].Duration
	if d < 0.004 {
		t.Errorf("request duration = %v, want >= 0.004", d)
	}
	if g := groupByName(t, s, "thanos"); math.Abs(g.Duration-d) > 1e-9 {
		t.Errorf("group duration = %v, want %v", g.Duration, d)
	}
}

func TestGroups_InOrdinalOrder_WithIdleGroupZeros(t *testing.T) {
	r := NewRecorder(testGroups())
	r.Begin(req(1, "q")).Finish(4, 8, nil)
	s := r.Stats()

	if len(s.Groups) != 3 {
		t.Fatalf("got %d groups, want 3", len(s.Groups))
	}
	for i, name := range []string{"thanos", "victoria", "idle"} {
		g := s.Groups[i]
		if g.Name != name || g.Ordinal != i {
			t.Errorf("groups[%d] = %s/%d, want %s/%d", i, g.Name, g.Ordinal, name, i)
		}
	}
	idle := s.Groups[2]
	if idle.Requests != 0 || idle.Errors != 0 || idle.Series != 0 || idle.Samples != 0 || idle.Duration != 0 {
		t.Errorf("idle group not zero: %+v", idle)
	}
	if !reflect.DeepEqual(idle.Labels, map[string]string{"backend": "idle"}) {
		t.Errorf("idle labels = %v", idle.Labels)
	}
	if s.Requests[0].Group != "victoria" {
		t.Errorf("request group = %q, want victoria", s.Requests[0].Group)
	}
}

func TestStats_ListsGroups_WhenNoRequests(t *testing.T) {
	s := NewRecorder(testGroups()).Stats()
	if len(s.Groups) != 3 || len(s.Requests) != 0 || s.RequestsTruncated != 0 {
		t.Errorf("unexpected stats: %+v", s)
	}
}

func TestFinish_RecordsError(t *testing.T) {
	r := NewRecorder(testGroups())
	r.Begin(req(0, "bad")).Finish(0, 0, errors.New("backend down"))
	r.Begin(req(0, "good")).Finish(1, 2, nil)
	s := r.Stats()

	bad, good := s.Requests[0], s.Requests[1]
	if bad.Status != StatusError || bad.Error != "backend down" {
		t.Errorf("bad = %+v", bad)
	}
	if good.Status != StatusSuccess || good.Error != "" {
		t.Errorf("good = %+v", good)
	}
	if g := groupByName(t, s, "thanos"); g.Errors != 1 || g.Requests != 2 {
		t.Errorf("group = %+v", g)
	}

	m := toMap(t, s)
	reqs := m["requests"].([]any)
	if _, ok := reqs[1].(map[string]any)["error"]; ok {
		t.Error("success request has an error key in JSON")
	}
	if got := reqs[0].(map[string]any)["error"]; got != "backend down" {
		t.Errorf("error json = %v", got)
	}
	if got := reqs[0].(map[string]any)["status"]; got != "error" {
		t.Errorf("status json = %v", got)
	}
}

func TestFinish_CountsOnce_WhenCalledTwice(t *testing.T) {
	r := NewRecorder(testGroups())
	e := r.Begin(req(0, "q"))
	e.Finish(3, 30, nil)
	e.Finish(7, 70, errors.New("late"))
	s := r.Stats()
	g := groupByName(t, s, "thanos")
	if g.Requests != 1 || g.Series != 3 || g.Samples != 30 || g.Errors != 0 {
		t.Errorf("group = %+v", g)
	}
	if rs := s.Requests[0]; rs.Status != StatusSuccess || rs.Series != 3 || rs.Samples != 30 {
		t.Errorf("request = %+v", rs)
	}
}

func TestRequestFields_RoundTrip(t *testing.T) {
	r := NewRecorder(testGroups())
	r.Begin(Request{
		GroupOrdinal: 0,
		Op:           "query_range",
		Path:         PathRaw,
		Query:        `up{job="x"}`,
		Start:        time.Unix(1760190000, 500_000_000),
		End:          time.Unix(1760193600, 0),
		Step:         14 * time.Second,
	}).Finish(1, 2, nil)
	r.Begin(Request{GroupOrdinal: 0, Op: "query", Query: "up", Start: time.Unix(5, 0), End: time.Unix(5, 0)}).Finish(0, 0, nil)

	s := r.Stats()
	a := s.Requests[0]
	if a.Op != "query_range" || a.Path != "raw" || a.Query != `up{job="x"}` {
		t.Errorf("request = %+v", a)
	}
	if a.Start != 1760190000.5 || a.End != 1760193600 || a.Step != 14 {
		t.Errorf("times = %v %v %v", a.Start, a.End, a.Step)
	}

	m := toMap(t, s)
	reqs := m["requests"].([]any)
	first := reqs[0].(map[string]any)
	for _, k := range []string{"group", "op", "path", "query", "start", "end", "step", "duration", "series", "samples", "status"} {
		if _, ok := first[k]; !ok {
			t.Errorf("first request missing key %q", k)
		}
	}
	second := reqs[1].(map[string]any)
	if _, ok := second["step"]; ok {
		t.Error("step present in JSON when zero")
	}
	if _, ok := second["path"]; ok {
		t.Error("path present in JSON when empty")
	}
	if second["start"] != float64(5) || second["end"] != float64(5) {
		t.Errorf("instant start/end = %v/%v", second["start"], second["end"])
	}
}

func TestStatsJSON_FieldNames(t *testing.T) {
	r := NewRecorder(testGroups())
	r.Begin(req(0, "q")).Finish(1, 2, nil)
	m := toMap(t, r.Stats())

	for _, k := range []string{"groups", "requests", "requestsTruncated"} {
		if _, ok := m[k]; !ok {
			t.Errorf("top-level key %q missing", k)
		}
	}
	groups := m["groups"].([]any)
	g := groups[0].(map[string]any)
	for _, k := range []string{"name", "ordinal", "labels", "requests", "errors", "series", "samples", "duration"} {
		if _, ok := g[k]; !ok {
			t.Errorf("group key %q missing", k)
		}
	}
	if g["name"] != "thanos" || g["ordinal"] != float64(0) {
		t.Errorf("group = %v", g)
	}
	if l, _ := g["labels"].(map[string]any); l["backend"] != "thanos" {
		t.Errorf("labels = %v", g["labels"])
	}
	if m["requestsTruncated"] != float64(0) {
		t.Errorf("requestsTruncated = %v", m["requestsTruncated"])
	}
}

func TestRecorder_ConcurrentRecording_TotalsExact(t *testing.T) {
	const workers, perWorker = 16, 20
	r := NewRecorder(testGroups())
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				e := r.Begin(req(w%2, fmt.Sprintf("w%d-%d", w, i)))
				var err error
				if i%5 == 0 {
					err = errors.New("x")
				}
				e.Finish(1, 3, err)
				_ = r.Stats()
			}
		}(w)
	}
	wg.Wait()

	s := r.Stats()
	total := workers * perWorker
	var reqs, errs int
	var series, samples int64
	for _, g := range s.Groups {
		reqs += g.Requests
		errs += g.Errors
		series += g.Series
		samples += g.Samples
	}
	if reqs != total || series != int64(total) || samples != int64(3*total) || errs != workers*(perWorker/5) {
		t.Errorf("totals reqs=%d errs=%d series=%d samples=%d", reqs, errs, series, samples)
	}
	if len(s.Requests) != MaxRequests || s.RequestsTruncated != total-MaxRequests {
		t.Errorf("len=%d truncated=%d", len(s.Requests), s.RequestsTruncated)
	}
}

func TestRecorders_Isolated_WhenUsedConcurrently(t *testing.T) {
	a, b := NewRecorder(testGroups()), NewRecorder(testGroups())
	var wg sync.WaitGroup
	for _, tc := range []struct {
		r      *Recorder
		prefix string
	}{{a, "a"}, {b, "b"}} {
		for w := 0; w < 4; w++ {
			wg.Add(1)
			go func(r *Recorder, prefix string) {
				defer wg.Done()
				for i := 0; i < 10; i++ {
					r.Begin(req(0, prefix)).Finish(1, 1, nil)
				}
			}(tc.r, tc.prefix)
		}
	}
	wg.Wait()

	for _, tc := range []struct {
		r      *Recorder
		prefix string
	}{{a, "a"}, {b, "b"}} {
		s := tc.r.Stats()
		if len(s.Requests) != 40 {
			t.Errorf("%s: got %d requests, want 40", tc.prefix, len(s.Requests))
		}
		for _, rs := range s.Requests {
			if rs.Query != tc.prefix {
				t.Fatalf("recorder %s saw entry %q", tc.prefix, rs.Query)
			}
		}
	}
}

func TestFromContext_Nil_WhenNoRecorder(t *testing.T) {
	if r := FromContext(context.Background()); r != nil {
		t.Errorf("FromContext = %v, want nil", r)
	}
}

func TestContext_RecorderRoundTrip(t *testing.T) {
	r := NewRecorder(nil)
	if got := FromContext(NewContext(context.Background(), r)); got != r {
		t.Errorf("FromContext = %p, want %p", got, r)
	}
}

func TestContext_PathRoundTrip(t *testing.T) {
	if got := PathFromContext(context.Background()); got != "" {
		t.Errorf("default path = %q, want empty", got)
	}
	ctx := WithPath(context.Background(), PathRaw)
	if got := PathFromContext(ctx); got != PathRaw {
		t.Errorf("path = %q, want %q", got, PathRaw)
	}
	if got := PathFromContext(WithPath(ctx, PathPushdown)); got != PathPushdown {
		t.Errorf("overridden path = %q, want %q", got, PathPushdown)
	}
}

func TestPlan_FollowsBeginOrder_WhenFinishedOutOfOrder(t *testing.T) {
	r := NewRecorder(testGroups())
	var ds []*Decision
	for i := 0; i < 5; i++ {
		q := fmt.Sprintf("q%d", i)
		ds = append(ds, r.BeginDecision("pushdown", func() string { return q }, i))
	}
	for _, i := range []int{3, 0, 4, 2, 1} {
		ds[i].Finish("res", fmt.Sprintf("why%d", i))
	}
	s := r.Stats()
	if len(s.Plan) != 5 {
		t.Fatalf("got %d plan entries, want 5", len(s.Plan))
	}
	for i, d := range s.Plan {
		want := DecisionStats{Kind: "pushdown", Query: fmt.Sprintf("q%d", i), Result: "res", Reason: fmt.Sprintf("why%d", i), Depth: i}
		if d != want {
			t.Errorf("plan[%d] = %+v, want %+v", i, d, want)
		}
	}
}

func TestPlan_CappedAtMax_WhenMoreDecisionsFinished(t *testing.T) {
	const total = 150
	r := NewRecorder(testGroups())
	calls := 0
	for i := 0; i < total; i++ {
		d := r.BeginDecision("k", func() string { calls++; return "q" }, 0)
		d.Finish("res", "why")
	}
	s := r.Stats()
	if len(s.Plan) != MaxDecisions {
		t.Errorf("got %d plan entries, want %d", len(s.Plan), MaxDecisions)
	}
	if s.PlanTruncated != total-MaxDecisions {
		t.Errorf("PlanTruncated = %d, want %d", s.PlanTruncated, total-MaxDecisions)
	}
	if calls != MaxDecisions {
		t.Errorf("query() called %d times, want %d", calls, MaxDecisions)
	}
}

func TestPlan_DiscardTakesNoSlot_AndRequestsRenderNull(t *testing.T) {
	r := NewRecorder(testGroups())
	d0 := r.BeginDecision("k", func() string { return "dropped" }, 0)
	d1 := r.BeginDecision("k", func() string { return "first" }, 0)
	d2 := r.BeginDecision("k", func() string { return "second" }, 1)

	rq := func(d *Decision, q string) {
		rr := req(0, q)
		rr.Decision = d
		r.Begin(rr).Finish(1, 1, nil)
	}
	rq(d0, "on-discarded")
	rq(d1, "on-first")
	rq(d2, "on-second")
	rq(nil, "none")

	d0.Discard()
	d1.Finish("res", "why")
	d2.Finish("res", "why")

	s := r.Stats()
	if len(s.Plan) != 2 || s.Plan[0].Query != "first" || s.Plan[1].Query != "second" {
		t.Fatalf("plan = %+v, want [first second]", s.Plan)
	}
	if s.PlanTruncated != 0 {
		t.Errorf("PlanTruncated = %d, want 0", s.PlanTruncated)
	}

	b, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	var out struct {
		Requests []map[string]any `json:"requests"`
	}
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{"on-discarded": nil, "on-first": float64(0), "on-second": float64(1), "none": nil}
	if len(out.Requests) != len(want) {
		t.Fatalf("got %d requests, want %d", len(out.Requests), len(want))
	}
	for _, rm := range out.Requests {
		v, present := rm["decision"]
		if !present {
			t.Errorf("request %v: decision key missing, want explicit null or index", rm["query"])
			continue
		}
		if w := want[rm["query"].(string)]; v != w {
			t.Errorf("request %v: decision = %v, want %v", rm["query"], v, w)
		}
	}
	if !strings.Contains(string(b), `"decision":null`) {
		t.Errorf(`JSON lacks literal "decision":null: %s`, b)
	}
}

func TestDecision_NilSafe(t *testing.T) {
	var r *Recorder
	d := r.BeginDecision("k", func() string { return "q" }, 3)
	if d != nil {
		t.Fatalf("nil recorder returned non-nil decision")
	}
	d.Finish("a", "b")
	d.Discard()
	if got := d.Depth(); got != -1 {
		t.Errorf("nil Depth() = %d, want -1", got)
	}
	r.RecordWin(0)
	r.RecordDrop(0, 1)
	r.RecordFilled(1, 2)
	if got := DecisionFromContext(context.Background()); got != nil {
		t.Errorf("DecisionFromContext(empty) = %v, want nil", got)
	}
}

func TestDecision_DepthAndContext(t *testing.T) {
	r := NewRecorder(testGroups())
	d := r.BeginDecision("k", func() string { return "q" }, 4)
	if d == nil {
		t.Fatal("BeginDecision returned nil for non-nil recorder")
	}
	if got := d.Depth(); got != 4 {
		t.Errorf("Depth() = %d, want 4", got)
	}
	if got := DecisionFromContext(WithDecision(context.Background(), d)); got != d {
		t.Errorf("DecisionFromContext = %v, want %v", got, d)
	}
}

func TestDedup_OneWinnerTwoLosers(t *testing.T) {
	r := NewRecorder([]Group{{Name: "g0", Ordinal: 0}, {Name: "g1", Ordinal: 1}, {Name: "g2", Ordinal: 2}})
	r.RecordWin(0)
	r.RecordDrop(0, 1)
	r.RecordDrop(0, 2)
	r.RecordFilled(2, 5)
	s := r.Stats()

	g0, g1, g2 := groupByName(t, s, "g0"), groupByName(t, s, "g1"), groupByName(t, s, "g2")
	if g0.Dedup.SeriesWon != 1 || g0.Dedup.SeriesDropped != 0 || len(g0.Dedup.DroppedTo) != 0 {
		t.Errorf("g0 dedup = %+v, want won=1 dropped=0", g0.Dedup)
	}
	wantTo := []DroppedTo{{Ordinal: 0, Name: "g0", Series: 1}}
	for _, g := range []GroupStats{g1, g2} {
		if g.Dedup.SeriesDropped != 1 || g.Dedup.SeriesWon != 0 {
			t.Errorf("%s dedup = %+v, want dropped=1 won=0", g.Name, g.Dedup)
		}
		if !reflect.DeepEqual(g.Dedup.DroppedTo, wantTo) {
			t.Errorf("%s droppedTo = %+v, want %+v", g.Name, g.Dedup.DroppedTo, wantTo)
		}
	}
	if g2.Dedup.SamplesFilled != 5 || g1.Dedup.SamplesFilled != 0 || g0.Dedup.SamplesFilled != 0 {
		t.Errorf("samplesFilled = %d/%d/%d, want 0/0/5", g0.Dedup.SamplesFilled, g1.Dedup.SamplesFilled, g2.Dedup.SamplesFilled)
	}
}

func TestDedup_KeyedByOrdinal_WhenGroupsShareName(t *testing.T) {
	r := NewRecorder([]Group{{Name: "same", Ordinal: 0}, {Name: "same", Ordinal: 1}, {Name: "other", Ordinal: 2}})
	r.RecordWin(0)
	r.RecordDrop(0, 2)
	r.RecordWin(1)
	r.RecordWin(1)
	r.RecordFilled(1, 3)
	s := r.Stats()

	if g := s.Groups[0].Dedup; g.SeriesWon != 1 || g.SamplesFilled != 0 {
		t.Errorf("ordinal 0 dedup = %+v, want won=1 filled=0", g)
	}
	if g := s.Groups[1].Dedup; g.SeriesWon != 2 || g.SamplesFilled != 3 {
		t.Errorf("ordinal 1 dedup = %+v, want won=2 filled=3", g)
	}
	want := []DroppedTo{{Ordinal: 0, Name: "same", Series: 1}}
	if got := s.Groups[2].Dedup.DroppedTo; !reflect.DeepEqual(got, want) {
		t.Errorf("ordinal 2 droppedTo = %+v, want %+v", got, want)
	}
}

func TestDedup_AndPlan_AreConsistent_UnderConcurrency(t *testing.T) {
	const workers, per = 20, 10
	r := NewRecorder([]Group{{Name: "g0", Ordinal: 0}, {Name: "g1", Ordinal: 1}})
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < per; i++ {
				d := r.BeginDecision("k", func() string { return "q" }, 0)
				d.Finish("res", "why")
				r.RecordWin(0)
				r.RecordDrop(0, 1)
				r.RecordFilled(1, 2)
			}
		}()
	}
	wg.Wait()

	const total = workers * per
	s := r.Stats()
	if len(s.Plan) != MaxDecisions || s.PlanTruncated != total-MaxDecisions {
		t.Errorf("plan = %d kept, %d truncated; want %d, %d", len(s.Plan), s.PlanTruncated, MaxDecisions, total-MaxDecisions)
	}
	if got := s.Groups[0].Dedup.SeriesWon; got != total {
		t.Errorf("g0 seriesWon = %d, want %d", got, total)
	}
	g1 := s.Groups[1].Dedup
	if g1.SeriesDropped != total || g1.SamplesFilled != 2*total {
		t.Errorf("g1 dedup = %+v, want dropped=%d filled=%d", g1, total, 2*total)
	}
	if len(g1.DroppedTo) != 1 || g1.DroppedTo[0].Series != total {
		t.Errorf("g1 droppedTo = %+v, want one entry with series=%d", g1.DroppedTo, total)
	}
}

func TestRecorder_PlanFull(t *testing.T) {
	var nilRec *Recorder
	if !nilRec.PlanFull() {
		t.Fatal("nil recorder: PlanFull = false, want true")
	}
	rec := NewRecorder(nil)
	for i := 0; i < MaxDecisions; i++ {
		if rec.PlanFull() {
			t.Fatalf("PlanFull = true after %d stored decisions", i)
		}
		rec.BeginDecision("aggregate", func() string { return "q" }, 0).Finish("pushed", "")
	}
	if !rec.PlanFull() {
		t.Fatalf("PlanFull = false after %d stored decisions", MaxDecisions)
	}
}

func TestPlan_KeepsEnclosingDecision_WhenInnerOnesOverflow(t *testing.T) {
	const inner = 150
	r := NewRecorder(testGroups())
	calls := 0
	outer := r.BeginDecision("subquery", func() string { calls++; return "outer" }, 0)
	e := r.Begin(req(0, "m"))
	e.req.Decision = outer
	for i := 0; i < inner; i++ {
		d := r.BeginDecision("k", func() string { calls++; return fmt.Sprintf("inner%d", i) }, 1)
		d.Finish("res", "why")
	}
	outer.Finish("res", "why")
	e.Finish(1, 1, nil)

	s := r.Stats()
	if len(s.Plan) != MaxDecisions {
		t.Fatalf("got %d plan entries, want %d", len(s.Plan), MaxDecisions)
	}
	if s.Plan[0].Query != "outer" {
		t.Errorf("plan[0].Query = %q, want outer", s.Plan[0].Query)
	}
	if s.Plan[MaxDecisions-1].Query != fmt.Sprintf("inner%d", MaxDecisions-2) {
		t.Errorf("last plan entry = %q, want inner%d", s.Plan[MaxDecisions-1].Query, MaxDecisions-2)
	}
	if s.PlanTruncated != inner+1-MaxDecisions {
		t.Errorf("PlanTruncated = %d, want %d", s.PlanTruncated, inner+1-MaxDecisions)
	}
	if calls != MaxDecisions+1 {
		t.Errorf("query() called %d times, want %d", calls, MaxDecisions+1)
	}
	if s.Requests[0].Decision == nil || *s.Requests[0].Decision != 0 {
		t.Errorf("request decision = %v, want 0", s.Requests[0].Decision)
	}
}

func TestPlan_EvictedDecision_RendersRequestNull(t *testing.T) {
	r := NewRecorder(testGroups())
	open := r.BeginDecision("k", func() string { return "open" }, 0)
	var last *Decision
	for i := 0; i < MaxDecisions; i++ {
		last = r.BeginDecision("k", func() string { return "q" }, 1)
		last.Finish("res", "why")
	}
	e := r.Begin(req(0, "m"))
	e.req.Decision = last
	e.Finish(1, 1, nil)
	open.Finish("res", "why")

	s := r.Stats()
	if len(s.Plan) != MaxDecisions || s.Plan[0].Query != "open" {
		t.Fatalf("plan[0] = %+v of %d, want the open decision first", s.Plan[0], len(s.Plan))
	}
	if s.PlanTruncated != 1 {
		t.Errorf("PlanTruncated = %d, want 1", s.PlanTruncated)
	}
	if s.Requests[0].Decision != nil {
		t.Errorf("request decision = %d, want nil for an evicted decision", *s.Requests[0].Decision)
	}
}

func TestRequestStats_CarryGroupOrdinal(t *testing.T) {
	rec := NewRecorder([]Group{{Name: "same", Ordinal: 0}, {Name: "same", Ordinal: 1}})
	rec.Begin(Request{GroupOrdinal: 1, Op: "query"}).Finish(1, 1, nil)
	rec.Begin(Request{GroupOrdinal: 0, Op: "query"}).Finish(1, 1, nil)
	got := rec.Stats().Requests
	if len(got) != 2 || got[0].Ordinal != 1 || got[1].Ordinal != 0 {
		t.Fatalf("request ordinals = %+v, want [1 0]", got)
	}
}
