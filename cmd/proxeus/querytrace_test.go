package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/util/notifications"
	"github.com/prometheus/prometheus/util/teststorage"
	"github.com/prometheus/prometheus/web"
	api_v1 "github.com/prometheus/prometheus/web/api/v1"
	yaml "gopkg.in/yaml.v2"

	proxyconfig "github.com/pvlltvk/proxeus/pkg/config"
	"github.com/pvlltvk/proxeus/pkg/proxystorage"
	"github.com/pvlltvk/proxeus/pkg/querystats"
)

// traceNow is the query time; the backends hold 15s samples for the ten
// minutes before it.
var traceNow = time.Unix(1_800_000_000, 0)

const traceConfig = `
proxeus:
  cross_group_dedup: true
  cross_group_dedup_fill_gaps: true
  cross_group_exact: %t
  server_groups:
    - name: first
      static_configs:
        - targets: [%s]
      labels:
        backend: first
    - name: second
      static_configs:
        - targets: [%s]
      labels:
        backend: second
`

type traceSample struct {
	job, instance string
	// holeFrom..holeTo (minutes before traceNow) is left out of the series.
	holeFrom, holeTo int
}

// newTraceBackend serves the Prometheus API over a storage holding x and the classic
// histogram y_bucket for the given series, the way a real backend does.
func newTraceBackend(t *testing.T, series ...traceSample) string {
	t.Helper()
	st := teststorage.New(t)
	app := st.Appender(context.Background())
	for _, s := range series {
		for sec := -600; sec <= 0; sec += 15 {
			if s.holeFrom != s.holeTo && sec < -s.holeTo*60 && sec >= -s.holeFrom*60 {
				continue
			}
			ts := traceNow.Add(time.Duration(sec) * time.Second).UnixMilli()
			lbls := labels.FromStrings("__name__", "x", "job", s.job, "instance", s.instance)
			if _, err := app.Append(0, lbls, ts, 1); err != nil {
				t.Fatal(err)
			}
			for i, le := range []string{"0.1", "1", "10", "+Inf"} {
				bucket := labels.FromStrings("__name__", "y_bucket", "job", s.job, "instance", s.instance, "le", le)
				if _, err := app.Append(0, bucket, ts, float64((sec+600)/15*(i+1))); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if err := app.Commit(); err != nil {
		t.Fatal(err)
	}

	reg := prometheus.NewRegistry()
	notifs := notifications.NewNotifications(1, reg)
	h := web.New(nil, &web.Options{
		Registerer: reg,
		Gatherer:   reg,
		Context:    context.Background(),
		Storage:    st,
		QueryEngine: promql.NewEngine(promql.EngineOpts{
			MaxSamples:    1e6,
			Timeout:       time.Minute,
			LookbackDelta: 5 * time.Minute,
		}),
		LookbackDelta:       5 * time.Minute,
		ListenAddresses:     []string{":0"},
		RoutePrefix:         "/",
		ExternalURL:         &url.URL{Scheme: "http", Host: "localhost", Path: "/"},
		Version:             &web.PrometheusVersion{},
		Flags:               map[string]string{},
		NotificationsGetter: notifs.Get,
		NotificationsSub:    notifs.Sub,
	})
	h.SetReady(web.Ready)
	srv := httptest.NewServer(h.HTTPHandler())
	t.Cleanup(srv.Close)
	return strings.TrimPrefix(srv.URL, "http://")
}

type traceHarness struct {
	handler http.Handler
	engine  *promql.Engine
	ps      *proxystorage.ProxyStorage
}

// newTraceHarness wires a real ProxyStorage over two HTTP backends with
// overlapping data. Both backends hold x{job="a",instance="1"}; the
// first has a hole in it that the second can fill, plus x{job="b"}; the second
// also has x{job="c"}.
func newTraceHarness(t *testing.T, exact bool) *traceHarness {
	t.Helper()
	first := newTraceBackend(t,
		traceSample{job: "a", instance: "1", holeFrom: 9, holeTo: 1},
		traceSample{job: "b", instance: "2"},
	)
	second := newTraceBackend(t,
		traceSample{job: "a", instance: "1"},
		traceSample{job: "c", instance: "3"},
	)

	return newProxyHarness(t, fmt.Sprintf(traceConfig, exact, first, second))
}

// newProxyHarness serves a real ProxyStorage loaded from cfgYAML the way main
// does: the engine carries the NodeReplacer, and the API handler has the stats
// renderer and the stats and partial-response wrappers in front of it.
func newProxyHarness(t *testing.T, cfgYAML string) *traceHarness {
	t.Helper()
	cfg := &proxyconfig.Config{}
	if err := yaml.Unmarshal([]byte(cfgYAML), cfg); err != nil {
		t.Fatal(err)
	}
	ps, err := proxystorage.NewProxyStorage(func(int64) int64 {
		return int64(config.DefaultGlobalConfig.EvaluationInterval) / int64(time.Millisecond)
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := ps.ApplyConfig(cfg); err != nil {
		t.Fatalf("ApplyConfig: %v", err)
	}

	engine := promql.NewEngine(promql.EngineOpts{
		MaxSamples:           1e6,
		Timeout:              time.Minute,
		LookbackDelta:        5 * time.Minute,
		EnablePerStepStats:   true,
		EnableAtModifier:     true,
		EnableNegativeOffset: true,
	})
	engine.NodeReplacer = ps.NodeReplacer

	reg := prometheus.NewRegistry()
	notifs := notifications.NewNotifications(1, reg)
	h := web.New(nil, &web.Options{
		Registerer:          reg,
		Gatherer:            reg,
		Context:             context.Background(),
		Storage:             ps,
		LocalStorage:        ps,
		ExemplarStorage:     ps,
		QueryEngine:         engine,
		LookbackDelta:       5 * time.Minute,
		ListenAddresses:     []string{":0"},
		RoutePrefix:         "/",
		ExternalURL:         &url.URL{Scheme: "http", Host: "localhost", Path: "/"},
		Version:             &web.PrometheusVersion{},
		Flags:               map[string]string{},
		NotificationsGetter: notifs.Get,
		NotificationsSub:    notifs.Sub,
		StatsRenderer:       renderQueryStats,
	})
	h.SetReady(web.Ready)
	return &traceHarness{
		handler: harnessRoutes(h.HTTPHandler(), ps),
		engine:  engine,
		ps:      ps,
	}
}

// harnessRoutes routes the way main does for the endpoints the tests use:
// metadata goes to proxeus' own handler, everything else to the Prometheus API.
func harnessRoutes(api http.Handler, ps *proxystorage.ProxyStorage) http.Handler {
	promHandler := withPartialResponse(withQueryStats(api, "/", queryStatsGroups(ps)), "/", ps)
	metadata := withPartialResponse(http.HandlerFunc(ps.MetadataHandler), "/", ps)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/metadata" {
			metadata.ServeHTTP(w, r)
			return
		}
		promHandler.ServeHTTP(w, r)
	})
}

func traceForm(endpoint, query string, extra ...string) url.Values {
	form := url.Values{"query": {query}}
	if endpoint == "/api/v1/query" {
		form.Set("time", strconv.FormatInt(traceNow.Unix(), 10))
	} else {
		form.Set("start", strconv.FormatInt(traceNow.Add(-9*time.Minute).Unix(), 10))
		form.Set("end", strconv.FormatInt(traceNow.Unix(), 10))
		form.Set("step", "60")
	}
	for i := 0; i+1 < len(extra); i += 2 {
		form.Set(extra[i], extra[i+1])
	}
	return form
}

// traceBackends runs the query with stats=true and decodes data.stats.backends
// both typed and as raw JSON, so that explicit nulls can be told from absent
// fields.
func (h *traceHarness) traceBackends(t *testing.T, endpoint, query string) (querystats.Stats, map[string]any) {
	t.Helper()
	resp := doQuery(t, h.handler, http.MethodGet, endpoint, traceForm(endpoint, query, "stats", "true"))
	raw, ok := resp.Data.Stats["backends"]
	if !ok {
		t.Fatalf("%s %s: stats has no backends: %v", endpoint, query, resp.Data.Stats)
	}
	var typed querystats.Stats
	if err := json.Unmarshal(raw, &typed); err != nil {
		t.Fatal(err)
	}
	var generic map[string]any
	if err := json.Unmarshal(raw, &generic); err != nil {
		t.Fatal(err)
	}
	return typed, generic
}

var traceEndpoints = []string{"/api/v1/query", "/api/v1/query_range"}

func requireTraceRequests(t *testing.T, st querystats.Stats, generic map[string]any, wantPath string, wantDecision *int) {
	t.Helper()
	reqs, _ := generic["requests"].([]any)
	if len(reqs) == 0 || len(reqs) != len(st.Requests) {
		t.Fatalf("requests = %v, want some", generic["requests"])
	}
	for i, r := range reqs {
		rm := r.(map[string]any)
		dec, present := rm["decision"]
		if !present {
			t.Fatalf("request %d has no decision key: %v", i, rm)
		}
		if st.Requests[i].Path != wantPath {
			t.Fatalf("request %d path = %q, want %q: %+v", i, st.Requests[i].Path, wantPath, st.Requests[i])
		}
		switch {
		case wantDecision == nil && dec != nil:
			t.Fatalf("request %d decision = %v, want explicit null", i, dec)
		case wantDecision != nil && dec != float64(*wantDecision):
			t.Fatalf("request %d decision = %v, want %d", i, dec, *wantDecision)
		}
	}
}

func intPtr(i int) *int { return &i }

// AC-1: a pushable aggregate is one pushed decision, and the requests to both
// groups point at it.
func TestQueryTraceE2E_PushedAggregateLinksBothGroups(t *testing.T) {
	h := newTraceHarness(t, false)
	for _, endpoint := range traceEndpoints {
		t.Run(endpoint, func(t *testing.T) {
			st, generic := h.traceBackends(t, endpoint, "sum by (job) (x)")

			if len(st.Plan) != 1 {
				t.Fatalf("plan = %+v, want exactly one decision", st.Plan)
			}
			want := querystats.DecisionStats{Kind: "aggregate", Query: "sum by (job) (x)", Result: "pushed", Reason: "", Depth: 0}
			if st.Plan[0] != want {
				t.Fatalf("plan[0] = %+v, want %+v", st.Plan[0], want)
			}
			if st.PlanTruncated != 0 {
				t.Fatalf("planTruncated = %d, want 0", st.PlanTruncated)
			}
			requireTraceRequests(t, st, generic, querystats.PathPushdown, intPtr(0))
			seen := map[string]int{}
			for _, r := range st.Requests {
				seen[r.Group]++
			}
			if len(st.Requests) != 2 || seen["first"] != 1 || seen["second"] != 1 {
				t.Fatalf("requests per group = %v (%+v), want one each for first and second", seen, st.Requests)
			}
			plan, _ := generic["plan"].([]any)
			first := plan[0].(map[string]any)
			if first["result"] != "pushed" || first["kind"] != "aggregate" || first["depth"] != float64(0) || first["reason"] != "" {
				t.Fatalf("plan JSON = %v", first)
			}
		})
	}
}

// AC-2: the inner aggregate of an unsupported call is still pushed.
func TestQueryTraceE2E_FallbackCallPushesInnerAggregate(t *testing.T) {
	h := newTraceHarness(t, false)
	for _, endpoint := range traceEndpoints {
		t.Run(endpoint, func(t *testing.T) {
			st, generic := h.traceBackends(t, endpoint, "histogram_quantile(0.9, sum by (le) (rate(y_bucket[5m])))")

			if len(st.Plan) != 2 {
				t.Fatalf("plan = %+v, want two decisions", st.Plan)
			}
			if p := st.Plan[0]; p.Kind != "call" || p.Result != "fallback" || p.Reason != "nested_aggregate" || p.Depth != 0 {
				t.Fatalf("plan[0] = %+v, want call fallback nested_aggregate at depth 0", p)
			}
			if p := st.Plan[1]; p.Kind != "aggregate" || p.Result != "pushed" || p.Depth != 1 || p.Query != "sum by (le) (rate(y_bucket[5m]))" {
				t.Fatalf("plan[1] = %+v, want the inner aggregate pushed at depth 1", p)
			}
			requireTraceRequests(t, st, generic, querystats.PathPushdown, intPtr(1))
			seen := map[string]int{}
			for _, r := range st.Requests {
				seen[r.Group]++
			}
			if len(st.Requests) != 2 || seen["first"] != 1 || seen["second"] != 1 {
				t.Fatalf("requests per group = %v (%+v), want one each for first and second", seen, st.Requests)
			}
		})
	}
}

// AC-3: in exact mode every decision falls back and the fetches are raw with
// an explicit null decision.
func TestQueryTraceE2E_ExactModeRequestsAreRawWithNullDecision(t *testing.T) {
	h := newTraceHarness(t, true)
	for _, endpoint := range traceEndpoints {
		t.Run(endpoint, func(t *testing.T) {
			st, generic := h.traceBackends(t, endpoint, "sum(x)")

			want := []querystats.DecisionStats{
				{Kind: "aggregate", Query: "sum(x)", Result: "fallback", Reason: "exact", Depth: 0},
				{Kind: "vector_selector", Query: "x", Result: "fallback", Reason: "exact", Depth: 1},
			}
			if len(st.Plan) != len(want) || st.Plan[0] != want[0] || st.Plan[1] != want[1] {
				t.Fatalf("plan = %+v, want %+v", st.Plan, want)
			}
			requireTraceRequests(t, st, generic, querystats.PathRaw, nil)
		})
	}
}

// AC-4: a selector over a series both groups hold shows the dedup outcome per
// group.
func TestQueryTraceE2E_OverlappingSeriesReportDedupPerGroup(t *testing.T) {
	h := newTraceHarness(t, false)
	for _, endpoint := range traceEndpoints {
		t.Run(endpoint, func(t *testing.T) {
			st, generic := h.traceBackends(t, endpoint, "x")

			if len(st.Plan) != 1 || st.Plan[0].Kind != "vector_selector" || st.Plan[0].Result != "pushed" || st.Plan[0].Query != "x" {
				t.Fatalf("plan = %+v, want the selector pushed", st.Plan)
			}
			requireTraceRequests(t, st, generic, querystats.PathPushdown, intPtr(0))

			if len(st.Groups) != 2 || st.Groups[0].Name != "first" || st.Groups[1].Name != "second" {
				t.Fatalf("groups = %+v, want first, second", st.Groups)
			}
			win, lose := st.Groups[0].Dedup, st.Groups[1].Dedup
			if win.SeriesWon != 1 || win.SeriesDropped != 0 || len(win.DroppedTo) != 0 {
				t.Fatalf("first dedup = %+v, want won 1, dropped 0", win)
			}
			wantTo := []querystats.DroppedTo{{Ordinal: 0, Name: "first", Series: 1}}
			if lose.SeriesWon != 0 || lose.SeriesDropped != 1 || len(lose.DroppedTo) != 1 || lose.DroppedTo[0] != wantTo[0] {
				t.Fatalf("second dedup = %+v, want dropped 1 to %+v", lose, wantTo)
			}
			groups, _ := generic["groups"].([]any)
			dedup := groups[1].(map[string]any)["dedup"].(map[string]any)
			droppedTo := dedup["droppedTo"].([]any)[0].(map[string]any)
			if dedup["seriesDropped"] != float64(1) || droppedTo["name"] != "first" || droppedTo["series"] != float64(1) {
				t.Fatalf("second dedup JSON = %v", dedup)
			}
		})
	}
}

// The second group supplies the samples the first one is missing.
func TestQueryTraceE2E_RangeQueryReportsGapFill(t *testing.T) {
	h := newTraceHarness(t, false)
	st, _ := h.traceBackends(t, "/api/v1/query_range", "x")

	if got := st.Groups[0].Dedup.SamplesFilled; got != 0 {
		t.Fatalf("first samplesFilled = %d, want 0 (it is the winner)", got)
	}
	// The first group lacks the steps 240s, 180s and 120s before now.
	if got := st.Groups[1].Dedup.SamplesFilled; got != 3 {
		t.Fatalf("second samplesFilled = %d, want 3 (%+v)", got, st.Groups)
	}
}

func TestQueryTraceE2E_NoStatsParamHasNoStatsKey(t *testing.T) {
	h := newTraceHarness(t, false)
	for _, endpoint := range traceEndpoints {
		t.Run(endpoint, func(t *testing.T) {
			resp := doQuery(t, h.handler, http.MethodGet, endpoint, traceForm(endpoint, "sum by (job) (x)"))
			if len(resp.Data.Result) == 0 {
				t.Fatal("empty result")
			}
			if resp.Data.Stats != nil {
				t.Fatalf("stats present without the stats param: %v", resp.Data.Stats)
			}
		})
	}
}

// AC-8: filling the trace changes nothing in what Prometheus renders; the
// backends block is appended after the builtin bytes.
func TestQueryTraceE2E_PopulatedTraceKeepsBuiltinBytes(t *testing.T) {
	h := newTraceHarness(t, false)
	rec := querystats.NewRecorder(queryStatsGroups(h.ps)())
	ctx := querystats.NewContext(context.Background(), rec)

	q, err := h.engine.NewInstantQuery(ctx, h.ps, promql.NewPrometheusQueryOpts(true, 0), "sum by (job) (x)", traceNow)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if res := q.Exec(ctx); res.Err != nil {
		t.Fatal(res.Err)
	}
	if st := rec.Stats(); len(st.Plan) == 0 || len(st.Requests) == 0 {
		t.Fatalf("trace not populated: %+v", st)
	}

	for _, param := range []string{"true", "all"} {
		want, err := json.Marshal(api_v1.DefaultStatsRenderer(ctx, q.Stats(), param))
		if err != nil {
			t.Fatal(err)
		}
		got, err := json.Marshal(renderQueryStats(ctx, q.Stats(), param))
		if err != nil {
			t.Fatal(err)
		}
		prefix := string(want[:len(want)-1]) + `,"backends":`
		if !strings.HasPrefix(string(got), prefix) {
			t.Fatalf("stats=%s:\n got %s\nwant %s + backends", param, got, want)
		}
		if !strings.Contains(string(got), `"plan":[{"kind":"aggregate"`) {
			t.Fatalf("stats=%s: backends has no populated plan: %s", param, got)
		}
	}
}
