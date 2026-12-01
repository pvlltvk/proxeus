package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	proxyconfig "github.com/pvlltvk/proxeus/pkg/config"
)

// partialConfig is two groups with partial response on: a healthy first group
// and a second one whose backend is the test's to break.
const partialConfig = `
proxeus:
  cross_group_dedup: true
  cross_group_partial_response: true
  server_groups:
    - name: first
      static_configs:
        - targets: [%s]
      labels:
        backend: first
    - name: second
      timeout: %s
      static_configs:
        - targets: [%s]
      labels:
        backend: second
`

type partialResponse struct {
	Status   string          `json:"status"`
	RawData  json.RawMessage `json:"data"`
	Error    string          `json:"error"`
	Warnings []string        `json:"warnings"`
	// Data is RawData decoded for query and query_range.
	Data struct {
		Result []struct {
			Metric map[string]string `json:"metric"`
			Value  []any             `json:"value"`
		} `json:"result"`
	} `json:"-"`
}

// serveAPI sends form to the handler and decodes the reply, whatever its status.
func serveAPI(t *testing.T, h http.Handler, method, target string, form url.Values) (int, partialResponse) {
	t.Helper()
	var req *http.Request
	if method == http.MethodPost {
		req = httptest.NewRequest(method, target, strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	} else {
		req = httptest.NewRequest(method, target+"?"+form.Encode(), nil)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var resp partialResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode %d %s: %v", rec.Code, rec.Body.String(), err)
	}
	if strings.HasPrefix(target, "/api/v1/query") && len(resp.RawData) > 0 {
		if err := json.Unmarshal(resp.RawData, &resp.Data); err != nil {
			t.Fatalf("decode data %s: %v", resp.RawData, err)
		}
	}
	return rec.Code, resp
}

// newBrokenBackend serves handler and releases it before the server closes.
func newBrokenBackend(t *testing.T, handler func(w http.ResponseWriter, r *http.Request, release <-chan struct{})) string {
	t.Helper()
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		handler(w, r, release)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })
	return strings.TrimPrefix(srv.URL, "http://")
}

func waitForRelease(r *http.Request, release <-chan struct{}) {
	select {
	case <-r.Context().Done():
	case <-release:
	}
}

func TestPartialTimeout_BrokenGroupBecomesWarning(t *testing.T) {
	backends := map[string]func(http.ResponseWriter, *http.Request, <-chan struct{}){
		"no_answer": func(_ http.ResponseWriter, r *http.Request, release <-chan struct{}) {
			waitForRelease(r, release)
		},
		"stalled_body": func(w http.ResponseWriter, r *http.Request, release <-chan struct{}) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"success","data":`))
			w.(http.Flusher).Flush()
			waitForRelease(r, release)
		},
	}
	for name, backend := range backends {
		t.Run(name, func(t *testing.T) {
			first := newTraceBackend(t,
				traceSample{job: "a", instance: "1"},
				traceSample{job: "b", instance: "2"},
			)
			second := newBrokenBackend(t, backend)
			h := newProxyHarness(t, fmt.Sprintf(partialConfig, first, "300ms", second))

			began := time.Now()
			code, resp := serveAPI(t, h.handler, http.MethodGet, "/api/v1/query", traceForm("/api/v1/query", "sum(x)"))
			took := time.Since(began)

			if code != http.StatusOK {
				t.Fatalf("status %d (%s), want 200 with a warning", code, resp.Error)
			}
			if took > 1500*time.Millisecond {
				t.Fatalf("query took %s, want about the 300ms group timeout", took)
			}
			if len(resp.Data.Result) != 1 || resp.Data.Result[0].Value[1] != "2" {
				t.Fatalf("result %+v, want sum(x)=2 from the first group", resp.Data.Result)
			}
			if len(resp.Warnings) != 1 || !strings.Contains(resp.Warnings[0], "group timeout 300ms exceeded") {
				t.Fatalf("warnings %q, want one naming the group timeout", resp.Warnings)
			}
		})
	}
}

func TestLongGroupTimeouts(t *testing.T) {
	cfg, err := proxyconfig.ConfigFromBytes([]byte(`
proxeus:
  cross_group_dedup: true
  cross_group_partial_response: true
  server_groups:
    - name: defaulted
      labels: {backend: a}
    - name: equal
      timeout: 2m
      labels: {backend: b}
    - name: longer
      timeout: 5m
      labels: {backend: c}
    - name: unbounded
      timeout: 0s
      labels: {backend: d}
`))
	if err != nil {
		t.Fatal(err)
	}
	got := longGroupTimeouts(cfg, 2*time.Minute)
	if strings.Join(got, ",") != "equal,longer" {
		t.Fatalf("got %q, want the groups whose timeout is at least --query.timeout: equal, longer", got)
	}
}

func unavailable(w http.ResponseWriter, _ *http.Request, _ <-chan struct{}) {
	w.WriteHeader(http.StatusServiceUnavailable)
}

func TestPartialResponse_NoContributingGroupAnswered(t *testing.T) {
	first := newTraceBackend(t, traceSample{job: "a", instance: "1"}, traceSample{job: "b", instance: "2"})
	second := newBrokenBackend(t, unavailable)
	h := newProxyHarness(t, fmt.Sprintf(partialConfig, first, "5s", second))

	for _, endpoint := range []string{"/api/v1/query", "/api/v1/query_range"} {
		t.Run(endpoint, func(t *testing.T) {
			code, resp := serveAPI(t, h.handler, http.MethodGet, endpoint, traceForm(endpoint, `x{backend="second"}`))
			if code == http.StatusOK || resp.Status != "error" {
				t.Fatalf("status %d %q with %d results, want an error: only the failed group could hold the data", code, resp.Status, len(resp.Data.Result))
			}

			code, resp = serveAPI(t, h.handler, http.MethodGet, endpoint, traceForm(endpoint, "sum(x)"))
			if code != http.StatusOK || len(resp.Data.Result) != 1 || len(resp.Warnings) != 1 {
				t.Fatalf("sum(x): status %d, %d results, warnings %q; want 200, one result, one warning", code, len(resp.Data.Result), resp.Warnings)
			}

			code, resp = serveAPI(t, h.handler, http.MethodGet, endpoint, traceForm(endpoint, `x{backend="neither"}`))
			if code != http.StatusOK || len(resp.Data.Result) != 0 {
				t.Fatalf("x{backend=\"neither\"}: status %d with %d results, want an empty success", code, len(resp.Data.Result))
			}
		})
	}
}

// newDegradedHarness is partialConfig with the second group answering 503 and
// partial response set to partial.
func newDegradedHarness(t *testing.T, partial bool) *traceHarness {
	t.Helper()
	first := newTraceBackend(t, traceSample{job: "a", instance: "1"}, traceSample{job: "b", instance: "2"})
	second := newBrokenBackend(t, unavailable)
	cfg := fmt.Sprintf(partialConfig, first, "5s", second)
	cfg = strings.Replace(cfg, "cross_group_partial_response: true", fmt.Sprintf("cross_group_partial_response: %t", partial), 1)
	return newProxyHarness(t, cfg)
}

// strictEndpoints are the endpoints the partial_response parameter applies
// to, each with a request the healthy first group can answer. Metadata is
// covered by TestPartialResponsePath and the promclient tests: the test
// backends serve no metadata.
var strictEndpoints = map[string]url.Values{
	"/api/v1/query":            traceForm("/api/v1/query", "sum(x)"),
	"/api/v1/query_range":      traceForm("/api/v1/query_range", "sum(x)"),
	"/api/v1/series":           {"match[]": {"x"}},
	"/api/v1/labels":           {"match[]": {"x"}},
	"/api/v1/label/job/values": {"match[]": {"x"}},
}

func TestPartialResponse_ParamForcesStrict(t *testing.T) {
	h := newDegradedHarness(t, true)
	for endpoint, form := range strictEndpoints {
		for _, method := range []string{http.MethodGet, http.MethodPost} {
			if method == http.MethodPost && strings.HasPrefix(endpoint, "/api/v1/label/") {
				continue // label values are GET only
			}
			t.Run(method+endpoint, func(t *testing.T) {
				code, resp := serveAPI(t, h.handler, method, endpoint, form)
				if code != http.StatusOK || len(resp.Warnings) == 0 {
					t.Fatalf("without the parameter: status %d (%s), warnings %q; want a partial 200", code, resp.Error, resp.Warnings)
				}
				for _, v := range []string{"false", "0"} {
					strict := url.Values{"partial_response": {v}}
					for k, vs := range form {
						strict[k] = vs
					}
					code, resp = serveAPI(t, h.handler, method, endpoint, strict)
					if code == http.StatusOK || resp.Status != "error" {
						t.Fatalf("partial_response=%s: status %d %q, want an error", v, code, resp.Status)
					}
				}
			})
		}
	}
}

func TestPartialResponse_ParamCannotEnable(t *testing.T) {
	h := newDegradedHarness(t, false)
	form := traceForm("/api/v1/query", "sum(x)", "partial_response", "true")
	code, resp := serveAPI(t, h.handler, http.MethodGet, "/api/v1/query", form)
	if code == http.StatusOK || resp.Status != "error" {
		t.Fatalf("partial_response=true with the config off: status %d %q, want an error", code, resp.Status)
	}
}

func TestPartialResponse_CounterOncePerRequestPerGroup(t *testing.T) {
	h := newDegradedHarness(t, true)
	counter := partialResponses.WithLabelValues("second")
	healthy := partialResponses.WithLabelValues("first")

	before, beforeHealthy := testutil.ToFloat64(counter), testutil.ToFloat64(healthy)
	// Two aggregations: the failed group is asked twice within one request.
	code, resp := serveAPI(t, h.handler, http.MethodGet, "/api/v1/query", traceForm("/api/v1/query", "sum(x) + count(x)"))
	if code != http.StatusOK {
		t.Fatalf("status %d (%s), want a partial 200", code, resp.Error)
	}
	if got := testutil.ToFloat64(counter) - before; got != 1 {
		t.Fatalf("counter for the failed group rose by %v, want 1", got)
	}
	if got := testutil.ToFloat64(healthy) - beforeHealthy; got != 0 {
		t.Fatalf("counter for the healthy group rose by %v, want 0", got)
	}

	before = testutil.ToFloat64(counter)
	code, _ = serveAPI(t, h.handler, http.MethodGet, "/api/v1/query", traceForm("/api/v1/query", "sum(x)", "partial_response", "false"))
	if code == http.StatusOK {
		t.Fatal("strict request succeeded")
	}
	if got := testutil.ToFloat64(counter) - before; got != 0 {
		t.Fatalf("a strict request that failed moved the counter by %v, want 0", got)
	}

	// sum(x) drops the failed group, then a selector only that group can
	// match fails the whole query: no partial answer was given.
	before = testutil.ToFloat64(counter)
	code, _ = serveAPI(t, h.handler, http.MethodGet, "/api/v1/query", traceForm("/api/v1/query", `sum(x) + count(x{backend="second"})`))
	if code == http.StatusOK {
		t.Fatal("query needing only the failed group succeeded")
	}
	if got := testutil.ToFloat64(counter) - before; got != 0 {
		t.Fatalf("a failed query moved the counter by %v, want 0", got)
	}

	before = testutil.ToFloat64(counter)
	if code, _ = serveAPI(t, h.handler, http.MethodGet, "/api/v1/series", url.Values{"match[]": {"x"}}); code != http.StatusOK {
		t.Fatalf("series: status %d", code)
	}
	if got := testutil.ToFloat64(counter) - before; got != 1 {
		t.Fatalf("series: counter rose by %v, want 1", got)
	}
}

func TestPartialResponsePaths(t *testing.T) {
	applies := partialResponsePaths("/prefix")
	for p, want := range map[string]bool{
		"/prefix/api/v1/query":            true,
		"/prefix/api/v1/query_range":      true,
		"/prefix/api/v1/series":           true,
		"/prefix/api/v1/labels":           true,
		"/prefix/api/v1/label/job/values": true,
		"/prefix/api/v1/metadata":         true,
		"/prefix/api/v1/query_exemplars":  false,
		"/prefix/api/v1/label/job":        false,
		"/prefix/api/v1/status/config":    false,
		"/api/v1/query":                   false,
	} {
		if got := applies(p); got != want {
			t.Errorf("%s: got %t, want %t", p, got, want)
		}
	}
}
