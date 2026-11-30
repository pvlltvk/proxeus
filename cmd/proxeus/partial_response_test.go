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
	Status string `json:"status"`
	Data   struct {
		Result []struct {
			Metric map[string]string `json:"metric"`
			Value  []any             `json:"value"`
		} `json:"result"`
	} `json:"data"`
	Error    string   `json:"error"`
	Warnings []string `json:"warnings"`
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
