package test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/promql/promqltest"

	"github.com/pvlltvk/proxeus/pkg/federate"
	"github.com/pvlltvk/proxeus/pkg/proxystorage"
)

// Overlapping match[] selectors only come out deduplicated if every Select
// result is sorted: storage.NewMergeSeriesSet requires sorted input. Each
// backend holds one series, so the proxy receives them in group order (c, b, a)
// while {job="node"} matches only c and a.
func newSortedSelectProxy(t *testing.T) *proxystorage.ProxyStorage {
	t.Helper()

	data := []string{
		"load 1m\n  node_c{job=\"node\"} 1 1\n",
		"load 1m\n  node_b{job=\"other\"} 1 1\n",
		"load 1m\n  node_a{job=\"node\"} 1 1\n",
	}
	cfg := "proxeus:\n  cross_group_dedup: true\n  server_groups:\n"
	for i, d := range data {
		store := promqltest.LoadedStorage(t, d)
		t.Cleanup(func() { store.Close() })
		srv, addr, stop := startAPIForTest(store)
		t.Cleanup(func() {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = srv.Shutdown(ctx)
			<-stop
		})
		cfg += "    - static_configs:\n        - targets:\n          - " + addr + "\n      labels:\n        grp: g" + string(rune('0'+i)) + "\n"
	}
	return getProxyStorage(cfg)
}

var overlappingMatchers = []string{`{job="node"}`, `{__name__=~"node_.*"}`}

func TestFederateOverlappingMatchers_HTTP(t *testing.T) {
	ps := newSortedSelectProxy(t)

	// The data is at t=0; a lookback of ~56y reaches it from time.Now().
	lookback := time.Since(time.Unix(0, 0)) + time.Hour
	h := federate.New(ps, lookback, http.NotFoundHandler())

	q := url.Values{"match[]": overlappingMatchers}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/federate?"+q.Encode(), nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body)
	}

	body := rec.Body.String()
	for _, name := range []string{"node_a", "node_b", "node_c"} {
		if n := strings.Count(body, name+"{"); n != 1 {
			t.Errorf("%s appears %d times, want 1; body:\n%s", name, n, body)
		}
	}
}

func TestSeriesOverlappingMatchers_HTTP(t *testing.T) {
	ps := newSortedSelectProxy(t)
	srv, addr, stop := startAPIForTest(ps)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		<-stop
	}()

	q := url.Values{"match[]": overlappingMatchers, "start": {"0"}, "end": {"300"}}
	var env struct {
		Data []map[string]string `json:"data"`
	}
	getJSON(t, "http://"+addr+"/api/v1/series?"+q.Encode(), &env)

	if len(env.Data) != 3 {
		t.Fatalf("got %d series, want 3 (each once): %+v", len(env.Data), env.Data)
	}
	seen := map[string]int{}
	for _, row := range env.Data {
		seen[row["__name__"]]++
	}
	for _, name := range []string{"node_a", "node_b", "node_c"} {
		if seen[name] != 1 {
			t.Errorf("%s appears %d times, want 1", name, seen[name])
		}
	}
}
