package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/notifications"
	"github.com/prometheus/prometheus/util/teststorage"
	"github.com/prometheus/prometheus/web"

	"github.com/pvlltvk/proxeus/pkg/promapi"
	"github.com/pvlltvk/proxeus/pkg/querybudget"
)

func TestBackendSampleLimit(t *testing.T) {
	tests := []struct {
		name                         string
		backendSamples, querySamples int
		want                         int
	}{
		{"default follows max-samples", 0, 50000000, 50000000},
		{"explicit value", 1000, 50000000, 1000},
		{"negative disables", -1, 50000000, 0},
		{"default with max-samples off", 0, 0, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := backendSampleLimit(tc.backendSamples, tc.querySamples); got != tc.want {
				t.Errorf("backendSampleLimit(%d, %d) = %d, want %d", tc.backendSamples, tc.querySamples, got, tc.want)
			}
		})
	}
}

// decodingStorage stands in for the server groups: every Select decodes a
// JSON matrix of samplesPerSelect samples under the context's budget, the way
// the query path of a real group does.
type decodingStorage struct {
	storage.Storage
	samplesPerSelect int
}

func (s decodingStorage) Querier(mint, maxt int64) (storage.Querier, error) {
	q, err := s.Storage.Querier(mint, maxt)
	if err != nil {
		return nil, err
	}
	return decodingQuerier{Querier: q, samples: s.samplesPerSelect}, nil
}

type decodingQuerier struct {
	storage.Querier
	samples int
}

func (q decodingQuerier) Select(ctx context.Context, _ bool, _ *storage.SelectHints, _ ...*labels.Matcher) storage.SeriesSet {
	var sb strings.Builder
	sb.WriteString(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"up"},"values":[`)
	now := time.Now().Unix()
	for i := 0; i < q.samples; i++ {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, `[%d,"1"]`, now-int64(q.samples-i))
	}
	sb.WriteString("]}]}}")
	return promapi.DecodeSeriesSet([]byte(sb.String()), querybudget.FromContext(ctx))
}

func newQueryBudgetHandler(t *testing.T, limit, samplesPerSelect int) http.Handler {
	t.Helper()
	reg := prometheus.NewRegistry()
	notifs := notifications.NewNotifications(1, reg)
	h := web.New(nil, &web.Options{
		Registerer: reg,
		Gatherer:   reg,
		Context:    context.Background(),
		Storage:    decodingStorage{Storage: teststorage.New(t), samplesPerSelect: samplesPerSelect},
		QueryEngine: promql.NewEngine(promql.EngineOpts{
			MaxSamples: 1e6,
			Timeout:    time.Minute,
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
	return withQueryBudget(h.HTTPHandler(), limit)
}

func queryUp(h http.Handler, expr string) *httptest.ResponseRecorder {
	form := url.Values{"query": {expr}}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/query", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestQueryBudgetAPIResponse(t *testing.T) {
	// Two selects of 10 samples per query, a budget of 15.
	h := newQueryBudgetHandler(t, 15, 10)

	t.Run("one select fits", func(t *testing.T) {
		rec := queryUp(h, "up")
		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body %s", rec.Code, rec.Body)
		}
	})

	t.Run("a second select of the same query breaks the budget", func(t *testing.T) {
		rec := queryUp(h, "up + up")
		if rec.Code != http.StatusUnprocessableEntity {
			t.Fatalf("status = %d, want 422, body %s", rec.Code, rec.Body)
		}
		for _, want := range []string{"too many samples", "--query.max-backend-samples", "15"} {
			if !strings.Contains(rec.Body.String(), want) {
				t.Errorf("body %s does not mention %q", rec.Body, want)
			}
		}
	})

	t.Run("the next query starts with a fresh budget", func(t *testing.T) {
		if rec := queryUp(h, "up"); rec.Code != http.StatusOK {
			t.Fatalf("status = %d, body %s", rec.Code, rec.Body)
		}
	})
}

func TestQueryBudgetDisabled(t *testing.T) {
	h := newQueryBudgetHandler(t, 0, 10)
	if rec := queryUp(h, "up + up"); rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body)
	}
}
