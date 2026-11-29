package promclient

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/api"
	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"

	"github.com/pvlltvk/proxeus/pkg/promapi"
	"github.com/pvlltvk/proxeus/pkg/querybudget"
)

func TestDecodeExportSeriesSetBudget(t *testing.T) {
	// One line of 1000 values: the abort has to happen inside the line.
	body := buildExportBody(1, 1000)
	b := querybudget.New(10)

	ss := decodeExportSeriesSet(bytes.NewReader(body), b)

	if !querybudget.Exceeded(ss.Err()) {
		t.Fatalf("err = %v, want a budget error", ss.Err())
	}
	if got := b.Samples(); got != 11 {
		t.Errorf("decoded %d values before stopping, want 11", got)
	}
}

func TestMaterializeSeriesSetBudget(t *testing.T) {
	samples := make([]chunks.Sample, 1000)
	for i := range samples {
		samples[i] = promapi.FloatSample(int64(i), 1)
	}
	canceled := false
	src := newFlakySeriesSet(&flakySeries{lbls: labels.FromStrings("__name__", "m"), samples: samples, canceled: &canceled})
	b := querybudget.New(10)

	ss := materializeSeriesSet(src, b)

	if !querybudget.Exceeded(ss.Err()) {
		t.Fatalf("err = %v, want a budget error", ss.Err())
	}
	if got := b.Samples(); got != 11 {
		t.Errorf("copied %d samples before stopping, want 11", got)
	}
}

// budgetStub answers a query the way PromAPIV1 does: by decoding a JSON body
// of n samples under the budget of the call's context.
type budgetStub struct {
	API
	samples int
}

func (s *budgetStub) Query(ctx context.Context, _ string, _ time.Time) storage.SeriesSet {
	var sb strings.Builder
	sb.WriteString(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"m"},"values":[`)
	for i := 0; i < s.samples; i++ {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, `[%d,"1"]`, 1700000000+i)
	}
	sb.WriteString("]}]}}")
	return promapi.DecodeSeriesSet([]byte(sb.String()), querybudget.FromContext(ctx))
}

// Two groups of 10 samples fit a budget of 15 one at a time, not together.
func TestCrossGroupSharesQueryBudget(t *testing.T) {
	newAPI := func(t *testing.T, partial bool, apis ...API) API {
		t.Helper()
		backends := make([]CrossGroupBackend, len(apis))
		for i, api := range apis {
			name := string(rune('a' + i))
			backends[i] = CrossGroupBackend{API: api, Name: name, Labels: model.LabelSet{"backend": model.LabelValue(name)}}
		}
		m, err := NewCrossGroupMultiAPI(backends, CrossGroupOpts{PartialResponse: partial})
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	two := []API{&budgetStub{samples: 10}, &budgetStub{samples: 10}}

	tests := []struct {
		name    string
		apis    []API
		limit   int64
		partial bool
		wantErr bool
	}{
		{"one group fits", two[:1], 15, false, false},
		{"two groups exceed", two, 15, false, true},
		{"two groups exceed with partial response", two, 15, true, true},
		{"two groups fit a larger budget", two, 20, true, false},
		{"ignore_error keeps the breach", []API{&IgnoreErrorAPI{two[0]}, &IgnoreErrorAPI{two[1]}}, 15, false, true},
		{"downgrade_error keeps the breach", []API{&DowngradeErrorAPI{two[0]}, &DowngradeErrorAPI{two[1]}}, 15, false, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := querybudget.NewContext(context.Background(), querybudget.New(tc.limit))
			ss := newAPI(t, tc.partial, tc.apis...).Query(ctx, "m", time.Unix(1700000100, 0))
			for ss.Next() {
			}
			if got := querybudget.Exceeded(ss.Err()); got != tc.wantErr {
				t.Fatalf("Err() = %v, want budget error: %v", ss.Err(), tc.wantErr)
			}
		})
	}
}

// The decoders only charge the budget they are handed; these check that the
// API clients pick it up from the request context.
func TestAPIClientsChargeContextBudget(t *testing.T) {
	var matrix strings.Builder
	matrix.WriteString(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"m"},"values":[`)
	for i := 0; i < 100; i++ {
		if i > 0 {
			matrix.WriteString(",")
		}
		fmt.Fprintf(&matrix, `[%d,"1"]`, 1700000000+i)
	}
	matrix.WriteString("]}]}}")
	export := buildExportBody(1, 100)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == epVMExport {
			_, _ = w.Write(export)
			return
		}
		_, _ = w.Write([]byte(matrix.String()))
	}))
	defer srv.Close()
	client, err := api.NewClient(api.Config{Address: srv.URL})
	if err != nil {
		t.Fatal(err)
	}
	v1API := &PromAPIV1{API: v1.NewAPI(client), Client: client}

	tests := []struct {
		name string
		call func(ctx context.Context) storage.SeriesSet
	}{
		{"query", func(ctx context.Context) storage.SeriesSet {
			return v1API.Query(ctx, "m", time.Unix(1700000100, 0))
		}},
		{"vm export", func(ctx context.Context) storage.SeriesSet {
			a := &PromAPIVMExport{API: v1API, Client: client}
			return a.GetValue(ctx, time.Unix(1700000000, 0), time.Unix(1700000100, 0), nil)
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := querybudget.NewContext(context.Background(), querybudget.New(10))
			if err := tc.call(ctx).Err(); !querybudget.Exceeded(err) {
				t.Fatalf("err = %v, want a budget error", err)
			}
			if err := tc.call(context.Background()).Err(); err != nil {
				t.Fatalf("without a budget: %v", err)
			}
		})
	}
}

type fakeReadClient struct {
	samples []chunks.Sample
	readCtx context.Context
}

func (f *fakeReadClient) Read(ctx context.Context, _ *prompb.Query, _ bool) (storage.SeriesSet, error) {
	f.readCtx = ctx
	canceled := false
	return newFlakySeriesSet(&flakySeries{lbls: labels.FromStrings("__name__", "m"), samples: f.samples, canceled: &canceled}), nil
}

func TestRemoteReadGetValueChargesContextBudget(t *testing.T) {
	samples := make([]chunks.Sample, 100)
	for i := range samples {
		samples[i] = promapi.FloatSample(int64(i), 1)
	}
	rc := &fakeReadClient{samples: samples}
	a := &PromAPIRemoteRead{ReadClient: rc}
	get := func(ctx context.Context) storage.SeriesSet {
		return a.GetValue(ctx, time.Unix(0, 0), time.Unix(100, 0), []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "m")})
	}

	ctx := querybudget.NewContext(context.Background(), querybudget.New(10))
	if err := get(ctx).Err(); !querybudget.Exceeded(err) {
		t.Fatalf("err = %v, want a budget error", err)
	}
	if rc.readCtx.Err() == nil {
		t.Error("the remote read context was not canceled after the breach")
	}
	if err := get(context.Background()).Err(); err != nil {
		t.Fatalf("without a budget: %v", err)
	}
}
