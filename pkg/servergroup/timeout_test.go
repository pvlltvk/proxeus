package servergroup

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/discovery/targetgroup"
	"github.com/prometheus/prometheus/model/labels"

	"github.com/pvlltvk/proxeus/pkg/promclient"
)

const groupTimeout = 300 * time.Millisecond

// newTimeoutGroup serves backend behind a server group with the given timeout.
// Handlers that block are released before the server closes.
func newTimeoutGroup(t *testing.T, timeout time.Duration, backend backendFunc) *ServerGroup {
	t.Helper()
	sg, err := newTimeoutGroupOf(t, &Config{Timeout: timeout}, backend)
	if err != nil {
		t.Fatalf("loadTargetGroupMap: %v", err)
	}
	return sg
}

type backendFunc func(w http.ResponseWriter, r *http.Request, release <-chan struct{})

// newTimeoutGroupOf serves each backend as one target of a single static
// target group, so the targets share their labels and are HA replicas.
func newTimeoutGroupOf(t *testing.T, cfg *Config, backends ...backendFunc) (*ServerGroup, error) {
	t.Helper()
	release := make(chan struct{})
	var targets []model.LabelSet
	for _, backend := range backends {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			backend(w, r, release)
		}))
		t.Cleanup(server.Close)
		targets = append(targets, model.LabelSet{model.AddressLabel: model.LabelValue(strings.TrimPrefix(server.URL, "http://"))})
	}
	t.Cleanup(func() { close(release) })

	sg, err := NewServerGroup()
	if err != nil {
		t.Fatalf("failed to create servergroup: %v", err)
	}
	t.Cleanup(sg.Cancel)
	cfg.Scheme = "http"
	cfg.HTTPConfig.DialTimeout = 200 * time.Millisecond
	if err := sg.ApplyConfig(cfg); err != nil {
		t.Fatalf("failed to apply config: %v", err)
	}
	return sg, sg.loadTargetGroupMap(map[string][]*targetgroup.Group{"x": {{Targets: targets}}})
}

func hang(_ http.ResponseWriter, r *http.Request, release <-chan struct{}) {
	select {
	case <-r.Context().Done():
	case <-release:
	}
}

// stallBody sends the headers and the start of a JSON body, then stops.
func stallBody(w http.ResponseWriter, r *http.Request, release <-chan struct{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"success","data":`))
	w.(http.Flusher).Flush()
	hang(w, r, release)
}

// groupCalls runs every API method of sg and returns its error.
func groupCalls() map[string]func(context.Context, *ServerGroup) error {
	start, end := time.Unix(0, 0), time.Unix(60, 0)
	return map[string]func(context.Context, *ServerGroup) error{
		"Query": func(ctx context.Context, sg *ServerGroup) error {
			return drain(sg.Query(ctx, "up", end))
		},
		"QueryRange": func(ctx context.Context, sg *ServerGroup) error {
			return drain(sg.QueryRange(ctx, "up", v1.Range{Start: start, End: end, Step: 15 * time.Second}))
		},
		"GetValue": func(ctx context.Context, sg *ServerGroup) error {
			return drain(sg.GetValue(ctx, start, end, []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "up")}))
		},
		"Series": func(ctx context.Context, sg *ServerGroup) error {
			_, _, err := sg.Series(ctx, []string{"up"}, start, end)
			return err
		},
		"LabelNames": func(ctx context.Context, sg *ServerGroup) error {
			_, _, err := sg.LabelNames(ctx, nil, start, end)
			return err
		},
		"LabelValues": func(ctx context.Context, sg *ServerGroup) error {
			_, _, err := sg.LabelValues(ctx, "job", nil, start, end)
			return err
		},
		"Metadata": func(ctx context.Context, sg *ServerGroup) error {
			_, err := sg.Metadata(ctx, "", "")
			return err
		},
		"QueryExemplars": func(ctx context.Context, sg *ServerGroup) error {
			_, err := sg.QueryExemplars(ctx, "up", start, end)
			return err
		},
	}
}

func drain(ss interface {
	Next() bool
	Err() error
}) error {
	for ss.Next() {
	}
	return ss.Err()
}

func TestGroupTimeoutCutsOffBackend(t *testing.T) {
	backends := map[string]backendFunc{
		"no_answer":    hang,
		"stalled_body": stallBody,
	}
	for bname, backend := range backends {
		for cname, call := range groupCalls() {
			t.Run(bname+"/"+cname, func(t *testing.T) {
				t.Parallel()
				sg := newTimeoutGroup(t, groupTimeout, backend)
				// The caller's deadline is far away: only the group timeout can end the call in time.
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()

				began := time.Now()
				err := call(ctx, sg)
				took := time.Since(began)

				if err == nil {
					t.Fatal("expected an error from a backend that does not finish")
				}
				if took > groupTimeout+500*time.Millisecond {
					t.Fatalf("call took %s, want about the group timeout %s", took, groupTimeout)
				}
				if !strings.Contains(err.Error(), "group timeout") {
					t.Fatalf("error %q does not name the group timeout", err)
				}
			})
		}
	}
}

func TestGroupTimeoutZeroLeavesOnlyCallerDeadline(t *testing.T) {
	slow := func(w http.ResponseWriter, r *http.Request, _ <-chan struct{}) {
		time.Sleep(2 * groupTimeout)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
	}
	sg := newTimeoutGroup(t, 0, slow)
	if err := drain(sg.Query(context.Background(), "up", time.Unix(60, 0))); err != nil {
		t.Fatalf("timeout 0 must not limit the call: %v", err)
	}
}

func TestGroupTimeoutKeepsCallerError(t *testing.T) {
	sg := newTimeoutGroup(t, 10*time.Second, hang)
	ctx, cancel := context.WithTimeout(context.Background(), groupTimeout)
	defer cancel()
	err := drain(sg.Query(ctx, "up", time.Unix(60, 0)))
	if err == nil {
		t.Fatal("expected the caller's deadline to end the call")
	}
	if strings.Contains(err.Error(), "group timeout") {
		t.Fatalf("caller deadline reported as group timeout: %q", err)
	}
}

func TestGroupTimeoutFastBackendSucceeds(t *testing.T) {
	fast := func(w http.ResponseWriter, r *http.Request, _ <-chan struct{}) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up"},"value":[60,"1"]}]}}`))
	}
	sg := newTimeoutGroup(t, groupTimeout, fast)
	ss := sg.Query(context.Background(), "up", time.Unix(60, 0))
	// Read the set after the call returned and past the timeout: the deadline
	// must not have torn down a result the caller has not consumed yet.
	time.Sleep(2 * groupTimeout)
	n := 0
	for ss.Next() {
		n++
	}
	if err := ss.Err(); err != nil || n != 1 {
		t.Fatalf("got %d series, err %v; want 1, nil", n, err)
	}
}

func answerUp(w http.ResponseWriter, r *http.Request, _ <-chan struct{}) {
	w.Header().Set("Content-Type", "application/json")
	if strings.HasSuffix(r.URL.Path, "/values") {
		_, _ = w.Write([]byte(`{"status":"success","data":["node"]}`))
		return
	}
	_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up"},"value":[60,"1"]}]}}`))
}

func TestGroupTimeoutDropsOnlyTheHungReplica(t *testing.T) {
	sg, err := newTimeoutGroupOf(t, &Config{Timeout: groupTimeout}, answerUp, hang)
	if err != nil {
		t.Fatalf("loadTargetGroupMap: %v", err)
	}
	if !sg.SingleBucket() {
		t.Fatal("test needs both targets in one HA bucket")
	}
	for _, method := range []string{"Query", "LabelValues"} {
		t.Run(method, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			began := time.Now()
			err := groupCalls()[method](ctx, sg)
			if took := time.Since(began); took > groupTimeout+500*time.Millisecond {
				t.Fatalf("call took %s, want about the group timeout %s", took, groupTimeout)
			}
			if err != nil {
				t.Fatalf("the healthy replica answered, yet the group failed: %v", err)
			}
		})
	}
}

func TestGroupTimeoutBoundsLabelFilterSync(t *testing.T) {
	done := make(chan error, 1)
	go func() {
		_, err := newTimeoutGroupOf(t, &Config{
			Timeout:           groupTimeout,
			LabelFilterConfig: &promclient.LabelFilterConfig{DynamicLabels: []string{"job"}},
		}, hang)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "group timeout") {
			t.Fatalf("got %v, want the label_filter sync to fail on the group timeout", err)
		}
	case <-time.After(groupTimeout + 2*time.Second):
		t.Fatal("label_filter sync against a hung backend did not end at the group timeout")
	}
}
