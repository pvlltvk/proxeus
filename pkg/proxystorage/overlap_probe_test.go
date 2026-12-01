package proxystorage

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/storage"
	yaml "gopkg.in/yaml.v2"

	proxyconfig "github.com/pvlltvk/proxeus/pkg/config"
	"github.com/pvlltvk/proxeus/pkg/promclient"
)

// probeStub answers the probe query with one series per target, or fails.
type probeStub struct {
	promclient.API
	targets [][2]string // job, instance
	err     atomic.Pointer[error]
	queries atomic.Int32
	last    atomic.Pointer[string]
}

func (s *probeStub) fail(err error) { s.err.Store(&err) }

func (s *probeStub) Query(_ context.Context, query string, _ time.Time) storage.SeriesSet {
	s.queries.Add(1)
	s.last.Store(&query)
	if err := s.err.Load(); err != nil {
		return storage.ErrSeriesSet(*err)
	}
	var v model.Vector
	for _, t := range s.targets {
		// The group's own label rides along, as AddLabelClient adds it.
		v = append(v, &model.Sample{Metric: model.Metric{"job": model.LabelValue(t[0]), "instance": model.LabelValue(t[1]), "backend": "x"}, Value: 1})
	}
	return promclient.ModelValueToSeriesSet(v, nil, nil)
}

func newTestProbe(t *testing.T, stubs ...*probeStub) *overlapProbe {
	t.Helper()
	groups := make([]overlapGroup, len(stubs))
	for i, s := range stubs {
		groups[i] = overlapGroup{name: string(rune('a' + i)), api: s}
	}
	p := newOverlapProbe(groups, proxyconfig.DefaultOverlapProbeConfig)
	claimOverlapGauges(p)
	t.Cleanup(func() { claimOverlapGauges(nil) })
	return p
}

func overlapValue(a, b string) float64 {
	return testutil.ToFloat64(crossGroupOverlapTargets.WithLabelValues(a, b))
}

func TestOverlapProbe_CountsSharedTargetsPerPair(t *testing.T) {
	a := &probeStub{targets: [][2]string{{"node", "1"}, {"node", "2"}, {"app", "1"}}}
	b := &probeStub{targets: [][2]string{{"node", "1"}, {"node", "2"}, {"app", "2"}}}
	c := &probeStub{targets: [][2]string{{"node", "1"}, {"db", "9"}}}
	p := newTestProbe(t, a, b, c)

	p.tick(context.Background())

	if got := overlapValue("a", "b"); got != 2 {
		t.Errorf("a/b = %v, want 2", got)
	}
	if got := overlapValue("a", "c"); got != 1 {
		t.Errorf("a/c = %v, want 1", got)
	}
	if got := overlapValue("b", "c"); got != 1 {
		t.Errorf("b/c = %v, want 1", got)
	}
	if got := *a.last.Load(); got != "count by (job, instance) (up)" {
		t.Errorf("probe query %q", got)
	}
}

func TestOverlapProbe_DisjointPairIsExportedAsZero(t *testing.T) {
	p := newTestProbe(t,
		&probeStub{targets: [][2]string{{"node", "1"}}},
		&probeStub{targets: [][2]string{{"node", "2"}}},
	)
	p.tick(context.Background())
	if n := testutil.CollectAndCount(crossGroupOverlapTargets); n != 1 {
		t.Fatalf("%d gauge series, want 1 (the a/b pair)", n)
	}
	if got := overlapValue("a", "b"); got != 0 {
		t.Fatalf("a/b = %v, want 0", got)
	}
}

func TestOverlapProbe_FailedGroupKeepsLastValueAndCounts(t *testing.T) {
	a := &probeStub{targets: [][2]string{{"node", "1"}, {"node", "2"}}}
	b := &probeStub{targets: [][2]string{{"node", "1"}, {"node", "2"}}}
	p := newTestProbe(t, a, b)
	p.tick(context.Background())

	failures := testutil.ToFloat64(crossGroupOverlapProbeFailures.WithLabelValues("b"))
	b.fail(errors.New("down"))
	a.targets = nil // a's own answer changes; b's last answer must still count
	p.tick(context.Background())

	if got := testutil.ToFloat64(crossGroupOverlapProbeFailures.WithLabelValues("b")) - failures; got != 1 {
		t.Errorf("failures for b rose by %v, want 1", got)
	}
	if got := overlapValue("a", "b"); got != 0 {
		t.Errorf("a/b = %v, want 0: a now holds nothing, b keeps its last set", got)
	}
}

func TestOverlapProbe_GroupWithoutAnswerYetIsNotExported(t *testing.T) {
	b := &probeStub{}
	b.fail(errors.New("down"))
	p := newTestProbe(t, &probeStub{targets: [][2]string{{"node", "1"}}}, b)
	p.tick(context.Background())
	if n := testutil.CollectAndCount(crossGroupOverlapTargets); n != 0 {
		t.Fatalf("%d gauge series, want none until b has answered once", n)
	}
}

func TestOverlapProbe_SupersededProbeDoesNotWrite(t *testing.T) {
	shared := [][2]string{{"node", "1"}}
	old := newTestProbe(t, &probeStub{targets: shared}, &probeStub{targets: shared})
	newTestProbe(t, &probeStub{}, &probeStub{}) // a reload claims the gauges
	old.tick(context.Background())
	if n := testutil.CollectAndCount(crossGroupOverlapTargets); n != 0 {
		t.Fatalf("%d gauge series written by a probe from an old config, want 0", n)
	}
}

func TestOverlapProbe_StartsOnlyWhereItMeansSomething(t *testing.T) {
	const tmpl = `
proxeus:
  cross_group_dedup: %t
  cross_group_overlap_probe: {interval: %s}
  server_groups:
`
	group := func(name string) string {
		return "    - name: " + name + "\n      static_configs: [{targets: ['127.0.0.1:1']}]\n      labels: {backend: " + name + "}\n"
	}
	for _, tc := range []struct {
		name     string
		dedup    bool
		interval string
		groups   []string
		want     bool
	}{
		{"dedup, two groups", true, "5m", []string{"a", "b"}, true},
		{"dedup off", false, "5m", []string{"a", "b"}, false},
		{"single group", true, "5m", []string{"a"}, false},
		{"interval 0", true, "0s", []string{"a", "b"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := sprintfConfig(tmpl, tc.dedup, tc.interval)
			for _, g := range tc.groups {
				doc += group(g)
			}
			cfg := &proxyconfig.Config{ProxeusConfig: proxyconfig.DefaultProxeusConfig}
			if err := yaml.UnmarshalStrict([]byte(doc), cfg); err != nil {
				t.Fatal(err)
			}
			ps, err := NewProxyStorage(func(int64) int64 { return 0 })
			if err != nil {
				t.Fatal(err)
			}
			if err := ps.ApplyConfig(cfg); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(ps.GetState().Cancel)
			if got := ps.GetState().overlapProbe != nil; got != tc.want {
				t.Fatalf("probe running = %t, want %t", got, tc.want)
			}
		})
	}
}

func sprintfConfig(tmpl string, dedup bool, interval string) string {
	return fmt.Sprintf(tmpl, dedup, interval)
}
