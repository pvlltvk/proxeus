package proxystorage

import (
	"context"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/sirupsen/logrus"

	proxyconfig "github.com/pvlltvk/proxeus/pkg/config"
)

// overlapExamples is how many shared targets a warning names per pair.
const overlapExamples = 10

type overlapGroup struct {
	name string
	// query must return the group's errors: a group that ignore_error or
	// downgrade_error turn into an empty answer would read as holding nothing.
	query func(ctx context.Context, query string, ts time.Time) storage.SeriesSet
}

// overlapProbe finds targets that more than one server_group still holds
// after the inject_matchers carve-outs. Raw selectors dedup them, but every
// pushed-down aggregation counts them once per group, and no query result
// shows it.
type overlapProbe struct {
	groups []overlapGroup
	cfg    proxyconfig.OverlapProbeConfig
	query  string

	// last is each group's target set from its last successful answer; nil
	// until the group has answered once.
	last []map[string]struct{}
}

func newOverlapProbe(groups []overlapGroup, cfg proxyconfig.OverlapProbeConfig) *overlapProbe {
	return &overlapProbe{
		groups: groups,
		cfg:    cfg,
		query:  cfg.Query(),
		last:   make([]map[string]struct{}, len(groups)),
	}
}

// run probes once at start and then every interval until ctx ends.
func (p *overlapProbe) run(ctx context.Context) {
	ticker := time.NewTicker(p.cfg.Interval)
	defer ticker.Stop()
	for {
		p.tick(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *overlapProbe) tick(ctx context.Context) {
	stopped := ctx
	if p.cfg.Interval > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, p.cfg.Interval)
		defer cancel()
	}

	sets := make([]map[string]struct{}, len(p.groups))
	errs := make([]error, len(p.groups))
	var wg sync.WaitGroup
	for i, g := range p.groups {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sets[i], errs[i] = p.targets(ctx, g.query)
		}()
	}
	wg.Wait()
	if stopped.Err() != nil {
		return // replaced by a reload or shutting down: the errors are ours
	}

	for i, err := range errs {
		if err != nil {
			crossGroupOverlapProbeFailures.WithLabelValues(p.groups[i].name).Inc()
			logrus.Warnf("cross_group_overlap_probe: server group %q: %v (keeping its last answer)", p.groups[i].name, err)
			continue
		}
		p.last[i] = sets[i]
	}

	publishOverlap(p, func() {
		for i := range p.groups {
			for j := i + 1; j < len(p.groups); j++ {
				if p.last[i] == nil || p.last[j] == nil {
					continue
				}
				shared := intersectTargets(p.last[i], p.last[j])
				crossGroupOverlapTargets.WithLabelValues(p.groups[i].name, p.groups[j].name).Set(float64(len(shared)))
				if len(shared) > 0 {
					logrus.Warnf("cross_group_overlap_probe: server groups %q and %q both hold %d targets, which pushed-down aggregations count twice; carve them out with inject_matchers. Examples: %s",
						p.groups[i].name, p.groups[j].name, len(shared), strings.Join(shared[:min(len(shared), overlapExamples)], ", "))
				}
			}
		}
	})
}

// targets runs the probe query on one group and returns the `by` label sets
// it answered with.
func (p *overlapProbe) targets(ctx context.Context, query func(context.Context, string, time.Time) storage.SeriesSet) (map[string]struct{}, error) {
	ss := query(ctx, p.query, time.Now())
	out := map[string]struct{}{}
	b := labels.NewScratchBuilder(len(p.cfg.By))
	for ss.Next() {
		lset := ss.At().Labels()
		b.Reset()
		for _, name := range p.cfg.By {
			b.Add(name, lset.Get(name))
		}
		b.Sort()
		out[b.Labels().String()] = struct{}{}
	}
	if err := ss.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// intersectTargets returns the targets in both sets, sorted.
func intersectTargets(a, b map[string]struct{}) []string {
	if len(b) < len(a) {
		a, b = b, a
	}
	var out []string
	for k := range a {
		if _, ok := b[k]; ok {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

// overlapGauges lets only the probe of the current config write the gauge: a
// probe from a replaced config may still be finishing a tick after a reload.
var overlapGauges struct {
	sync.Mutex
	owner *overlapProbe
}

// claimOverlapGauges hands the gauge to p (nil when no probe runs) and clears
// the pairs of the previous config.
func claimOverlapGauges(p *overlapProbe) {
	overlapGauges.Lock()
	defer overlapGauges.Unlock()
	overlapGauges.owner = p
	crossGroupOverlapTargets.Reset()
}

func publishOverlap(p *overlapProbe, write func()) {
	overlapGauges.Lock()
	defer overlapGauges.Unlock()
	if overlapGauges.owner == p {
		write()
	}
}
