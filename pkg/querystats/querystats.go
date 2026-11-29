// Package querystats records, per query, what each server group was asked
// for and what it returned, for the `backends` section of the API's `stats`
// output. A Recorder lives in the request context only when the client asked
// for stats; everything else in proxeus checks FromContext and does nothing
// when it is nil.
package querystats

import (
	"context"
	"sort"
	"sync"
	"time"
)

// MaxRequests is how many request entries a Recorder keeps, by start order.
// Later requests still count towards the group totals.
const MaxRequests = 100

// Fetch paths, as set by the proxystorage wrappers.
const (
	PathPushdown = "pushdown"
	PathRaw      = "raw"
)

// Statuses of a recorded request.
const (
	StatusSuccess = "success"
	StatusError   = "error"
)

// Group identifies a configured server group in the snapshot a Recorder is
// created with.
type Group struct {
	Name    string
	Ordinal int
	Labels  map[string]string
}

// Request describes one call to a server group, as handed to it.
type Request struct {
	// GroupOrdinal is the Group.Ordinal of the group being called.
	GroupOrdinal int
	// Op is the API method: "query", "query_range" or "get_value".
	Op string
	// Path is PathPushdown or PathRaw, or "" when unknown.
	Path string
	// Query is the PromQL sent (pushdown) or the selector built from the
	// matchers (raw).
	Query string
	// Start and End bound the request; an instant query has Start == End.
	Start, End time.Time
	// Step is the query_range resolution; zero otherwise.
	Step time.Duration
	// Decision is the planning decision this request belongs to, or nil.
	Decision *Decision
}

// Recorder collects the requests of one query. It is safe for concurrent use.
type Recorder struct {
	mu        sync.Mutex
	groups    []GroupStats
	byOrdinal map[int]int // ordinal -> index in groups
	begun     int
	requests  []*RequestStats // indexed by begin order, only the first MaxRequests
	truncated int

	decisionsBegun int
	plan           []storedDecision // the finished decisions with the lowest seq, at most MaxDecisions
	planTruncated  int
	requestDecs    []*Decision           // parallel to requests
	droppedTo      map[int]map[int]int64 // loser ordinal -> winner ordinal -> series
}

type storedDecision struct {
	DecisionStats
	seq int
	d   *Decision
}

// NewRecorder returns a Recorder whose output lists groups, in ordinal order,
// even when they receive no requests.
func NewRecorder(groups []Group) *Recorder {
	r := &Recorder{byOrdinal: make(map[int]int, len(groups))}
	for _, g := range groups {
		lbls := g.Labels
		if lbls == nil {
			lbls = map[string]string{}
		}
		r.groups = append(r.groups, GroupStats{Name: g.Name, Ordinal: g.Ordinal, Labels: lbls})
	}
	sort.SliceStable(r.groups, func(i, j int) bool { return r.groups[i].Ordinal < r.groups[j].Ordinal })
	for i, g := range r.groups {
		r.byOrdinal[g.Ordinal] = i
	}
	return r
}

// Begin starts timing req. Its place in the request list is decided here, by
// call order, not by when it finishes.
func (r *Recorder) Begin(req Request) *Entry {
	r.mu.Lock()
	seq := r.begun
	r.begun++
	r.mu.Unlock()
	return &Entry{r: r, seq: seq, req: req, start: time.Now()}
}

// group returns the index of the group with the given ordinal, adding a row
// for an ordinal missing from the snapshot. r.mu must be held.
func (r *Recorder) group(ordinal int) int {
	if i, ok := r.byOrdinal[ordinal]; ok {
		return i
	}
	r.groups = append(r.groups, GroupStats{Ordinal: ordinal, Labels: map[string]string{}})
	r.byOrdinal[ordinal] = len(r.groups) - 1
	return len(r.groups) - 1
}

// Stats returns what has been recorded so far.
func (r *Recorder) Stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := Stats{
		Groups:            make([]GroupStats, len(r.groups)),
		Requests:          make([]RequestStats, 0, len(r.requests)),
		RequestsTruncated: r.truncated,
		Plan:              make([]DecisionStats, len(r.plan)),
		PlanTruncated:     r.planTruncated,
	}
	copy(s.Groups, r.groups)
	sort.SliceStable(s.Groups, func(i, j int) bool { return s.Groups[i].Ordinal < s.Groups[j].Ordinal })
	for i := range s.Groups {
		g := &s.Groups[i]
		g.Dedup.DroppedTo = []DroppedTo{}
		for w, n := range r.droppedTo[g.Ordinal] {
			g.Dedup.DroppedTo = append(g.Dedup.DroppedTo, DroppedTo{Ordinal: w, Name: r.groups[r.group(w)].Name, Series: n})
		}
		sort.Slice(g.Dedup.DroppedTo, func(a, b int) bool { return g.Dedup.DroppedTo[a].Ordinal < g.Dedup.DroppedTo[b].Ordinal })
	}

	// Decisions finish in any order; the output follows begin order.
	order := make([]storedDecision, len(r.plan))
	copy(order, r.plan)
	sort.Slice(order, func(i, j int) bool { return order[i].seq < order[j].seq })
	index := make(map[int]int, len(order))
	for i, d := range order {
		s.Plan[i] = d.DecisionStats
		index[d.seq] = i
	}

	for seq, rs := range r.requests {
		if rs == nil {
			continue
		}
		out := *rs
		if d := r.requestDecs[seq]; d != nil && d.state == decisionStored {
			i := index[d.seq]
			out.Decision = &i
		}
		s.Requests = append(s.Requests, out)
	}
	return s
}

// Entry is one in-flight request returned by Begin.
type Entry struct {
	r     *Recorder
	seq   int
	req   Request
	start time.Time
	once  sync.Once
}

// Finish stops timing and records what the group returned. A non-nil err
// marks the request as failed. Calling Finish more than once has no effect.
func (e *Entry) Finish(series, samples int64, err error) {
	e.once.Do(func() { e.finish(series, samples, err) })
}

func (e *Entry) finish(series, samples int64, err error) {
	took := time.Since(e.start).Seconds()
	r := e.r
	r.mu.Lock()
	defer r.mu.Unlock()

	g := &r.groups[r.group(e.req.GroupOrdinal)]
	g.Requests++
	g.Series += series
	g.Samples += samples
	g.Duration += took
	if err != nil {
		g.Errors++
	}

	if e.seq >= MaxRequests {
		r.truncated++
		return
	}
	rs := &RequestStats{
		Group:    g.Name,
		Ordinal:  g.Ordinal,
		Op:       e.req.Op,
		Path:     e.req.Path,
		Query:    e.req.Query,
		Start:    unixSeconds(e.req.Start),
		End:      unixSeconds(e.req.End),
		Step:     e.req.Step.Seconds(),
		Duration: took,
		Series:   series,
		Samples:  samples,
		Status:   StatusSuccess,
	}
	if err != nil {
		rs.Status = StatusError
		rs.Error = err.Error()
	}
	if len(r.requests) <= e.seq {
		r.requests = append(r.requests, make([]*RequestStats, e.seq+1-len(r.requests))...)
	}
	r.requests[e.seq] = rs
	if len(r.requestDecs) <= e.seq {
		r.requestDecs = append(r.requestDecs, make([]*Decision, e.seq+1-len(r.requestDecs))...)
	}
	r.requestDecs[e.seq] = e.req.Decision
}

func unixSeconds(t time.Time) float64 {
	return float64(t.UnixNano()) / 1e9
}

// Stats is the `backends` section of the API stats.
type Stats struct {
	Groups            []GroupStats    `json:"groups"`
	Requests          []RequestStats  `json:"requests"`
	RequestsTruncated int             `json:"requestsTruncated"`
	Plan              []DecisionStats `json:"plan"`
	PlanTruncated     int             `json:"planTruncated"`
}

// DecisionStats is one planning decision.
type DecisionStats struct {
	Kind   string `json:"kind"`
	Query  string `json:"query"`
	Result string `json:"result"`
	Reason string `json:"reason"`
	Depth  int    `json:"depth"`
}

// DedupStats is a group's part in cross-group deduplication.
type DedupStats struct {
	SeriesWon     int64       `json:"seriesWon"`
	SeriesDropped int64       `json:"seriesDropped"`
	SamplesFilled int64       `json:"samplesFilled"`
	DroppedTo     []DroppedTo `json:"droppedTo"`
}

// DroppedTo counts series a group lost to the group with Ordinal.
type DroppedTo struct {
	Ordinal int    `json:"ordinal"`
	Name    string `json:"name"`
	Series  int64  `json:"series"`
}

// GroupStats sums one group's requests. Duration is the sum of their
// durations, in seconds.
type GroupStats struct {
	Name     string            `json:"name"`
	Ordinal  int               `json:"ordinal"`
	Labels   map[string]string `json:"labels"`
	Requests int               `json:"requests"`
	Errors   int               `json:"errors"`
	Series   int64             `json:"series"`
	Samples  int64             `json:"samples"`
	Duration float64           `json:"duration"`
	Dedup    DedupStats        `json:"dedup"`
}

// RequestStats is one request. Start and End are Unix seconds, Step and
// Duration are seconds.
type RequestStats struct {
	Group    string  `json:"group"`
	Ordinal  int     `json:"ordinal"`
	Op       string  `json:"op"`
	Path     string  `json:"path,omitempty"`
	Query    string  `json:"query"`
	Start    float64 `json:"start"`
	End      float64 `json:"end"`
	Step     float64 `json:"step,omitempty"`
	Duration float64 `json:"duration"`
	Series   int64   `json:"series"`
	Samples  int64   `json:"samples"`
	Status   string  `json:"status"`
	Error    string  `json:"error,omitempty"`
	Decision *int    `json:"decision"`
}

type recorderKey struct{}

// NewContext returns ctx carrying r.
func NewContext(ctx context.Context, r *Recorder) context.Context {
	return context.WithValue(ctx, recorderKey{}, r)
}

// FromContext returns the Recorder in ctx, or nil.
func FromContext(ctx context.Context) *Recorder {
	r, _ := ctx.Value(recorderKey{}).(*Recorder)
	return r
}

type pathKey struct{}

// WithPath marks ctx with the fetch path of the calls made under it.
func WithPath(ctx context.Context, path string) context.Context {
	return context.WithValue(ctx, pathKey{}, path)
}

// PathFromContext returns the path set by WithPath, or "".
func PathFromContext(ctx context.Context) string {
	p, _ := ctx.Value(pathKey{}).(string)
	return p
}

// MaxDecisions is how many plan decisions a Recorder keeps: the finished ones
// that began first. An enclosing decision begins before, and finishes after,
// the decisions inside it, so it must be able to evict them.
const MaxDecisions = 100

// Decision is one planning decision, numbered when it begins.
type Decision struct {
	r     *Recorder
	seq   int
	kind  string
	query func() string
	depth int
	state decisionState
}

type decisionState int

const (
	decisionOpen decisionState = iota
	decisionStored
	decisionDropped // discarded, or finished past MaxDecisions
)

// BeginDecision starts a decision. The query function is called at most once,
// and only if the decision is kept. It returns nil on a nil Recorder.
func (r *Recorder) BeginDecision(kind string, query func() string, depth int) *Decision {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	d := &Decision{r: r, seq: r.decisionsBegun, kind: kind, query: query, depth: depth}
	r.decisionsBegun++
	return d
}

// PlanFull reports whether MaxDecisions decisions are stored already. A
// decision begun now has a higher seq than every stored one, so it would only
// count towards PlanTruncated. It is true for a nil Recorder.
func (r *Recorder) PlanFull() bool {
	if r == nil {
		return true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.plan) >= MaxDecisions
}

// Finish records the outcome of d. With MaxDecisions already stored, the
// decision with the highest seq, d or a stored one, is dropped and counts
// towards PlanTruncated.
func (d *Decision) Finish(result, reason string) {
	if d == nil {
		return
	}
	r := d.r
	r.mu.Lock()
	defer r.mu.Unlock()
	if d.state != decisionOpen {
		return
	}
	slot := len(r.plan)
	if slot >= MaxDecisions {
		slot = 0
		for i, s := range r.plan {
			if s.seq > r.plan[slot].seq {
				slot = i
			}
		}
		r.planTruncated++
		if r.plan[slot].seq < d.seq {
			d.state = decisionDropped
			return
		}
		r.plan[slot].d.state = decisionDropped
	} else {
		r.plan = append(r.plan, storedDecision{})
	}
	d.state = decisionStored
	r.plan[slot] = storedDecision{seq: d.seq, d: d, DecisionStats: DecisionStats{
		Kind: d.kind, Query: d.query(), Result: result, Reason: reason, Depth: d.depth,
	}}
}

// Discard drops d without using a slot in the plan.
func (d *Decision) Discard() {
	if d == nil {
		return
	}
	d.r.mu.Lock()
	defer d.r.mu.Unlock()
	if d.state == decisionOpen {
		d.state = decisionDropped
	}
}

// Depth returns the depth d was begun with, or -1 for a nil Decision.
func (d *Decision) Depth() int {
	if d == nil {
		return -1
	}
	return d.depth
}

type decisionKey struct{}

// WithDecision returns ctx carrying d.
func WithDecision(ctx context.Context, d *Decision) context.Context {
	return context.WithValue(ctx, decisionKey{}, d)
}

// DecisionFromContext returns the Decision in ctx, or nil.
func DecisionFromContext(ctx context.Context) *Decision {
	d, _ := ctx.Value(decisionKey{}).(*Decision)
	return d
}

// RecordWin counts one series the group with winnerOrdinal won against others.
func (r *Recorder) RecordWin(winnerOrdinal int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.groups[r.group(winnerOrdinal)].Dedup.SeriesWon++
}

// RecordDrop counts one series the group with loserOrdinal lost to the group
// with winnerOrdinal.
func (r *Recorder) RecordDrop(winnerOrdinal, loserOrdinal int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.groups[r.group(loserOrdinal)].Dedup.SeriesDropped++
	if r.droppedTo == nil {
		r.droppedTo = map[int]map[int]int64{}
	}
	if r.droppedTo[loserOrdinal] == nil {
		r.droppedTo[loserOrdinal] = map[int]int64{}
	}
	r.droppedTo[loserOrdinal][winnerOrdinal]++
}

// RecordFilled counts n samples the group with fillerOrdinal supplied into
// another group's winning series.
func (r *Recorder) RecordFilled(fillerOrdinal int, n int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.groups[r.group(fillerOrdinal)].Dedup.SamplesFilled += int64(n)
}
