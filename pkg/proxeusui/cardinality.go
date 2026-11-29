package proxeusui

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/sirupsen/logrus"

	"github.com/pvlltvk/proxeus/pkg/promhttputil"
	"github.com/pvlltvk/proxeus/pkg/servergroup"
)

// maxTSDBStatusBody caps a backend's /api/v1/status/tsdb answer; with topN at
// most 1000 per list a real one stays far below it.
const maxTSDBStatusBody = 16 << 20

// cardinalityQuery is what the Cardinality page asks every group for.
type cardinalityQuery struct {
	TopN       int
	Match      []string
	FocusLabel string
	// Date is a VictoriaMetrics day (YYYY-MM-DD); empty means today.
	Date string
}

// cardinalityBackend is one server_group as the cardinality fan-out sees it.
// BaseURLs are its targets' scheme://host{path_prefix}, which are replicas, so
// the first one that answers is enough. Params, ExtraFilters and
// InjectMatchers are how the group is scoped on the query path.
type cardinalityBackend struct {
	Name           string
	BackendType    servergroup.BackendType
	Client         *http.Client
	BaseURLs       []string
	Params         url.Values
	ExtraFilters   []string
	InjectMatchers []*labels.Matcher
}

// CardinalityStat is one row of a top-N list: a metric name, label name or
// label=value pair, and its count (bytes for memoryInBytesByLabelName).
type CardinalityStat struct {
	Name  string `json:"name"`
	Value uint64 `json:"value"`
}

// CardinalityCoverage says what a group's numbers cover. Prometheus and Thanos
// report their head block ("head", MinTime/MaxTime in ms); VictoriaMetrics
// reports one day's index ("day", Date).
type CardinalityCoverage struct {
	Kind    string `json:"kind"`
	MinTime int64  `json:"minTime,omitempty"`
	MaxTime int64  `json:"maxTime,omitempty"`
	Date    string `json:"date,omitempty"`
}

// CardinalityGroup is one server_group's entry in cardinality.json. Lists the
// backend doesn't report are omitted. Groups are never summed: series kept by
// more than one group would be counted twice.
type CardinalityGroup struct {
	Name        string                  `json:"name"`
	BackendType servergroup.BackendType `json:"backendType"`
	// Target is the base URL that answered.
	Target string `json:"target,omitempty"`
	Error  string `json:"error,omitempty"`
	// NotApplied lists the requested filters this backend type doesn't
	// support, so they were not sent.
	NotApplied []string `json:"notApplied,omitempty"`
	// Unscoped lists how the group is narrowed on the query path but not
	// here, so its numbers cover the whole backend.
	Unscoped []string             `json:"unscoped,omitempty"`
	Partial  bool                 `json:"partial,omitempty"`
	Coverage *CardinalityCoverage `json:"coverage,omitempty"`

	TotalSeries                  uint64            `json:"totalSeries"`
	TotalLabelValuePairs         uint64            `json:"totalLabelValuePairs"`
	SeriesCountByMetricName      []CardinalityStat `json:"seriesCountByMetricName,omitempty"`
	LabelValueCountByLabelName   []CardinalityStat `json:"labelValueCountByLabelName,omitempty"`
	SeriesCountByLabelValuePair  []CardinalityStat `json:"seriesCountByLabelValuePair,omitempty"`
	MemoryInBytesByLabelName     []CardinalityStat `json:"memoryInBytesByLabelName,omitempty"`
	SeriesCountByLabelName       []CardinalityStat `json:"seriesCountByLabelName,omitempty"`
	SeriesCountByFocusLabelValue []CardinalityStat `json:"seriesCountByFocusLabelValue,omitempty"`
}

// tsdbStatusResponse decodes both answers to /api/v1/status/tsdb: headStats
// from Prometheus and Thanos, totalSeries and the extra lists from
// VictoriaMetrics.
type tsdbStatusResponse struct {
	Status    string `json:"status"`
	Error     string `json:"error"`
	IsPartial bool   `json:"isPartial"`
	Data      *struct {
		HeadStats *struct {
			NumSeries     uint64 `json:"numSeries"`
			NumLabelPairs uint64 `json:"numLabelPairs"`
			MinTime       int64  `json:"minTime"`
			MaxTime       int64  `json:"maxTime"`
		} `json:"headStats"`
		TotalSeries                  *uint64           `json:"totalSeries"`
		TotalLabelValuePairs         uint64            `json:"totalLabelValuePairs"`
		SeriesCountByMetricName      []CardinalityStat `json:"seriesCountByMetricName"`
		LabelValueCountByLabelName   []CardinalityStat `json:"labelValueCountByLabelName"`
		SeriesCountByLabelValuePair  []CardinalityStat `json:"seriesCountByLabelValuePair"`
		MemoryInBytesByLabelName     []CardinalityStat `json:"memoryInBytesByLabelName"`
		SeriesCountByLabelName       []CardinalityStat `json:"seriesCountByLabelName"`
		SeriesCountByFocusLabelValue []CardinalityStat `json:"seriesCountByFocusLabelValue"`
	} `json:"data"`
}

// collectCardinality asks every backend in parallel and returns one entry per
// backend, in the order given.
func collectCardinality(ctx context.Context, backends []cardinalityBackend, q cardinalityQuery) []CardinalityGroup {
	groups := make([]CardinalityGroup, len(backends))
	var wg sync.WaitGroup
	for i, b := range backends {
		wg.Go(func() { groups[i] = groupCardinality(ctx, b, q) })
	}
	wg.Wait()
	return groups
}

func groupCardinality(ctx context.Context, b cardinalityBackend, q cardinalityQuery) CardinalityGroup {
	g := CardinalityGroup{Name: b.Name, BackendType: b.BackendType}
	if g.BackendType == "" {
		g.BackendType = BackendUnknown
	}
	params, notApplied, err := tsdbStatusParams(b, q)
	if err != nil {
		g.Error = err.Error()
		return g
	}
	g.NotApplied = notApplied
	if len(b.InjectMatchers) > 0 && b.BackendType != servergroup.BackendVictoriaMetrics {
		g.Unscoped = []string{"inject_matchers"}
	}

	if len(b.BaseURLs) == 0 {
		g.Error = "no targets"
		return g
	}
	var errs []string
	for _, base := range b.BaseURLs {
		resp, err := fetchTSDBStatus(ctx, b.Client, base, params)
		if err != nil {
			logrus.WithError(err).WithFields(logrus.Fields{"group": b.Name, "target": base}).Debug("proxeusui: cardinality request failed")
			errs = append(errs, base+": "+err.Error())
			continue
		}
		g.Target = base
		fillCardinality(&g, resp, q)
		return g
	}
	g.Error = strings.Join(errs, "; ")
	return g
}

// tsdbStatusParams builds the query for one backend. Prometheus and Thanos
// take limit; VictoriaMetrics takes topN plus the filters. Thanos answers all
// zeros to any match[], so filters go to VictoriaMetrics only and the rest are
// reported back instead of silently dropped. A group that declares no
// backend_type gets both limit and topN. The group's own params go to every
// backend, as on the query path.
func tsdbStatusParams(b cardinalityBackend, q cardinalityQuery) (url.Values, []string, error) {
	n := strconv.Itoa(q.TopN)
	v := url.Values{}
	for k, vals := range b.Params {
		v[k] = vals
	}
	vm := b.BackendType == servergroup.BackendVictoriaMetrics
	switch b.BackendType {
	case servergroup.BackendVictoriaMetrics:
		v.Set("topN", n)
	case "", BackendUnknown:
		v.Set("limit", n)
		v.Set("topN", n)
	default:
		v.Set("limit", n)
	}

	var notApplied []string
	filter := func(name string, set bool, apply func()) {
		switch {
		case !set:
		case vm:
			apply()
		default:
			notApplied = append(notApplied, name)
		}
	}
	filter("match[]", len(q.Match) > 0, func() { v["match[]"] = q.Match })
	filter("focusLabel", q.FocusLabel != "", func() { v.Set("focusLabel", q.FocusLabel) })
	filter("date", q.Date != "", func() { v.Set("date", q.Date) })

	if vm && (len(b.ExtraFilters) > 0 || len(b.InjectMatchers) > 0) {
		match, err := scopeMatch(q.Match, b.ExtraFilters, b.InjectMatchers)
		if err != nil {
			return nil, nil, err
		}
		v["match[]"] = match
	}
	return v, notApplied, nil
}

// scopeMatch narrows the user's selectors to the group: every user selector
// (or none) is ANDed with every extra_filters entry (or none), the way
// VictoriaMetrics ORs the filters, and with the inject_matchers, which the
// query path ANDs into every selector. Selectors are OR'ed in match[], so the
// result is the intersection of the group's scope with the request.
func scopeMatch(user, extraFilters []string, inject []*labels.Matcher) ([]string, error) {
	if len(user) == 0 {
		user = []string{""}
	}
	if len(extraFilters) == 0 {
		extraFilters = []string{""}
	}
	var out []string
	for _, u := range user {
		for _, f := range extraFilters {
			var ms []*labels.Matcher
			for _, sel := range []string{u, f} {
				if sel == "" {
					continue
				}
				parsed, err := parser.ParseMetricSelector(sel)
				if err != nil {
					return nil, fmt.Errorf("parsing selector %q: %w", sel, err)
				}
				ms = append(ms, parsed...)
			}
			sel, err := promhttputil.MatcherToString(append(ms, inject...))
			if err != nil {
				return nil, err
			}
			out = append(out, sel)
		}
	}
	return out, nil
}

func fetchTSDBStatus(ctx context.Context, client *http.Client, base string, params url.Values) (*tsdbStatusResponse, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/api/v1/status/tsdb?"+params.Encode(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxTSDBStatusBody))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}

	var r tsdbStatusResponse
	if err := json.Unmarshal(body, &r); err != nil {
		return nil, fmt.Errorf("decoding response: %w", err)
	}
	if r.Status != "success" {
		return nil, fmt.Errorf("backend error: %s", r.Error)
	}
	if r.Data == nil || (r.Data.HeadStats == nil && r.Data.TotalSeries == nil) {
		return nil, errors.New("unrecognized response: neither headStats nor totalSeries")
	}
	return &r, nil
}

func fillCardinality(g *CardinalityGroup, r *tsdbStatusResponse, q cardinalityQuery) {
	d := r.Data
	g.Partial = r.IsPartial
	if d.HeadStats != nil {
		g.TotalSeries = d.HeadStats.NumSeries
		g.TotalLabelValuePairs = d.HeadStats.NumLabelPairs
		g.Coverage = &CardinalityCoverage{Kind: "head", MinTime: d.HeadStats.MinTime, MaxTime: d.HeadStats.MaxTime}
	} else {
		g.TotalSeries = *d.TotalSeries
		g.TotalLabelValuePairs = d.TotalLabelValuePairs
		date := q.Date
		if date == "" {
			date = time.Now().UTC().Format(time.DateOnly)
		}
		g.Coverage = &CardinalityCoverage{Kind: "day", Date: date}
	}
	g.SeriesCountByMetricName = nonEmpty(d.SeriesCountByMetricName)
	g.LabelValueCountByLabelName = nonEmpty(d.LabelValueCountByLabelName)
	g.SeriesCountByLabelValuePair = nonEmpty(d.SeriesCountByLabelValuePair)
	g.MemoryInBytesByLabelName = nonEmpty(d.MemoryInBytesByLabelName)
	g.SeriesCountByLabelName = nonEmpty(d.SeriesCountByLabelName)
	g.SeriesCountByFocusLabelValue = nonEmpty(d.SeriesCountByFocusLabelValue)
}

func nonEmpty(s []CardinalityStat) []CardinalityStat {
	if len(s) == 0 {
		return nil
	}
	return s
}

const (
	defaultCardinalityTopN = 10
	maxCardinalityTopN     = 1000
	cardinalityTimeout     = 10 * time.Second
)

// cardinalityBackends lists the configured server_groups with their current
// targets, in config order. A group whose ServerGroup isn't running yet is
// listed without targets and so reports an error.
func (p *Prober) cardinalityBackends() []cardinalityBackend {
	cfg := p.ps.Config()
	if cfg == nil {
		return nil
	}
	sgByName := make(map[string]*servergroup.ServerGroup)
	for _, sg := range p.ps.ServerGroups() {
		if sg.Cfg != nil {
			sgByName[sg.Cfg.Name] = sg
		}
	}

	backends := make([]cardinalityBackend, 0, len(cfg.ServerGroups))
	for _, sgCfg := range cfg.ServerGroups {
		sg := sgByName[sgCfg.Name]
		b := cardinalityBackend{
			Name:        sgCfg.Name,
			BackendType: sgCfg.BackendType,
			Client:      &http.Client{Timeout: cardinalityTimeout},
			Params:      sgCfg.DownstreamParams(),
		}
		// Validated when the config loaded.
		b.InjectMatchers, _ = sgCfg.GetInjectMatchers()
		if sgCfg.VictoriaMetrics != nil {
			b.ExtraFilters = sgCfg.VictoriaMetrics.ExtraFilters
		}
		if sg != nil {
			b.Client = sg.HTTPClient(cardinalityTimeout)
			if st := sg.State(); st != nil {
				b.BaseURLs = st.BaseURLs
			}
		}
		backends = append(backends, b)
	}
	return backends
}

func (h *Handler) cardinalityBackends() []cardinalityBackend {
	if h.cardinalityBackendsFn != nil {
		return h.cardinalityBackendsFn()
	}
	return h.prober.cardinalityBackends()
}

func (h *Handler) serveCardinality(w http.ResponseWriter, r *http.Request) {
	q, err := parseCardinalityQuery(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	resp := struct {
		Groups []CardinalityGroup `json:"groups"`
	}{collectCardinality(r.Context(), h.cardinalityBackends(), q)}

	b, err := json.Marshal(resp)
	if err != nil {
		logrus.WithError(err).Error("proxeusui: error marshaling cardinality JSON")
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(b); err != nil {
		logrus.WithError(err).Debug("proxeusui: error writing cardinality JSON response")
	}
}

func parseCardinalityQuery(r *http.Request) (cardinalityQuery, error) {
	q := cardinalityQuery{
		TopN:       defaultCardinalityTopN,
		Match:      r.URL.Query()["match[]"],
		FocusLabel: r.URL.Query().Get("focusLabel"),
		Date:       r.URL.Query().Get("date"),
	}
	if s := r.URL.Query().Get("topN"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > maxCardinalityTopN {
			return q, fmt.Errorf("topN must be an integer from 1 to %d", maxCardinalityTopN)
		}
		q.TopN = n
	}
	if q.Date != "" {
		if _, err := time.Parse(time.DateOnly, q.Date); err != nil {
			return q, errors.New("date must be YYYY-MM-DD")
		}
	}
	return q, nil
}
