package servergroup

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/api"
	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/client_golang/prometheus"
	config_util "github.com/prometheus/common/config"
	"github.com/prometheus/common/model"
	prom_config "github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/discovery"
	"github.com/prometheus/prometheus/discovery/targetgroup"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/relabel"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/storage/remote"
	"github.com/prometheus/sigv4"
	"github.com/sirupsen/logrus"

	"github.com/pvlltvk/proxeus/pkg/logging"
	"github.com/pvlltvk/proxeus/pkg/middleware"
	"github.com/pvlltvk/proxeus/pkg/promclient"
	"github.com/pvlltvk/proxeus/pkg/querybudget"
	//	sd_config "github.com/prometheus/prometheus/discovery/config"
)

var (
	// Classic buckets for scrapers without native histogram support; the
	// native form gives finer resolution without per-bucket series.
	serverGroupDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:                            "proxeus_server_group_request_duration_seconds",
		Help:                            "Duration of calls to servergroup instances.",
		Buckets:                         []float64{.01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120},
		NativeHistogramBucketFactor:     1.1,
		NativeHistogramMaxBucketNumber:  100,
		NativeHistogramMinResetDuration: time.Hour,
	}, []string{"server_group", "host", "call", "status"})

	serverGroupRequestErrors = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "proxeus_server_group_request_errors_total",
		Help: "Total number of failed requests to servergroup instances",
	}, []string{"server_group", "host", "call"})

	// serverGroupTargets tracks the number of targets currently discovered for
	// each server group, so a zero-target group can be alerted on (e.g.
	// `proxeus_server_group_targets == 0`). The ordinal is guaranteed unique; the name
	// label is the optional, human-readable group name (empty when unset).
	serverGroupTargets = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "proxeus_server_group_targets",
		Help: "Number of targets currently discovered for a server group.",
	}, []string{"ordinal", "name"})
)

func init() {
	prometheus.MustRegister(serverGroupDuration)
	prometheus.MustRegister(serverGroupRequestErrors)
	prometheus.MustRegister(serverGroupTargets)
}

// New creates a new servergroup
func NewServerGroup() (*ServerGroup, error) {
	ctx, ctxCancel := context.WithCancel(context.Background())
	// Create the targetSet (which will maintain all of the updating etc. in the background)
	sg := &ServerGroup{
		ctx:       ctx,
		ctxCancel: ctxCancel,
		Ready:     make(chan struct{}),
	}

	// TODO: route SD metrics into the global registry. We use a fresh registry
	// here to avoid double-registration when multiple servergroups exist.
	sdMetrics, err := discovery.RegisterSDMetrics(prometheus.NewRegistry(), discovery.NewRefreshMetrics(prometheus.NewRegistry()))
	if err != nil {
		return nil, err
	}
	sdLogger := logging.NewLogger(logrus.WithField("component", "servergroup-discovery"))
	sg.targetManager = discovery.NewManager(ctx, sdLogger, prometheus.NewRegistry(), sdMetrics)
	if sg.targetManager == nil {
		return nil, fmt.Errorf("failed to create discovery manager")
	}
	// Background the updating
	// Run only returns its context's error, once the group is canceled.
	go func() { _ = sg.targetManager.Run() }()
	go sg.Sync()

	return sg, nil
}

// ServerGroupState encapsulates the state of a serverGroup from service discovery
type ServerGroupState struct {
	// Targets is the list of target URLs for this discovery round
	Targets []string
	// BaseURLs are the targets' scheme://host{path_prefix} after relabeling,
	// in the order of Targets.
	BaseURLs  []string
	apiClient promclient.API
	// buckets is the number of distinct label sets added to target results:
	// targets with identical labels are HA replicas, the rest are shards.
	buckets int

	ctx       context.Context
	ctxCancel context.CancelFunc
}

// ServerGroup encapsulates a set of prometheus downstreams to query/aggregate
type ServerGroup struct {
	ctx       context.Context
	ctxCancel context.CancelFunc

	loaded bool
	Ready  chan struct{}

	// TODO: lock/atomics on cfg and client
	Cfg           *Config
	client        *http.Client
	targetManager *discovery.Manager

	// headers are the HTTP headers set on every downstream request: those
	// derived from the dialect block merged with the generic http_headers map.
	// Computed once in ApplyConfig rather than per request.
	headers map[string]string

	OriginalURLs []string

	state atomic.Value

	// histogramCache backs IsHistogramMetric. The background refresh loop is
	// only started when Cfg.HistogramMetadataRefresh > 0; when zero, the
	// cache stays empty and IsHistogramMetric always returns false (AST-only
	// routing). See pkg/servergroup/histogram_cache.go.
	histogramCache histogramMetadataCache
}

// IsHistogramMetric reports whether the given metric name is known to be a
// histogram metric in this server group's most recent metadata snapshot.
// Returns false when the metadata cache is disabled (the default), when no
// fetch has succeeded yet, or when the name simply isn't a histogram.
//
// Used by the proxy-level histogram routing decision to disable HTTP-API
// pushdown for queries that touch histogram metrics, even when the query
// doesn't invoke one of the histogram-only PromQL functions.
func (s *ServerGroup) IsHistogramMetric(name string) bool {
	return s.histogramCache.Contains(name)
}

// groupIdentifier returns a human-readable identifier for this server group for
// use in logs. The ordinal is always included (it is guaranteed unique); the
// optional, non-unique name is appended when set.
func (s *ServerGroup) groupIdentifier() string {
	if s.Cfg == nil {
		return "unknown"
	}
	if s.Cfg.Name != "" {
		return fmt.Sprintf("ord=%d name=%s", s.Cfg.Ordinal, s.Cfg.Name)
	}
	return fmt.Sprintf("ord=%d", s.Cfg.Ordinal)
}

func (s *ServerGroup) logTargetTransition(oldCount, newCount int, initial bool) {
	fields := logrus.Fields{
		"old_targets": oldCount,
		"new_targets": newCount,
	}
	if s.Cfg != nil {
		fields["ordinal"] = s.Cfg.Ordinal
		if s.Cfg.Name != "" {
			fields["name"] = s.Cfg.Name
		}
	}

	ident := s.groupIdentifier()
	switch {
	case initial && newCount == 0:
		logrus.WithFields(fields).Warnf("ServerGroup %s started with zero targets; check service discovery configuration and relabel rules", ident)
	case oldCount > 0 && newCount == 0:
		logrus.WithFields(fields).Warnf("ServerGroup %s transitioned to zero targets; check service discovery configuration and relabel rules", ident)
	}
}

// Cancel stops backround processes (e.g. discovery manager)
func (s *ServerGroup) Cancel() {
	s.ctxCancel()
}

// RoundTrip allows us to intercept and mutate downstream HTTP requests at the transport level
func (s *ServerGroup) RoundTrip(r *http.Request) (*http.Response, error) {
	for k, v := range middleware.GetHeaders(r.Context()) {
		r.Header.Set(k, v)
	}
	for k, v := range s.headers {
		r.Header.Set(k, v)
		logrus.Tracef("Set ServerGroup custom header %s", k)
	}
	// Ensure Body is non-nil so downstream transports (e.g. SigV4) that
	// unconditionally read the body don't panic on GET requests.
	if r.Body == nil {
		r.Body = http.NoBody
	}
	return s.client.Transport.RoundTrip(r)
}

// queryClient is the client the downstream API clients are built on; the
// redirect policy lives here because only an http.Client applies it.
func (s *ServerGroup) queryClient() *http.Client {
	client := &http.Client{Transport: s}
	if !s.Cfg.HTTPConfig.HTTPConfig.FollowRedirects {
		client.CheckRedirect = func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}
	} else {
		client.CheckRedirect = sameHostRedirect
	}
	return client
}

// HTTPClient returns a client on the group's transport with its redirect
// policy, for requests outside the API clients (the UI prober).
func (s *ServerGroup) HTTPClient(timeout time.Duration) *http.Client {
	c := s.queryClient()
	c.Timeout = timeout
	return c
}

// sameHostRedirect refuses redirects to another host: the auth and header
// round trippers re-add credentials to every request, undoing net/http's
// stripping of sensitive headers on cross-host redirects.
func sameHostRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}
	if req.URL.Scheme != via[0].URL.Scheme || req.URL.Host != via[0].URL.Host {
		return fmt.Errorf("redirect to a different host %s refused", req.URL.Host)
	}
	return nil
}

// Sync updates the targets from our discovery manager
func (s *ServerGroup) Sync() {
	syncCh := s.targetManager.SyncCh()

	for {
		select {
		case <-s.ctx.Done():
			return
		case targetGroupMap := <-syncCh:
			logrus.Debug("Updating targets from discovery manager")
			// TODO: retry and error handling
			err := s.loadTargetGroupMap(targetGroupMap)
			for err != nil {
				logrus.Errorf("Error loading servergroup, retrying: %v", err)
				// TODO: configurable backoff
				select {
				case <-time.After(time.Second):
					err = s.loadTargetGroupMap(targetGroupMap)
				case <-s.ctx.Done():
					return
				}
			}
		}
	}
}

// apiClientMetricFunc returns a promclient.MultiAPIMetricFunc that records
// per-target request duration and error metrics for the given server group,
// tagging each observation with the target host at index i in targets.
func apiClientMetricFunc(sgName string, targets []string) promclient.MultiAPIMetricFunc {
	return func(i int, api, status string, took float64) {
		serverGroupDuration.WithLabelValues(sgName, targets[i], api, status).Observe(took)
		if status == "error" {
			serverGroupRequestErrors.WithLabelValues(sgName, targets[i], api).Inc()
		}
	}
}

func (s *ServerGroup) loadTargetGroupMap(targetGroupMap map[string][]*targetgroup.Group) (err error) {
	targets := make([]string, 0)
	baseURLs := make([]string, 0)
	apiClients := make([]promclient.API, 0)
	targetKeys := make(map[model.Fingerprint]struct{})
	queryParams := s.Cfg.queryParams()

	ctx, ctxCancel := context.WithCancel(s.ctx)
	oldState := s.State()
	oldCount := 0
	if oldState != nil {
		oldCount = len(oldState.Targets)
	}
	defer func() {
		if err != nil {
			ctxCancel()
		}
	}()

	for _, targetGroupList := range targetGroupMap {
		for _, targetGroup := range targetGroupList {
			for _, target := range targetGroup.Targets {
				lbls := make([]labels.Label, 0, len(target)+len(targetGroup.Labels)+2)

				for ln, lv := range target {
					lbls = append(lbls, labels.Label{Name: string(ln), Value: string(lv)})
				}

				for ln, lv := range targetGroup.Labels {
					if _, ok := target[ln]; !ok {
						lbls = append(lbls, labels.Label{Name: string(ln), Value: string(lv)})
					}
				}

				lbls = append(lbls, labels.Label{Name: model.SchemeLabel, Value: s.Cfg.Scheme})
				lbls = append(lbls, labels.Label{Name: PathPrefixLabel, Value: s.Cfg.PathPrefix})

				lset := labels.New(lbls...)

				logrus.Tracef("Potential target pre-relabel: %v", lset)
				lset, keep := relabel.Process(lset, s.Cfg.RelabelConfigs...)
				logrus.Tracef("Potential target post-relabel: %v", lset)
				// Check if the target was dropped, if so we skip it
				if !keep || lset.IsEmpty() {
					continue
				}

				// If there is no address, then we can't use this set of targets
				if v := lset.Get(model.AddressLabel); v == "" {
					return fmt.Errorf("discovery target is missing address label: %v", lset)
				}

				u := &url.URL{
					Scheme: lset.Get(model.SchemeLabel),
					Host:   lset.Get(model.AddressLabel),
					Path:   lset.Get(PathPrefixLabel),
				}

				targets = append(targets, u.Host)
				baseURLs = append(baseURLs, strings.TrimRight(u.String(), "/"))

				client, err := api.NewClient(api.Config{Address: u.String(), Client: s.queryClient()})
				if err != nil {
					return err
				}

				if len(queryParams) > 0 {
					client = promclient.NewClientArgsWrap(client, queryParams)
				}

				var apiClient promclient.API
				apiClient = &promclient.PromAPIV1{API: v1.NewAPI(client), Client: client}

				// Raw fetches through VictoriaMetrics' export endpoint; every
				// other call stays on the v1 API above.
				if s.Cfg.vmExport() {
					apiClient = &promclient.PromAPIVMExport{
						API:            apiClient,
						Client:         client,
						MaxRowsPerLine: s.Cfg.VictoriaMetrics.ExportMaxRowsPerLine,
					}
				}

				// If debug logging is enabled, wrap the client with a debugAPI client
				// Since these are called in the reverse order of what we add, we want
				// to make sure that this is the first wrap of the client
				if logrus.GetLevel() >= logrus.DebugLevel {
					apiClient = &promclient.DebugAPI{apiClient, u.String()}
				}

				if s.Cfg.RemoteRead {
					u.Path = path.Join(u.Path, s.Cfg.RemoteReadPath)
					cfg := &remote.ClientConfig{
						URL:              &config_util.URL{u},
						HTTPClientConfig: s.Cfg.HTTPConfig.HTTPConfig,
						SigV4Config:      s.Cfg.HTTPConfig.SigV4Config,
						Headers:          s.headers,
						Timeout:          model.Duration(time.Minute * 2),
						ChunkedReadLimit: prom_config.DefaultChunkedReadLimit,
					}
					remoteStorageClient, err := remote.NewReadClient("foo", cfg)
					if err != nil {
						return err
					}
					rc, ok := remoteStorageClient.(*remote.Client)
					if !ok {
						return fmt.Errorf("unexpected remote read client %T", remoteStorageClient)
					}
					if s.Cfg.HTTPConfig.HTTPConfig.FollowRedirects {
						rc.Client.CheckRedirect = sameHostRedirect
					}
					rc.Client.Transport = querybudget.RoundTripper(rc.Client.Transport)

					apiClient = &promclient.PromAPIRemoteRead{apiClient, remoteStorageClient}
				}

				// Optionally add time range layers
				if s.Cfg.AbsoluteTimeRangeConfig != nil {
					apiClient = &promclient.AbsoluteTimeFilter{
						API:      apiClient,
						Start:    s.Cfg.AbsoluteTimeRangeConfig.Start,
						End:      s.Cfg.AbsoluteTimeRangeConfig.End,
						Truncate: s.Cfg.AbsoluteTimeRangeConfig.Truncate,
					}
				}

				if s.Cfg.RelativeTimeRangeConfig != nil {
					apiClient = &promclient.RelativeTimeFilter{
						API:      apiClient,
						Start:    s.Cfg.RelativeTimeRangeConfig.Start,
						End:      s.Cfg.RelativeTimeRangeConfig.End,
						Truncate: s.Cfg.RelativeTimeRangeConfig.Truncate,
					}
				}

				// Optionally re-stamp step-aligned query_range results back onto the
				// requested step grid. Enabled per-server-group for backends (e.g.
				// Mimir/Cortex) that snap query_range output to the epoch grid; see #787.
				if s.Cfg.AlignQueryRangeWithStep {
					apiClient = &promclient.StepAlignClient{API: apiClient}
				}

				// We remove all private labels after we set the target entry
				modelLabelSet := make(model.LabelSet, lset.Len())
				lset.Range(func(lbl labels.Label) {
					if !strings.HasPrefix(lbl.Name, model.ReservedLabelPrefix) {
						modelLabelSet[model.LabelName(lbl.Name)] = model.LabelValue(lbl.Value)
					}
				})

				// Inject static matchers into all requests sent to this target. This is
				// applied beneath the label-manipulation wrappers below so the matchers
				// reach the downstream verbatim, without interacting with label_filter's
				// query filtering or metrics_relabel's matcher reversal.
				if injectMatchers, err := s.Cfg.GetInjectMatchers(); err != nil {
					return err
				} else if len(injectMatchers) > 0 {
					apiClient, err = promclient.NewInjectMatchersClient(apiClient, injectMatchers)
					if err != nil {
						return err
					}
				}

				// Add labels
				targetLabels := modelLabelSet.Merge(s.Cfg.Labels)
				targetKeys[targetLabels.Fingerprint()] = struct{}{}
				apiClient = &promclient.AddLabelClient{apiClient, targetLabels}

				// Add MetricRelabel if set
				if len(s.Cfg.MetricsRelabelConfigs) > 0 {
					tmp, err := promclient.NewMetricsRelabelClient(apiClient, s.Cfg.MetricsRelabelConfigs)
					if err != nil {
						return err
					}
					apiClient = tmp
				}

				// Add LabelFilter if configured
				if s.Cfg.LabelFilterConfig != nil {
					apiClient, err = promclient.NewLabelFilterClient(ctx, apiClient, s.Cfg.LabelFilterConfig)
					if err != nil {
						return err
					}
				}

				// Add wrap for the specific target, and add to the list
				apiClients = append(apiClients, &promclient.ErrorWrap{A: apiClient, Msg: "error in target=" + u.String(), OmitOnQueryError: true})
			}
		}
	}

	// The "server_group" metric label must never be empty: fall back to
	// "sg-<ordinal>" the same way ApplyConfig resolves the default name.
	sgName := s.Cfg.Name
	if sgName == "" {
		sgName = fmt.Sprintf("sg-%d", s.Cfg.Ordinal)
	}

	logrus.Debugf("Updating targets from discovery manager: %v", targets)
	multiAPI, err := promclient.NewMultiAPI(apiClients, s.Cfg.GetAntiAffinity(), s.Cfg.AntiAffinityDynamic, apiClientMetricFunc(sgName, targets), 1, s.Cfg.GetPreferMax())
	if err != nil {
		return err
	}

	newState := &ServerGroupState{
		Targets:  targets,
		BaseURLs: baseURLs,
		buckets:  len(targetKeys),
		// Add error wrap for this specific servergroup. Query stats sit inside
		// ignore_error/downgrade_error below, so a hidden failure still shows.
		apiClient: &promclient.QueryStatsAPI{
			API:     &promclient.ErrorWrap{A: multiAPI, Msg: fmt.Sprintf("error in servergroup ord=%d", s.Cfg.Ordinal)},
			Ordinal: s.Cfg.Ordinal,
		},
		ctx:       ctx,
		ctxCancel: ctxCancel,
	}

	if s.Cfg.IgnoreError {
		newState.apiClient = &promclient.IgnoreErrorAPI{newState.apiClient}
	}

	if s.Cfg.DowngradeError {
		newState.apiClient = &promclient.DowngradeErrorAPI{newState.apiClient}
	}

	s.logTargetTransition(oldCount, len(targets), !s.loaded)
	serverGroupTargets.WithLabelValues(strconv.Itoa(s.Cfg.Ordinal), s.Cfg.Name).Set(float64(len(targets)))

	s.state.Store(newState) // Store new state
	if oldState != nil {
		oldState.ctxCancel() // Cancel the old state
	}

	if !s.loaded {
		s.loaded = true
		close(s.Ready)
	}

	return nil
}

// ApplyConfig applies new configuration to the ServerGroup
// TODO: move config + client into state object to be swapped with atomics
func (s *ServerGroup) ApplyConfig(cfg *Config) error {
	s.Cfg = cfg
	s.headers = cfg.httpHeaders()

	// Copy/paste from upstream prometheus/common until https://github.com/prometheus/common/issues/144 is resolved
	tlsConfig, err := config_util.NewTLSConfig(&cfg.HTTPConfig.HTTPConfig.TLSConfig)
	if err != nil {
		return errors.Wrap(err, "error loading TLS client config")
	}
	// The only timeout we care about is the configured scrape timeout.
	// It is applied on request. So we leave out any timings here.
	httpCfg := &cfg.HTTPConfig.HTTPConfig
	transport := &http.Transport{
		Proxy:               httpCfg.Proxy(),
		ProxyConnectHeader:  httpCfg.GetProxyConnectHeader(),
		MaxIdleConns:        cfg.MaxIdleConns,
		MaxIdleConnsPerHost: cfg.MaxIdleConnsPerHost, // see https://github.com/golang/go/issues/13801
		DisableKeepAlives:   false,
		TLSClientConfig:     tlsConfig,
		// 5 minutes is typically above the maximum sane scrape interval. So we can
		// use keepalive for all configurations.
		IdleConnTimeout:   cfg.IdleConnTimeout,
		DialContext:       (&net.Dialer{Timeout: cfg.HTTPConfig.DialTimeout}).DialContext,
		ForceAttemptHTTP2: httpCfg.EnableHTTP2,
	}
	if httpCfg.EnableHTTP2 {
		// Same dead-connection guard as prometheus/common (ReadIdleTimeout there).
		transport.HTTP2 = &http.HTTP2Config{SendPingTimeout: time.Minute}
	}
	var rt http.RoundTripper = transport

	// If SigV4 is configured, wrap the transport with SigV4 round tripper
	if cfg.HTTPConfig.SigV4Config != nil {
		rt, err = sigv4.NewSigV4RoundTripper(cfg.HTTPConfig.SigV4Config, rt)
		if err != nil {
			return errors.Wrap(err, "error creating SigV4 round tripper")
		}
	}

	// If a bearer token is provided, create a round tripper that will set the
	// Authorization header correctly on each request.
	if len(cfg.HTTPConfig.HTTPConfig.BearerToken) > 0 {
		rt = config_util.NewAuthorizationCredentialsRoundTripper("Bearer", config_util.NewInlineSecret(string(cfg.HTTPConfig.HTTPConfig.BearerToken)), rt)
	} else if len(cfg.HTTPConfig.HTTPConfig.BearerTokenFile) > 0 {
		rt = config_util.NewAuthorizationCredentialsRoundTripper("Bearer", config_util.NewFileSecret(cfg.HTTPConfig.HTTPConfig.BearerTokenFile), rt)
	}

	if a := cfg.HTTPConfig.HTTPConfig.Authorization; a != nil {
		authType := a.Type
		if authType == "" {
			authType = "Bearer"
		}
		var credentials config_util.SecretReader = config_util.NewInlineSecret(string(a.Credentials))
		if a.CredentialsFile != "" {
			credentials = config_util.NewFileSecret(a.CredentialsFile)
		}
		rt = config_util.NewAuthorizationCredentialsRoundTripper(authType, credentials, rt)
	}

	if b := httpCfg.BasicAuth; b != nil {
		var usernameSecret config_util.SecretReader = config_util.NewInlineSecret(b.Username)
		if b.UsernameFile != "" {
			usernameSecret = config_util.NewFileSecret(b.UsernameFile)
		}
		var passwordSecret config_util.SecretReader
		switch {
		case len(b.Password) > 0:
			passwordSecret = config_util.NewInlineSecret(string(b.Password))
		case len(b.PasswordFile) > 0:
			passwordSecret = config_util.NewFileSecret(b.PasswordFile)
		}
		rt = config_util.NewBasicAuthRoundTripper(usernameSecret, passwordSecret, rt)
	}

	if httpCfg.HTTPHeaders != nil {
		// ServerGroup.RoundTrip sets the group-level headers first and the
		// upstream round tripper only adds, so drop the names the group sets
		// to keep a single value, the group-level one.
		groupHeaders := make(map[string]struct{}, len(s.headers))
		for name := range s.headers {
			groupHeaders[http.CanonicalHeaderKey(name)] = struct{}{}
		}
		headers := config_util.Headers{Headers: make(map[string]config_util.Header, len(httpCfg.HTTPHeaders.Headers))}
		for name, h := range httpCfg.HTTPHeaders.Headers {
			if _, ok := groupHeaders[http.CanonicalHeaderKey(name)]; !ok {
				headers.Headers[name] = h
			}
		}
		rt = config_util.NewHeadersRoundTripper(&headers, rt)
	}

	s.client = &http.Client{Transport: querybudget.RoundTripper(rt)}

	if err := s.targetManager.ApplyConfig(map[string]discovery.Configs{"foo": cfg.ServiceDiscoveryConfigs}); err != nil {
		return err
	}

	// Start the metadata cache if histogram routing is configured to use it.
	// The cache's start is idempotent — repeated ApplyConfig calls won't
	// spawn duplicate goroutines.
	s.histogramCache.start(
		s.ctx,
		func() promclient.API {
			st := s.State()
			if st == nil {
				return nil
			}
			return st.apiClient
		},
		cfg.NativeHistogram.MetadataRefresh,
		logrus.WithFields(logrus.Fields{
			"component": "histogram-metadata-cache",
			"sg":        cfg.Ordinal,
		}),
	)
	return nil
}

// State returns the current ServerGroupState
func (s *ServerGroup) State() *ServerGroupState {
	tmp := s.state.Load()
	if ret, ok := tmp.(*ServerGroupState); ok {
		return ret
	}
	return nil
}

// SingleBucket reports whether every current target shares the same key
// labels, i.e. all targets are HA replicas and each one sees the whole series
// set. With several buckets the results of the shards are unioned instead.
func (s *ServerGroup) SingleBucket() bool {
	st := s.State()
	return st == nil || st.buckets <= 1
}

// GetValue loads the raw data for a given set of matchers in the time range
func (s *ServerGroup) GetValue(ctx context.Context, start, end time.Time, matchers []*labels.Matcher) storage.SeriesSet {
	return s.seriesSetWithTimeout(ctx, func(ctx context.Context) storage.SeriesSet {
		return s.State().apiClient.GetValue(ctx, start, end, matchers)
	})
}

// Query performs a query for the given time.
func (s *ServerGroup) Query(ctx context.Context, query string, ts time.Time) storage.SeriesSet {
	return s.seriesSetWithTimeout(ctx, func(ctx context.Context) storage.SeriesSet {
		return s.State().apiClient.Query(ctx, query, ts)
	})
}

// QueryRange performs a query for the given range.
func (s *ServerGroup) QueryRange(ctx context.Context, query string, r v1.Range) storage.SeriesSet {
	return s.seriesSetWithTimeout(ctx, func(ctx context.Context) storage.SeriesSet {
		return s.State().apiClient.QueryRange(ctx, query, r)
	})
}

// LabelValues performs a query for the values of the given label.
func (s *ServerGroup) LabelValues(ctx context.Context, label string, matchers []string, startTime time.Time, endTime time.Time) (model.LabelValues, v1.Warnings, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	v, w, err := s.State().apiClient.LabelValues(ctx, label, matchers, startTime, endTime)
	return v, w, timeoutErr(ctx, err)
}

// LabelNames returns all the unique label names present in the block in sorted order.
func (s *ServerGroup) LabelNames(ctx context.Context, matchers []string, startTime time.Time, endTime time.Time) ([]string, v1.Warnings, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	v, w, err := s.State().apiClient.LabelNames(ctx, matchers, startTime, endTime)
	return v, w, timeoutErr(ctx, err)
}

// Series finds series by label matchers.
func (s *ServerGroup) Series(ctx context.Context, matches []string, startTime, endTime time.Time) ([]model.LabelSet, v1.Warnings, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	v, w, err := s.State().apiClient.Series(ctx, matches, startTime, endTime)
	return v, w, timeoutErr(ctx, err)
}

// Metadata returns metadata about metrics currently scraped by the metric name.
func (s *ServerGroup) Metadata(ctx context.Context, metric, limit string) (map[string][]v1.Metadata, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	v, err := s.State().apiClient.Metadata(ctx, metric, limit)
	return v, timeoutErr(ctx, err)
}

// QueryExemplars performs a query for exemplars by the given query and time range.
func (s *ServerGroup) QueryExemplars(ctx context.Context, query string, startTime, endTime time.Time) ([]v1.ExemplarQueryResult, error) {
	ctx, cancel := s.withTimeout(ctx)
	defer cancel()
	v, err := s.State().apiClient.QueryExemplars(ctx, query, startTime, endTime)
	return v, timeoutErr(ctx, err)
}
