package main

import (
	"net/http"
	"path"
	"strings"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/pvlltvk/proxeus/pkg/promclient"
	"github.com/pvlltvk/proxeus/pkg/proxystorage"
)

var partialResponses = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "proxeus_partial_responses_total",
	Help: "Number of API requests answered without a server group whose failure was downgraded to a partial_response warning.",
}, []string{"group"})

// withPartialResponse lets query, query_range and the metadata endpoints opt
// out of cross_group_partial_response with partial_response=false (or 0), and
// counts each server group dropped from a request's answer once. It reads the
// parameter with FormValue, like the API handler, which parses the form once
// for both of them. With partial response off in the config it does nothing.
func withPartialResponse(next http.Handler, routePrefix string, ps *proxystorage.ProxyStorage) http.Handler {
	applies := partialResponsePaths(routePrefix)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cfg := ps.Config()
		if cfg == nil || !cfg.CrossGroupPartialResponse || !applies(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}
		v := r.FormValue("partial_response")
		pr := promclient.NewPartialRequest(v == "false" || v == "0", len(cfg.ServerGroups))
		sw := &statusWriter{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(sw, r.WithContext(promclient.WithPartialRequest(r.Context(), pr)))
		// One part of a query can drop a group and another part still fail
		// the whole request: only an answer counts as a partial one.
		if sw.status >= http.StatusMultipleChoices {
			return
		}
		for _, i := range pr.Failed() {
			partialResponses.WithLabelValues(cfg.ServerGroups[i].Name).Inc()
		}
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

// partialResponsePaths matches the endpoints under routePrefix that
// partial_response applies to.
func partialResponsePaths(routePrefix string) func(string) bool {
	api := path.Join(routePrefix, "/api/v1")
	paths := map[string]struct{}{}
	for _, p := range []string{"query", "query_range", "series", "labels", "metadata"} {
		paths[path.Join(api, p)] = struct{}{}
	}
	labelPrefix := path.Join(api, "label") + "/"
	return func(p string) bool {
		if _, ok := paths[p]; ok {
			return true
		}
		return strings.HasPrefix(p, labelPrefix) && strings.HasSuffix(p, "/values")
	}
}
