package main

import (
	"net/http"

	"github.com/pvlltvk/proxeus/pkg/querybudget"
)

// backendSampleLimit resolves --query.max-backend-samples: 0 follows
// --query.max-samples, a negative value turns the limit off. A result of 0
// means no limit.
func backendSampleLimit(backendSamples, querySamples int) int {
	switch {
	case backendSamples < 0:
		return 0
	case backendSamples == 0 && querySamples > 0:
		return querySamples
	default:
		return backendSamples
	}
}

// withQueryBudget gives every request its own sample budget for what the
// server groups return to it. Queries from the MCP endpoint come through the
// same handler, so they are covered too. A limit of 0 leaves requests alone.
func withQueryBudget(next http.Handler, limit int) http.Handler {
	if limit <= 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		budget := querybudget.New(int64(limit))
		next.ServeHTTP(w, r.WithContext(querybudget.NewContext(r.Context(), budget)))
	})
}
