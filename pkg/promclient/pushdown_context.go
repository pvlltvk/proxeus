package promclient

import "context"

// aggregatePushdownKey marks a context as carrying a pushed-down aggregation
// query (e.g. `sum(up)` sent verbatim to each server_group by the
// proxystorage NodeReplacer).
type aggregatePushdownKey struct{}

// WithAggregatePushdown marks ctx as a pushed-down aggregation fan-out. Each
// backend's result is a per-group aggregate PARTIAL that the promql engine
// re-combines upstream — partials from different groups are never duplicates
// of each other, so cross-group dedup must not collapse them (the aggregation
// may have removed exactly the labels dedup uses to tell series apart,
// e.g. bare `sum(up)` reduces every group's partial to the same empty
// labelset modulo external labels).
func WithAggregatePushdown(ctx context.Context) context.Context {
	return context.WithValue(ctx, aggregatePushdownKey{}, true)
}

// IsAggregatePushdown reports whether ctx was marked by WithAggregatePushdown.
func IsAggregatePushdown(ctx context.Context) bool {
	v, _ := ctx.Value(aggregatePushdownKey{}).(bool)
	return v
}

// dropNameKey marks a context as carrying a pushed-down call whose result the
// local engine would return without a metric name.
type dropNameKey struct{}

// WithDropName marks ctx as fanning out a pushed-down subtree that drops the
// metric name locally. VictoriaMetrics keeps __name__ on such results where
// Prometheus and Thanos drop it, so MultiAPI strips it from every backend's
// result before merging, which makes the backends' answers (and cross-group
// dedup) agree.
func WithDropName(ctx context.Context) context.Context {
	return context.WithValue(ctx, dropNameKey{}, true)
}

func isDropName(ctx context.Context) bool {
	v, _ := ctx.Value(dropNameKey{}).(bool)
	return v
}

// withoutDropName clears the marker for the backends of a fan-out: the
// outermost MultiAPI strips once, and a nested one (a server group's HA
// members) would only repeat it on its own result.
func withoutDropName(ctx context.Context) context.Context {
	if !isDropName(ctx) {
		return ctx
	}
	return context.WithValue(ctx, dropNameKey{}, false)
}
