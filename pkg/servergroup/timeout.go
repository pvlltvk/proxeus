package servergroup

import (
	"context"
	"errors"
	"fmt"
	"time"

	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"

	"github.com/pvlltvk/proxeus/pkg/promclient"
)

// groupTimeoutError is the cause of a call's context when the group timeout,
// not the caller, ended it.
type groupTimeoutError struct{ timeout time.Duration }

func (e groupTimeoutError) Error() string {
	return fmt.Sprintf("group timeout %s exceeded", e.timeout)
}

// timeoutAPI bounds every call to one target, headers and body, by the group
// timeout. It sits on each target rather than on the group so a hung HA
// replica fails on its own and the group still answers from the others, and
// so label_filter syncs, which call the target directly, are bounded too.
type timeoutAPI struct {
	promclient.API
	timeout time.Duration
}

func newTimeoutAPI(api promclient.API, timeout time.Duration) promclient.API {
	if timeout <= 0 {
		return api
	}
	return &timeoutAPI{API: api, timeout: timeout}
}

func (t *timeoutAPI) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeoutCause(ctx, t.timeout, groupTimeoutError{t.timeout})
}

// timeoutErr names the group timeout in err when it is what ended the call, so
// a partial-response warning says why the group was dropped. The wrapped error
// still matches context.DeadlineExceeded.
func timeoutErr(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	var gt groupTimeoutError
	if errors.As(context.Cause(ctx), &gt) {
		return fmt.Errorf("%w: %w", gt, err)
	}
	return err
}

// deadlineSeriesSet keeps the call's context alive until the set is drained:
// a remote-read set may still be streaming its body after the call returned.
type deadlineSeriesSet struct {
	storage.SeriesSet
	ctx    context.Context
	cancel context.CancelFunc
}

func (d *deadlineSeriesSet) Next() bool {
	if d.SeriesSet.Next() {
		return true
	}
	d.cancel()
	return false
}

func (d *deadlineSeriesSet) Err() error { return timeoutErr(d.ctx, d.SeriesSet.Err()) }

func (t *timeoutAPI) seriesSet(ctx context.Context, call func(context.Context) storage.SeriesSet) storage.SeriesSet {
	ctx, cancel := t.withTimeout(ctx)
	return &deadlineSeriesSet{SeriesSet: call(ctx), ctx: ctx, cancel: cancel}
}

func (t *timeoutAPI) GetValue(ctx context.Context, start, end time.Time, matchers []*labels.Matcher) storage.SeriesSet {
	return t.seriesSet(ctx, func(ctx context.Context) storage.SeriesSet {
		return t.API.GetValue(ctx, start, end, matchers)
	})
}

func (t *timeoutAPI) Query(ctx context.Context, query string, ts time.Time) storage.SeriesSet {
	return t.seriesSet(ctx, func(ctx context.Context) storage.SeriesSet {
		return t.API.Query(ctx, query, ts)
	})
}

func (t *timeoutAPI) QueryRange(ctx context.Context, query string, r v1.Range) storage.SeriesSet {
	return t.seriesSet(ctx, func(ctx context.Context) storage.SeriesSet {
		return t.API.QueryRange(ctx, query, r)
	})
}

func (t *timeoutAPI) LabelValues(ctx context.Context, label string, matchers []string, startTime time.Time, endTime time.Time) (model.LabelValues, v1.Warnings, error) {
	ctx, cancel := t.withTimeout(ctx)
	defer cancel()
	v, w, err := t.API.LabelValues(ctx, label, matchers, startTime, endTime)
	return v, w, timeoutErr(ctx, err)
}

func (t *timeoutAPI) LabelNames(ctx context.Context, matchers []string, startTime time.Time, endTime time.Time) ([]string, v1.Warnings, error) {
	ctx, cancel := t.withTimeout(ctx)
	defer cancel()
	v, w, err := t.API.LabelNames(ctx, matchers, startTime, endTime)
	return v, w, timeoutErr(ctx, err)
}

func (t *timeoutAPI) Series(ctx context.Context, matches []string, startTime, endTime time.Time) ([]model.LabelSet, v1.Warnings, error) {
	ctx, cancel := t.withTimeout(ctx)
	defer cancel()
	v, w, err := t.API.Series(ctx, matches, startTime, endTime)
	return v, w, timeoutErr(ctx, err)
}

func (t *timeoutAPI) Metadata(ctx context.Context, metric, limit string) (map[string][]v1.Metadata, error) {
	ctx, cancel := t.withTimeout(ctx)
	defer cancel()
	v, err := t.API.Metadata(ctx, metric, limit)
	return v, timeoutErr(ctx, err)
}

func (t *timeoutAPI) QueryExemplars(ctx context.Context, query string, startTime, endTime time.Time) ([]v1.ExemplarQueryResult, error) {
	ctx, cancel := t.withTimeout(ctx)
	defer cancel()
	v, err := t.API.QueryExemplars(ctx, query, startTime, endTime)
	return v, timeoutErr(ctx, err)
}
