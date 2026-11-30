package servergroup

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/prometheus/prometheus/storage"
)

// groupTimeoutError is the cause of a call's context when the group timeout,
// not the caller, ended it.
type groupTimeoutError struct{ timeout time.Duration }

func (e groupTimeoutError) Error() string {
	return fmt.Sprintf("group timeout %s exceeded", e.timeout)
}

// withTimeout bounds one call to the group's backends, headers and body, by
// the group timeout. A zero timeout leaves only the caller's deadline.
func (s *ServerGroup) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if s.Cfg.Timeout <= 0 {
		return ctx, func() {}
	}
	return context.WithTimeoutCause(ctx, s.Cfg.Timeout, groupTimeoutError{s.Cfg.Timeout})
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

func (s *ServerGroup) seriesSetWithTimeout(ctx context.Context, call func(context.Context) storage.SeriesSet) storage.SeriesSet {
	if s.Cfg.Timeout <= 0 {
		return call(ctx)
	}
	ctx, cancel := s.withTimeout(ctx)
	return &deadlineSeriesSet{SeriesSet: call(ctx), ctx: ctx, cancel: cancel}
}
