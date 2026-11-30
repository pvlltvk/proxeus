package promclient

import (
	"context"
	"sync/atomic"
)

// contribution records, for one backend of a partial-response fan-out,
// whether its call reached a downstream. A group whose `labels` or
// `label_filter` rule the request out answers empty without asking anyone, so
// its empty answer must not stand in for the groups that could hold the data
// and failed.
type contribution struct {
	asked, skipped atomic.Bool
}

type contributionKey struct{}

func withContribution(ctx context.Context, c *contribution) context.Context {
	return context.WithValue(ctx, contributionKey{}, c)
}

func markAsked(ctx context.Context) {
	if c, ok := ctx.Value(contributionKey{}).(*contribution); ok {
		c.asked.Store(true)
	}
}

func markSkipped(ctx context.Context) {
	if c, ok := ctx.Value(contributionKey{}).(*contribution); ok {
		c.skipped.Store(true)
	}
}

// contributes reports whether the backend's answer speaks for its data. A
// group of several targets contributes as soon as one target was asked, even
// if the others skipped.
func (c *contribution) contributes() bool {
	return c.asked.Load() || !c.skipped.Load()
}
