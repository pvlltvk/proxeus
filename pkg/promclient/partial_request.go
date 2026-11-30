package promclient

import (
	"context"
	"sync/atomic"
)

// PartialRequest is one API request's say over cross-group partial response:
// whether it opted out of it, and which server groups were dropped from its
// answer with a warning.
type PartialRequest struct {
	strict bool
	failed []atomic.Bool
}

// NewPartialRequest returns the state of one request over `groups` server
// groups. strict makes the request fail where partial response would have
// answered without a group.
func NewPartialRequest(strict bool, groups int) *PartialRequest {
	return &PartialRequest{strict: strict, failed: make([]atomic.Bool, groups)}
}

type partialRequestKey struct{}

// WithPartialRequest returns ctx carrying p to the cross-group fan-out.
func WithPartialRequest(ctx context.Context, p *PartialRequest) context.Context {
	return context.WithValue(ctx, partialRequestKey{}, p)
}

func partialRequestFrom(ctx context.Context) *PartialRequest {
	p, _ := ctx.Value(partialRequestKey{}).(*PartialRequest)
	return p
}

func (p *PartialRequest) isStrict() bool { return p != nil && p.strict }

func (p *PartialRequest) recordFailed(ordinal int) {
	if p != nil && ordinal < len(p.failed) {
		p.failed[ordinal].Store(true)
	}
}

// Failed returns the ordinals of the server groups dropped from the answer,
// each once however many of the request's backend calls it failed.
func (p *PartialRequest) Failed() []int {
	var out []int
	for i := range p.failed {
		if p.failed[i].Load() {
			out = append(out, i)
		}
	}
	return out
}
