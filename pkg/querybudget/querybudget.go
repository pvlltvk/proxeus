// Package querybudget bounds what one query may decode from its backends. A
// Budget lives in the request context and is shared by every backend response
// the query triggers; the decoders charge it as they read, so a breach aborts
// the decode instead of being noticed after the memory is spent.
package querybudget

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
)

// BytesPerSample converts the sample budget into a cap on response body
// bytes. The JSON API holds the whole body in memory before decoding it, so
// counting samples alone would not bound peak memory. A JSON matrix sample is
// about 30 bytes; the rest is headroom for label sets.
const BytesPerSample = 64

// ErrExceeded is wrapped by every error a Budget returns.
var ErrExceeded = errors.New("query processing would load too many samples into memory from backends")

// Budget is the sample and body-byte allowance of one query. It is safe for
// concurrent use.
type Budget struct {
	maxSamples int64
	samples    atomic.Int64
	bytes      atomic.Int64
}

// New returns a Budget allowing maxSamples decoded samples. maxSamples must be
// positive.
func New(maxSamples int64) *Budget {
	return &Budget{maxSamples: maxSamples}
}

// AddSamples charges n decoded samples and returns an error once the budget is
// used up. A nil Budget has no limit.
func (b *Budget) AddSamples(n int) error {
	if b == nil {
		return nil
	}
	if b.samples.Add(int64(n)) > b.maxSamples {
		return fmt.Errorf("%w: more than %d samples were returned by the backends of this query (--query.max-backend-samples)", ErrExceeded, b.maxSamples)
	}
	return nil
}

// Samples returns how many samples have been charged so far.
func (b *Budget) Samples() int64 {
	return b.samples.Load()
}

func (b *Budget) addBytes(n int) error {
	if b.bytes.Add(int64(n)) > b.maxSamples*BytesPerSample {
		return fmt.Errorf("%w: backend responses of this query are larger than %d bytes, %d samples of %d bytes (--query.max-backend-samples)", ErrExceeded, b.maxSamples*BytesPerSample, b.maxSamples, BytesPerSample)
	}
	return nil
}

// Exceeded reports whether err comes from a Budget.
func Exceeded(err error) bool {
	return errors.Is(err, ErrExceeded)
}

type budgetKey struct{}

// NewContext returns ctx carrying b.
func NewContext(ctx context.Context, b *Budget) context.Context {
	return context.WithValue(ctx, budgetKey{}, b)
}

// FromContext returns the Budget in ctx, or nil.
func FromContext(ctx context.Context) *Budget {
	b, _ := ctx.Value(budgetKey{}).(*Budget)
	return b
}

// RoundTripper charges the body of every response to the Budget in the
// request's context, so reading an oversized body fails part-way through.
// Requests without a Budget pass through untouched.
func RoundTripper(next http.RoundTripper) http.RoundTripper {
	return roundTripper{next}
}

type roundTripper struct {
	next http.RoundTripper
}

func (rt roundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := rt.next.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if b := FromContext(req.Context()); b != nil {
		resp.Body = &budgetBody{ReadCloser: resp.Body, b: b}
	}
	return resp, nil
}

type budgetBody struct {
	io.ReadCloser
	b *Budget
}

func (r *budgetBody) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	if berr := r.b.addBytes(n); berr != nil {
		return n, berr
	}
	return n, err
}
