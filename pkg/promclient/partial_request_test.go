package promclient

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
)

func (s *contribStub) Metadata(context.Context, string, string) (map[string][]v1.Metadata, error) {
	if s.err != nil {
		return nil, s.err
	}
	return map[string][]v1.Metadata{"up": {{Type: "gauge"}}}, nil
}

func TestPartialRequest_StrictFailsWhereLenientAnswers(t *testing.T) {
	calls := map[string]func(context.Context, *MultiAPI) error{
		"Query": func(ctx context.Context, m *MultiAPI) error {
			return drainOutcome(m.Query(ctx, "up", time.Unix(100, 0))).err
		},
		"Metadata": func(ctx context.Context, m *MultiAPI) error {
			_, err := m.Metadata(ctx, "", "")
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			m := contribMulti(t,
				withGroupLabel(&contribStub{err: errors.New("thanos down")}, "thanos"),
				withGroupLabel(&contribStub{}, "vm"),
			)

			lenient := NewPartialRequest(false, 2)
			if err := call(WithPartialRequest(context.Background(), lenient), m); err != nil {
				t.Fatalf("lenient: %v, want a partial answer", err)
			}
			if got := lenient.Failed(); !slices.Equal(got, []int{0}) {
				t.Fatalf("lenient: failed groups %v, want [0]", got)
			}

			strict := NewPartialRequest(true, 2)
			if err := call(WithPartialRequest(context.Background(), strict), m); err == nil {
				t.Fatal("strict: got an answer, want an error")
			}
			if got := strict.Failed(); len(got) != 0 {
				t.Fatalf("strict: failed groups %v, want none: nothing was dropped from an answer", got)
			}
		})
	}
}

func TestPartialRequest_FailedFanOutDropsNothing(t *testing.T) {
	m := contribMulti(t,
		withGroupLabel(&contribStub{err: errors.New("thanos down")}, "thanos"),
		withGroupLabel(&contribStub{}, "vm"),
	)
	pr := NewPartialRequest(false, 2)
	if o := drainOutcome(m.Query(WithPartialRequest(context.Background(), pr), `up{backend="thanos"}`, time.Unix(100, 0))); o.err == nil {
		t.Fatal("got an answer, want an error: only the failed group could hold the data")
	}
	if got := pr.Failed(); len(got) != 0 {
		t.Fatalf("failed groups %v, want none", got)
	}
}

func TestPartialRequest_StrictDoesNotEnablePartial(t *testing.T) {
	backends := []CrossGroupBackend{
		{API: withGroupLabel(&contribStub{err: errors.New("thanos down")}, "thanos"), Name: "a"},
		{API: withGroupLabel(&contribStub{}, "vm"), Name: "b"},
	}
	m := newCrossGroupForTest(t, backends, CrossGroupOpts{PartialResponse: false})
	pr := NewPartialRequest(false, 2)
	if o := drainOutcome(m.Query(WithPartialRequest(context.Background(), pr), "up", time.Unix(100, 0))); o.err == nil {
		t.Fatal("a request without the opt-out got a partial answer from a fan-out with partial response off")
	}
}
