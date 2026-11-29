package querybudget

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestRoundTripperBoundsBody(t *testing.T) {
	const bodySize = 1 << 20
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, strings.Repeat("x", bodySize))
	}))
	defer srv.Close()
	client := &http.Client{Transport: RoundTripper(http.DefaultTransport)}

	get := func(t *testing.T, ctx context.Context) ([]byte, error) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		return io.ReadAll(resp.Body)
	}

	t.Run("over budget", func(t *testing.T) {
		// 100 samples allow 100*BytesPerSample bytes, far below the body.
		ctx := NewContext(context.Background(), New(100))
		body, err := get(t, ctx)
		if !Exceeded(err) {
			t.Fatalf("err = %v, want a budget error", err)
		}
		if len(body) >= bodySize {
			t.Errorf("read the whole %d byte body before failing", len(body))
		}
	})

	t.Run("budget is shared between responses", func(t *testing.T) {
		// Each response fits on its own; the second one tips the shared budget.
		ctx := NewContext(context.Background(), New(bodySize/BytesPerSample+1))
		if _, err := get(t, ctx); err != nil {
			t.Fatalf("first response: %v", err)
		}
		if _, err := get(t, ctx); !Exceeded(err) {
			t.Fatalf("second response: err = %v, want a budget error", err)
		}
	})

	t.Run("no budget", func(t *testing.T) {
		body, err := get(t, context.Background())
		if err != nil || len(body) != bodySize {
			t.Fatalf("read %d bytes, err %v; want the whole body", len(body), err)
		}
	})
}
