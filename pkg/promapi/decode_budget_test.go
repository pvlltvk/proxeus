package promapi

import (
	"fmt"
	"strings"
	"testing"

	"github.com/pvlltvk/proxeus/pkg/querybudget"
)

func budgetMatrixBody(series, samples int) string {
	var sb strings.Builder
	sb.WriteString(`{"status":"success","data":{"resultType":"matrix","result":[`)
	for s := 0; s < series; s++ {
		if s > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, `{"metric":{"__name__":"m","i":"%d"},"values":[`, s)
		for i := 0; i < samples; i++ {
			if i > 0 {
				sb.WriteString(",")
			}
			fmt.Fprintf(&sb, `[%d,"1"]`, 1700000000+i)
		}
		sb.WriteString("]}")
	}
	sb.WriteString("]}}")
	return sb.String()
}

func budgetVectorBody(series int) string {
	var sb strings.Builder
	sb.WriteString(`{"status":"success","data":{"resultType":"vector","result":[`)
	for s := 0; s < series; s++ {
		if s > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, `{"metric":{"i":"%d"},"value":[1700000000,"1"]}`, s)
	}
	sb.WriteString("]}}")
	return sb.String()
}

// The decode must stop at the sample that breaks the budget, not count the
// whole response afterwards.
func TestDecodeSeriesSetBudget(t *testing.T) {
	cases := []struct {
		name  string
		body  string
		limit int64
		want  bool
	}{
		{"matrix over", budgetMatrixBody(10, 100), 25, true},
		{"matrix at limit", budgetMatrixBody(2, 10), 20, false},
		{"vector over", budgetVectorBody(1000), 7, true},
		{"vector at limit", budgetVectorBody(7), 7, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := querybudget.New(tc.limit)
			ss := DecodeSeriesSet([]byte(tc.body), b)
			if got := querybudget.Exceeded(ss.Err()); got != tc.want {
				t.Fatalf("Exceeded(%v) = %v, want %v", ss.Err(), got, tc.want)
			}
			if tc.want {
				if got := b.Samples(); got != tc.limit+1 {
					t.Errorf("decoded %d samples before stopping, want %d", got, tc.limit+1)
				}
				if ss.Next() {
					t.Error("a failed decode returned series")
				}
			}
		})
	}
}

func TestDecodeSeriesSetBudgetCountsHistograms(t *testing.T) {
	h := `[100.000,{"count":"1","sum":"2","buckets":[[1,"0","1","1"]]}]`
	body := `{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"__name__":"h"},"histograms":[` + h + `,` + h + `,` + h + `,` + h + `]}]}}`
	b := querybudget.New(2)

	ss := DecodeSeriesSet([]byte(body), b)

	if !querybudget.Exceeded(ss.Err()) {
		t.Fatalf("err = %v, want a budget error", ss.Err())
	}
}
