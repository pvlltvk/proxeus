package promclient

import (
	"context"
	"reflect"
	"testing"
	"time"

	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"

	"github.com/pvlltvk/proxeus/pkg/promhttputil"
	"github.com/pvlltvk/proxeus/pkg/querystats"
)

func dedupStatsCPU(group string, vals ...model.SamplePair) *model.SampleStream {
	return &model.SampleStream{
		Metric: model.Metric{"__name__": "cpu", "instance": "x", "server_group": model.LabelValue(group)},
		Values: vals,
	}
}

func dedupStatsAPI(streams ...*model.SampleStream) *stubAPI {
	return &stubAPI{
		queryRange: func(_ string, _ v1.Range) model.Value {
			mat := make(model.Matrix, len(streams))
			copy(mat, streams)
			return mat
		},
	}
}

func dedupStatsMulti(t *testing.T, opts CrossGroupOpts, apis ...*stubAPI) (*MultiAPI, *querystats.Recorder) {
	t.Helper()
	backends := make([]CrossGroupBackend, len(apis))
	groups := make([]querystats.Group, len(apis))
	for i, a := range apis {
		name := "g" + string(rune('0'+i))
		backends[i] = CrossGroupBackend{API: a, Name: name, Labels: model.LabelSet{"server_group": model.LabelValue(name)}}
		groups[i] = querystats.Group{Name: name, Ordinal: i}
	}
	return newCrossGroupForTest(t, backends, opts), querystats.NewRecorder(groups)
}

func dedupStatsRange(t *testing.T, ctx context.Context, m *MultiAPI) model.Matrix {
	t.Helper()
	r := v1.Range{Start: time.Unix(0, 0), End: time.Unix(10, 0), Step: time.Second}
	ss := m.QueryRange(ctx, "cpu", r)
	mat, err := SeriesSetToMatrix(ss)
	if err != nil {
		t.Fatalf("QueryRange: %v", err)
	}
	return mat
}

func TestCrossGroupDedupStats_TwoGroupsRecordsWinAndDrop(t *testing.T) {
	m, rec := dedupStatsMulti(t, CrossGroupOpts{},
		dedupStatsAPI(dedupStatsCPU("g0", model.SamplePair{Timestamp: 1000, Value: 1})),
		dedupStatsAPI(dedupStatsCPU("g1", model.SamplePair{Timestamp: 1000, Value: 2})),
	)

	dedupStatsRange(t, querystats.NewContext(context.Background(), rec), m)

	g := rec.Stats().Groups
	if g[0].Dedup.SeriesWon != 1 || g[0].Dedup.SeriesDropped != 0 {
		t.Fatalf("winner dedup = %+v, want SeriesWon=1 SeriesDropped=0", g[0].Dedup)
	}
	if g[1].Dedup.SeriesWon != 0 || g[1].Dedup.SeriesDropped != 1 {
		t.Fatalf("loser dedup = %+v, want SeriesWon=0 SeriesDropped=1", g[1].Dedup)
	}
	want := []querystats.DroppedTo{{Ordinal: 0, Name: "g0", Series: 1}}
	if !reflect.DeepEqual(g[1].Dedup.DroppedTo, want) {
		t.Fatalf("loser DroppedTo = %+v, want %+v", g[1].Dedup.DroppedTo, want)
	}
}

func TestCrossGroupDedupStats_ThreeGroupsWinnerCountedOncePerBucket(t *testing.T) {
	m, rec := dedupStatsMulti(t, CrossGroupOpts{},
		dedupStatsAPI(dedupStatsCPU("g0", model.SamplePair{Timestamp: 1000, Value: 1})),
		dedupStatsAPI(dedupStatsCPU("g1", model.SamplePair{Timestamp: 1000, Value: 2})),
		dedupStatsAPI(dedupStatsCPU("g2", model.SamplePair{Timestamp: 1000, Value: 3})),
	)

	dedupStatsRange(t, querystats.NewContext(context.Background(), rec), m)

	g := rec.Stats().Groups
	if g[0].Dedup.SeriesWon != 1 {
		t.Fatalf("winner SeriesWon = %d, want 1 (once per bucket, not per loser)", g[0].Dedup.SeriesWon)
	}
	want := []querystats.DroppedTo{{Ordinal: 0, Name: "g0", Series: 1}}
	for _, i := range []int{1, 2} {
		if g[i].Dedup.SeriesDropped != 1 {
			t.Fatalf("g%d SeriesDropped = %d, want 1", i, g[i].Dedup.SeriesDropped)
		}
		if g[i].Dedup.SeriesWon != 0 {
			t.Fatalf("g%d SeriesWon = %d, want 0", i, g[i].Dedup.SeriesWon)
		}
		if !reflect.DeepEqual(g[i].Dedup.DroppedTo, want) {
			t.Fatalf("g%d DroppedTo = %+v, want %+v", i, g[i].Dedup.DroppedTo, want)
		}
	}
}

// With Gap=100ms the fill margin is gap/4=25ms. The winner has samples at 0,
// 50 and 400, 450, leaving a gap between 50 and 400. Filler g1 supplies 100 and
// 150 (k1=2). Its next sample would be at least gap after 150, so the rest
// of the gap falls through to g2, which supplies 200, 250, 300 (k2=3). All
// stay clear of the 25ms margins around 150 and 400.
func TestCrossGroupDedupStats_GapFillRecordsSamplesPerFiller(t *testing.T) {
	sp := func(ts int64) model.SamplePair {
		return model.SamplePair{Timestamp: model.Time(ts), Value: model.SampleValue(ts)}
	}
	m, rec := dedupStatsMulti(t, CrossGroupOpts{FillGaps: true, Gap: 100},
		dedupStatsAPI(dedupStatsCPU("g0", sp(0), sp(50), sp(400), sp(450))),
		dedupStatsAPI(dedupStatsCPU("g1", sp(100), sp(150))),
		dedupStatsAPI(dedupStatsCPU("g2", sp(200), sp(250), sp(300))),
	)

	mat := dedupStatsRange(t, querystats.NewContext(context.Background(), rec), m)

	if len(mat) != 1 || len(mat[0].Values) != 9 {
		t.Fatalf("merged = %v, want one series with 9 samples", mat)
	}
	g := rec.Stats().Groups
	if g[0].Dedup.SamplesFilled != 0 {
		t.Fatalf("winner SamplesFilled = %d, want 0", g[0].Dedup.SamplesFilled)
	}
	if g[1].Dedup.SamplesFilled != 2 {
		t.Fatalf("g1 SamplesFilled = %d, want 2", g[1].Dedup.SamplesFilled)
	}
	if g[2].Dedup.SamplesFilled != 3 {
		t.Fatalf("g2 SamplesFilled = %d, want 3", g[2].Dedup.SamplesFilled)
	}
}

func TestCrossGroupDedupStats_AggregatePushdownRecordsNothing(t *testing.T) {
	m, rec := dedupStatsMulti(t, CrossGroupOpts{},
		dedupStatsAPI(dedupStatsCPU("g0", model.SamplePair{Timestamp: 1000, Value: 1})),
		dedupStatsAPI(dedupStatsCPU("g1", model.SamplePair{Timestamp: 1000, Value: 2})),
		dedupStatsAPI(dedupStatsCPU("g2", model.SamplePair{Timestamp: 1000, Value: 3})),
	)

	ctx := WithAggregatePushdown(querystats.NewContext(context.Background(), rec))
	dedupStatsRange(t, ctx, m)

	for _, g := range rec.Stats().Groups {
		d := g.Dedup
		if d.SeriesWon != 0 || d.SeriesDropped != 0 || d.SamplesFilled != 0 || len(d.DroppedTo) != 0 {
			t.Fatalf("group %d dedup = %+v, want all zero for a pushed aggregation", g.Ordinal, d)
		}
	}
}

func TestCrossGroupDedupStats_NoRecorderLeavesResultUnchanged(t *testing.T) {
	sp := func(ts int64) model.SamplePair {
		return model.SamplePair{Timestamp: model.Time(ts), Value: model.SampleValue(ts)}
	}
	build := func() (*MultiAPI, *querystats.Recorder) {
		return dedupStatsMulti(t, CrossGroupOpts{FillGaps: true, Gap: 100},
			dedupStatsAPI(dedupStatsCPU("g0", sp(0), sp(50), sp(400), sp(450))),
			dedupStatsAPI(dedupStatsCPU("g1", sp(100), sp(150))),
			dedupStatsAPI(dedupStatsCPU("g2", sp(200), sp(250), sp(300))),
		)
	}

	plainM, _ := build()
	plain := dedupStatsRange(t, context.Background(), plainM)
	recM, rec := build()
	recorded := dedupStatsRange(t, querystats.NewContext(context.Background(), rec), recM)

	if !reflect.DeepEqual(plain, recorded) {
		t.Fatalf("result differs with a recorder:\nwithout: %v\nwith:    %v", plain, recorded)
	}
	if rec.Stats().Groups[0].Dedup.SeriesWon != 1 {
		t.Fatalf("recorder saw SeriesWon=%d, want 1", rec.Stats().Groups[0].Dedup.SeriesWon)
	}
}

func TestCrossGroupDedupStats_SameGroupCollapseRecordsNothing(t *testing.T) {
	rec := querystats.NewRecorder([]querystats.Group{{Name: "g0", Ordinal: 0}, {Name: "g1", Ordinal: 1}})
	sets := []ordinalSeriesSet{
		setOf(0,
			series(oneFloat(0, 1), "__name__", "cpu", "replica", "a"),
			series(oneFloat(0, 2), "__name__", "cpu", "replica", "b"),
		),
		setOf(1, series(oneFloat(0, 3), "__name__", "mem")),
	}

	ss := dedupSeriesSetsFillGaps(sets, []string{"replica"}, dedupGapOpts{rec: rec}, &promhttputil.DedupStats{})
	for ss.Next() {
	}

	for _, g := range rec.Stats().Groups {
		d := g.Dedup
		if d.SeriesWon != 0 || d.SeriesDropped != 0 || d.SamplesFilled != 0 || len(d.DroppedTo) != 0 {
			t.Fatalf("group %d dedup = %+v, want all zero for a same-group collapse", g.Ordinal, d)
		}
	}
}
