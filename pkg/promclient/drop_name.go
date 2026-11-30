package promclient

import (
	"github.com/prometheus/prometheus/schema"
	"github.com/prometheus/prometheus/storage"

	"github.com/pvlltvk/proxeus/pkg/promapi"
	"github.com/pvlltvk/proxeus/pkg/promhttputil"
)

// dropNameSeriesSet removes the metric name from every series of ss, as the
// local engine does for the output of a name-dropping function. Like the
// engine it fails when that leaves two series with one labelset; the error has
// the type a backend would report it under so it reaches the caller as the
// query's own failure.
func dropNameSeriesSet(ss storage.SeriesSet) storage.SeriesSet {
	var (
		series []storage.Series
		seen   = map[string]struct{}{}
		buf    []byte
	)
	for ss.Next() {
		s := ss.At()
		lbls := s.Labels().DropReserved(schema.IsMetadataLabel)
		buf = lbls.Bytes(buf)
		if _, dup := seen[string(buf)]; dup {
			return promapi.NewSeriesSet(nil, ss.Warnings(), &promapi.ResponseError{
				Type: string(promhttputil.ErrorExec),
				Msg:  "vector cannot contain metrics with the same labelset",
			})
		}
		seen[string(buf)] = struct{}{}
		series = append(series, &labelMapSeries{Series: s, lbls: lbls})
	}
	return promapi.NewSeriesSet(series, ss.Warnings(), ss.Err())
}
