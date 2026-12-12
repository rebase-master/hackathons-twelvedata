package worker

import (
	"context"
	"log/slog"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	marketdata "github.com/rebase-master/hackathons-twelvedata/app/marketdata/service"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	stream "github.com/rebase-master/hackathons-twelvedata/app/stream/service"
)

const (
	warmupBars  = 2000
	retryAfter  = 60 * time.Second
	barLayout   = "2006-01-02 15:04:05"
	seriesTable = "time_series"
)

type Warmup struct {
	client *marketdata.Client
	ingest *stream.Service
	logger *slog.Logger
	wake   chan struct{}
}

func NewWarmup(client *marketdata.Client, ingest *stream.Service, index *rules.Service, logger *slog.Logger) *Warmup {
	w := &Warmup{client: client, ingest: ingest, logger: logger, wake: make(chan struct{}, 1)}
	index.OnChange(func() {
		select {
		case w.wake <- struct{}{}:
		default:
		}
	})
	return w
}

func (w *Warmup) Run(ctx context.Context) {
	for {
		var retry <-chan time.Time
		if failed := w.Sweep(ctx); failed {
			retry = time.After(retryAfter)
		}
		select {
		case <-ctx.Done():
			return
		case <-w.wake:
		case <-retry:
		}
	}
}

func (w *Warmup) Sweep(ctx context.Context) bool {
	var failed atomic.Bool
	var wg sync.WaitGroup
	for _, pair := range w.ingest.ColdPairs() {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := w.warm(ctx, pair); err != nil {
				failed.Store(true)
				w.logger.Warn("warm-up failed", "symbol", pair.Symbol, "interval", pair.Interval, "error", err)
			}
		}()
	}
	wg.Wait()
	return failed.Load()
}

func (w *Warmup) warm(ctx context.Context, pair stream.Pair) error {
	params := url.Values{"interval": {pair.Interval}, "outputsize": {strconv.Itoa(warmupBars)}}
	series, err := w.client.Series(ctx, seriesTable, pair.Symbol, params)
	if err != nil {
		return err
	}
	bars := make([]stream.Candle, 0, len(series.Rows))
	for _, row := range series.Rows {
		start, err := time.ParseInLocation(barLayout, row.Date, time.UTC)
		if err != nil {
			continue
		}
		bars = append(bars, stream.Candle{
			Start: start, Open: row.Values.Value("open"), High: row.Values.Value("high"), Low: row.Values.Value("low"), Close: row.Values.Value("close"),
		})
	}
	if err := w.ingest.Warm(ctx, pair.Symbol, pair.Interval, bars); err != nil {
		return err
	}
	w.logger.Info("warmed", "symbol", pair.Symbol, "interval", pair.Interval, "bars", len(bars))
	return nil
}
