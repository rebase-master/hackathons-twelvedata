package service

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"strings"
	"sync"
	"time"

	alerts "github.com/rebase-master/hackathons-twelvedata/app/alerts/service"
	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	"github.com/rebase-master/hackathons-twelvedata/app/stream/repository"
)

const evalPrefix = "EVAL:"

type Tick struct {
	Symbol string
	Price  float64
	At     time.Time
	Bucket time.Time
	Live   bool
}

type Service struct {
	store   *database.Store
	index   *rules.Service
	alerts  *alerts.Service
	state   *repository.State
	candles *repository.Candles
	mu      sync.Mutex
	last    map[string]time.Time
	books   map[string]*book
	warm    map[string]bool
}

func New(ctx context.Context, store *database.Store, index *rules.Service, alertsService *alerts.Service, state *repository.State) (*Service, error) {
	last, err := state.All(ctx)
	if err != nil {
		return nil, err
	}
	return &Service{
		store: store, index: index, alerts: alertsService, state: state, candles: repository.NewCandles(store),
		last: last, books: map[string]*book{}, warm: map[string]bool{},
	}, nil
}

func (s *Service) Last(symbol string) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.last[symbol]
}

func (s *Service) Ingest(ctx context.Context, ticks []Tick) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.validate(ticks); err != nil {
		return 0, err
	}
	latest := map[string]time.Time{}
	err := s.store.WriteTx(ctx, func(tx *sql.Tx) error {
		for _, tick := range ticks {
			if err := s.apply(ctx, tx, tick); err != nil {
				return err
			}
			latest[tick.Symbol] = tick.At
		}
		for symbol, at := range latest {
			if err := s.state.Save(ctx, tx, symbol, at); err != nil {
				return err
			}
			if err := s.saveOpen(ctx, tx, symbol); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		for _, tick := range ticks {
			delete(s.books, tick.Symbol)
		}
		return 0, err
	}
	maps.Copy(s.last, latest)
	return len(ticks), nil
}

func (s *Service) validate(ticks []Tick) error {
	seen := map[string]time.Time{}
	for i, tick := range ticks {
		previous, ok := seen[tick.Symbol]
		if !ok {
			previous = s.last[tick.Symbol]
		}
		if tick.At.Before(previous) {
			return &rules.InvalidError{Reason: fmt.Sprintf(
				"ticks[%d]: %s timestamp %s is before the previous tick at %s; send ticks of one symbol in timestamp order",
				i, tick.Symbol, tick.At.UTC().Format(database.TimeLayout), previous.UTC().Format(database.TimeLayout))}
		}
		seen[tick.Symbol] = tick.At
	}
	return nil
}

func (s *Service) apply(ctx context.Context, tx *sql.Tx, tick Tick) error {
	b, err := s.bookFor(ctx, tx, tick.Symbol)
	if err != nil {
		return err
	}
	closed, late := b.add(tick.Price, tick.Bucket, tick.Live)
	if err := s.correct(ctx, tx, tick, b, late); err != nil {
		return err
	}
	if err := s.storeClosed(ctx, tx, tick.Symbol, closed); err != nil {
		return err
	}
	b.feed(closed)
	rs := s.index.Rules(tick.Symbol)
	operands := streamIndicators(rs)
	if err := s.track(ctx, tx, tick.Symbol, b, operands); err != nil {
		return err
	}
	values := b.values(operands, func(interval string) bool { return s.isWarm(tick.Symbol, interval) })
	values["price"] = tick.Price
	return s.alerts.Process(ctx, tx, alerts.Event{Symbol: tick.Symbol, At: tick.At, Values: values}, rs)
}

func (s *Service) correct(ctx context.Context, tx *sql.Tx, tick Tick, b *book, late []frame) error {
	for _, f := range late {
		start := tick.Bucket.UTC().Truncate(f.Span)
		c, found, err := s.candles.ClosedAt(ctx, tx, tick.Symbol, f.Name, start)
		if err != nil {
			return err
		}
		if !found {
			continue
		}
		c.High = max(c.High, tick.Price)
		c.Low = min(c.Low, tick.Price)
		c.Close = tick.Price
		if err := s.candles.SaveClosed(ctx, tx, tick.Symbol, f.Name, c); err != nil {
			return err
		}
		b.forget(f.Name)
	}
	return nil
}

func (s *Service) isWarm(symbol, interval string) bool {
	return strings.HasPrefix(symbol, evalPrefix) || s.warm[warmKey(symbol, interval)]
}

func warmKey(symbol, interval string) string { return symbol + "/" + interval }

func (s *Service) bookFor(ctx context.Context, tx *sql.Tx, symbol string) (*book, error) {
	if b, ok := s.books[symbol]; ok {
		return b, nil
	}
	b := newBook()
	for _, f := range frames {
		open, found, err := s.candles.Open(ctx, tx, symbol, f.Name)
		if err != nil {
			return nil, err
		}
		if found {
			b.open[f.Name] = open
		}
	}
	s.books[symbol] = b
	return b, nil
}

func (s *Service) storeClosed(ctx context.Context, tx *sql.Tx, symbol string, closed []closedCandle) error {
	for _, c := range closed {
		if err := s.candles.SaveClosed(ctx, tx, symbol, c.Interval.Name, c.Candle); err != nil {
			return err
		}
		oldest := c.Candle.Start.Add(-maxClosedCandles * c.Interval.Span)
		if err := s.candles.Prune(ctx, tx, symbol, c.Interval.Name, oldest); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) track(ctx context.Context, tx *sql.Tx, symbol string, b *book, operands []rules.Operand) error {
	for _, op := range operands {
		if _, ok := b.tracked[op.Key]; ok {
			continue
		}
		t, ok := newTracked(op)
		if !ok {
			continue
		}
		history, err := s.candles.Closed(ctx, tx, symbol, t.interval, maxClosedCandles)
		if err != nil {
			return err
		}
		t.replay(history)
		b.tracked[op.Key] = t
	}
	return nil
}

func (s *Service) saveOpen(ctx context.Context, tx *sql.Tx, symbol string) error {
	b, ok := s.books[symbol]
	if !ok {
		return nil
	}
	for _, f := range frames {
		if open, found := b.open[f.Name]; found {
			if err := s.candles.SaveOpen(ctx, tx, symbol, f.Name, open); err != nil {
				return err
			}
		}
	}
	return nil
}

type Pair struct{ Symbol, Interval string }

func (s *Service) ColdPairs() []Pair {
	s.mu.Lock()
	defer s.mu.Unlock()
	var pairs []Pair
	for _, symbol := range s.index.Symbols(rules.ModeStream) {
		if strings.HasPrefix(symbol, evalPrefix) {
			continue
		}
		seen := map[string]bool{}
		for _, op := range streamIndicators(s.index.Rules(symbol)) {
			interval := op.Params["interval"]
			if !seen[interval] && !s.warm[warmKey(symbol, interval)] {
				seen[interval] = true
				pairs = append(pairs, Pair{Symbol: symbol, Interval: interval})
			}
		}
	}
	return pairs
}

func (s *Service) Warm(ctx context.Context, symbol, interval string, bars []Candle) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	span, ok := spanOf(interval)
	if !ok || len(bars) == 0 {
		return nil
	}
	var b *book
	err := s.store.WriteTx(ctx, func(tx *sql.Tx) error {
		var err error
		if b, err = s.bookFor(ctx, tx, symbol); err != nil {
			return err
		}
		open, hasOpen := b.open[interval]
		var newest time.Time
		for _, bar := range bars {
			if hasOpen && !bar.Start.Before(open.Start) {
				continue
			}
			if err := s.candles.SaveClosed(ctx, tx, symbol, interval, bar); err != nil {
				return err
			}
			if bar.Start.After(newest) {
				newest = bar.Start
			}
		}
		return s.candles.Prune(ctx, tx, symbol, interval, newest.Add(-maxClosedCandles*span))
	})
	if err != nil {
		delete(s.books, symbol)
		return err
	}
	for key, t := range b.tracked {
		if t.interval == interval {
			delete(b.tracked, key)
		}
	}
	s.warm[warmKey(symbol, interval)] = true
	return nil
}

func spanOf(interval string) (time.Duration, bool) {
	for _, f := range frames {
		if f.Name == interval {
			return f.Span, true
		}
	}
	return 0, false
}
