package service

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"sync"
	"time"

	alerts "github.com/rebase-master/hackathons-twelvedata/app/alerts/service"
	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	"github.com/rebase-master/hackathons-twelvedata/app/stream/repository"
)

type Tick struct {
	Symbol string
	Price  float64
	At     time.Time
	Bucket time.Time
}

type Service struct {
	store  *database.Store
	index  *rules.Service
	alerts *alerts.Service
	state  *repository.State
	mu     sync.Mutex
	last   map[string]time.Time
}

func New(ctx context.Context, store *database.Store, index *rules.Service, alertsService *alerts.Service, state *repository.State) (*Service, error) {
	last, err := state.All(ctx)
	if err != nil {
		return nil, err
	}
	return &Service{store: store, index: index, alerts: alertsService, state: state, last: last}, nil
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
			event := alerts.Event{Symbol: tick.Symbol, At: tick.At, Values: rules.Values{"price": tick.Price}}
			if err := s.alerts.Process(ctx, tx, event, s.index.Rules(tick.Symbol)); err != nil {
				return err
			}
			latest[tick.Symbol] = tick.At
		}
		for symbol, at := range latest {
			if err := s.state.Save(ctx, tx, symbol, at); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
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
