package worker

import (
	"context"
	"database/sql"
	"log/slog"
	"time"

	alertsrepository "github.com/rebase-master/hackathons-twelvedata/app/alerts/repository"
	alerts "github.com/rebase-master/hackathons-twelvedata/app/alerts/service"
	daily "github.com/rebase-master/hackathons-twelvedata/app/daily/service"
	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	marketdata "github.com/rebase-master/hackathons-twelvedata/app/marketdata/service"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
)

const (
	sweepEvery  = 10 * time.Minute
	maxCatchUp  = 5
	maxParallel = 16384
	dateLayout  = "2006-01-02"
)

type Worker struct {
	store  *database.Store
	index  *rules.Service
	days   *daily.Service
	alerts *alerts.Service
	state  *alertsrepository.Alerts
	logger *slog.Logger
	wake   chan struct{}
}

func New(store *database.Store, index *rules.Service, days *daily.Service, alertsService *alerts.Service, state *alertsrepository.Alerts, logger *slog.Logger) *Worker {
	w := &Worker{
		store: store, index: index, days: days, alerts: alertsService, state: state, logger: logger,
		wake: make(chan struct{}, 1),
	}
	index.OnChange(w.notify)
	return w
}

func (w *Worker) Run(ctx context.Context) {
	ticker := time.NewTicker(sweepEvery)
	defer ticker.Stop()
	for {
		w.Sweep(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-w.wake:
		}
	}
}

func (w *Worker) Sweep(ctx context.Context) {
	ctx = marketdata.Background(ctx)
	symbols := w.index.Symbols(rules.ModeDaily)
	_ = daily.Each(ctx, maxParallel, len(symbols), func(ctx context.Context, i int) error {
		if err := w.symbol(ctx, symbols[i]); err != nil {
			w.logger.Error("daily evaluation failed", "symbol", symbols[i], "error", err)
		}
		return nil
	})
}

func (w *Worker) notify() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *Worker) symbol(ctx context.Context, symbol string) error {
	var dailyRules []rules.Rule
	for _, rule := range w.index.Rules(symbol) {
		if rule.Mode == rules.ModeDaily {
			dailyRules = append(dailyRules, rule)
		}
	}
	history := make([][]daily.Day, len(dailyRules))
	err := daily.Each(ctx, maxParallel, len(dailyRules), func(ctx context.Context, i int) error {
		var err error
		history[i], err = w.days.Days(ctx, symbol, dailyRules[i].Condition)
		return err
	})
	if err != nil {
		return err
	}
	return w.store.WriteTx(ctx, func(tx *sql.Tx) error {
		for i, rule := range dailyRules {
			if err := w.evaluate(ctx, tx, rule, symbol, history[i]); err != nil {
				return err
			}
		}
		return nil
	})
}

func (w *Worker) evaluate(ctx context.Context, tx *sql.Tx, rule rules.Rule, symbol string, history []daily.Day) error {
	stored, found, err := w.state.State(ctx, tx, rule.RuleID, symbol)
	if err != nil {
		return err
	}
	for _, event := range pending(symbol, history, stored, found) {
		if err := w.alerts.Process(ctx, tx, event, []rules.Rule{rule}); err != nil {
			return err
		}
	}
	return nil
}

func pending(symbol string, history []daily.Day, stored alertsrepository.State, found bool) []alerts.Event {
	first := len(history) - 1
	if found {
		evaluated := stored.LastAt.UTC().Format(dateLayout)
		first = len(history)
		for first > 0 && history[first-1].Date > evaluated {
			first--
		}
		first = max(first, len(history)-maxCatchUp)
	}
	var events []alerts.Event
	for i := max(first, 0); i < len(history); i++ {
		at, err := time.Parse(dateLayout, history[i].Date)
		if err != nil {
			continue
		}
		event := alerts.Event{Symbol: symbol, At: at, Daily: true, Values: history[i].Values}
		if i > 0 {
			event.Seed = history[i-1].Values
		}
		events = append(events, event)
	}
	return events
}
