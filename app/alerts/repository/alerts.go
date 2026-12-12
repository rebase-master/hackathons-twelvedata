package repository

import (
	"context"
	"database/sql"
	"strconv"
	"time"

	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
)

const listLimit = 10000

type State struct {
	LastTrue bool
	Prev     string
	LastAt   time.Time
	Fired    int
}

type Alert struct {
	AlertID     int64
	RuleID      string
	UserID      string
	Symbol      string
	TriggeredAt time.Time
	DetectedAt  time.Time
	Vals        string
	Firing      int
}

type Alerts struct{ store *database.Store }

func NewAlerts(store *database.Store) *Alerts { return &Alerts{store: store} }

func (a *Alerts) State(ctx context.Context, tx *sql.Tx, ruleID, symbol string) (State, bool, error) {
	var state State
	var lastTrue int
	var lastAt string
	err := tx.QueryRowContext(ctx,
		`SELECT last_true, prev, last_at, fired FROM firing_state WHERE rule_id = ? AND symbol = ?`,
		ruleID, symbol).Scan(&lastTrue, &state.Prev, &lastAt, &state.Fired)
	if err == sql.ErrNoRows {
		return State{}, false, nil
	}
	if err != nil {
		return State{}, false, err
	}
	state.LastTrue = lastTrue == 1
	if state.LastAt, err = time.Parse(database.TimeLayout, lastAt); err != nil {
		return State{}, false, err
	}
	return state, true, nil
}

func (a *Alerts) SaveState(ctx context.Context, tx *sql.Tx, ruleID, symbol string, state State) error {
	lastTrue := 0
	if state.LastTrue {
		lastTrue = 1
	}
	_, err := tx.ExecContext(ctx,
		`INSERT INTO firing_state (rule_id, symbol, last_true, prev, last_at, fired) VALUES (?, ?, ?, ?, ?, ?)
		 ON CONFLICT (rule_id, symbol) DO UPDATE SET
		 last_true = excluded.last_true, prev = excluded.prev, last_at = excluded.last_at, fired = excluded.fired`,
		ruleID, symbol, lastTrue, state.Prev, state.LastAt.UTC().Format(database.TimeLayout), state.Fired)
	return err
}

func (a *Alerts) Insert(ctx context.Context, tx *sql.Tx, alert Alert) error {
	_, err := tx.ExecContext(ctx,
		`INSERT INTO alerts (rule_id, user_id, symbol, triggered_at, detected_at, vals, firing) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		alert.RuleID, alert.UserID, alert.Symbol, alert.TriggeredAt.UTC().Format(database.TimeLayout),
		alert.DetectedAt.UTC().Format(database.TimeLayout), alert.Vals, alert.Firing)
	return err
}

func (a *Alerts) List(ctx context.Context, userID string, since time.Time) ([]Alert, error) {
	rows, err := a.store.Read.QueryContext(ctx,
		`SELECT alert_id, rule_id, symbol, triggered_at, detected_at, vals FROM alerts
		 WHERE user_id = ? AND detected_at >= ? ORDER BY detected_at, alert_id LIMIT `+strconv.Itoa(listLimit),
		userID, sinceBound(since))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var alerts []Alert
	for rows.Next() {
		var alert Alert
		var triggered, detected string
		if err := rows.Scan(&alert.AlertID, &alert.RuleID, &alert.Symbol, &triggered, &detected, &alert.Vals); err != nil {
			return nil, err
		}
		if alert.TriggeredAt, err = time.Parse(database.TimeLayout, triggered); err != nil {
			return nil, err
		}
		if alert.DetectedAt, err = time.Parse(database.TimeLayout, detected); err != nil {
			return nil, err
		}
		alerts = append(alerts, alert)
	}
	return alerts, rows.Err()
}

func sinceBound(since time.Time) string {
	if since.IsZero() {
		return ""
	}
	return since.UTC().Add(time.Millisecond - 1).Truncate(time.Millisecond).Format(database.TimeLayout)
}
