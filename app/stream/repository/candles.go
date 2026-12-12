package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
)

type Candle struct {
	Start                  time.Time
	Open, High, Low, Close float64
}

type Candles struct{ store *database.Store }

func NewCandles(store *database.Store) *Candles { return &Candles{store: store} }

func (r *Candles) SaveClosed(ctx context.Context, tx *sql.Tx, symbol, interval string, c Candle) error {
	_, err := tx.ExecContext(ctx,
		`INSERT INTO candles (symbol, interval, start, open, high, low, close) VALUES (?, ?, ?, ?, ?, ?, ?)
		 ON CONFLICT (symbol, interval, start) DO UPDATE SET
		 open = excluded.open, high = excluded.high, low = excluded.low, close = excluded.close`,
		symbol, interval, c.Start.UTC().Format(database.TimeLayout), c.Open, c.High, c.Low, c.Close)
	return err
}

func (r *Candles) ClosedAt(ctx context.Context, tx *sql.Tx, symbol, interval string, start time.Time) (Candle, bool, error) {
	c := Candle{Start: start}
	err := tx.QueryRowContext(ctx,
		`SELECT open, high, low, close FROM candles WHERE symbol = ? AND interval = ? AND start = ?`,
		symbol, interval, start.UTC().Format(database.TimeLayout)).Scan(&c.Open, &c.High, &c.Low, &c.Close)
	if err == sql.ErrNoRows {
		return Candle{}, false, nil
	}
	return c, err == nil, err
}

func (r *Candles) Prune(ctx context.Context, tx *sql.Tx, symbol, interval string, before time.Time) error {
	_, err := tx.ExecContext(ctx, `DELETE FROM candles WHERE symbol = ? AND interval = ? AND start < ?`,
		symbol, interval, before.UTC().Format(database.TimeLayout))
	return err
}

func (r *Candles) Closed(ctx context.Context, tx *sql.Tx, symbol, interval string, limit int) ([]Candle, error) {
	rows, err := tx.QueryContext(ctx,
		`SELECT start, open, high, low, close FROM candles WHERE symbol = ? AND interval = ?
		 ORDER BY start DESC LIMIT ?`, symbol, interval, limit)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var newestFirst []Candle
	for rows.Next() {
		var c Candle
		var start string
		if err := rows.Scan(&start, &c.Open, &c.High, &c.Low, &c.Close); err != nil {
			return nil, err
		}
		if c.Start, err = time.Parse(database.TimeLayout, start); err != nil {
			return nil, err
		}
		newestFirst = append(newestFirst, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	oldestFirst := make([]Candle, len(newestFirst))
	for i, c := range newestFirst {
		oldestFirst[len(newestFirst)-1-i] = c
	}
	return oldestFirst, nil
}

type openState struct {
	Start string  `json:"start"`
	Open  float64 `json:"open"`
	High  float64 `json:"high"`
	Low   float64 `json:"low"`
	Close float64 `json:"close"`
}

func (r *Candles) SaveOpen(ctx context.Context, tx *sql.Tx, symbol, interval string, c Candle) error {
	state, err := json.Marshal(openState{
		Start: c.Start.UTC().Format(database.TimeLayout), Open: c.Open, High: c.High, Low: c.Low, Close: c.Close,
	})
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx,
		`INSERT INTO candle_state (symbol, interval, state) VALUES (?, ?, ?)
		 ON CONFLICT (symbol, interval) DO UPDATE SET state = excluded.state`,
		symbol, interval, string(state))
	return err
}

func (r *Candles) Open(ctx context.Context, tx *sql.Tx, symbol, interval string) (Candle, bool, error) {
	var raw string
	err := tx.QueryRowContext(ctx, `SELECT state FROM candle_state WHERE symbol = ? AND interval = ?`, symbol, interval).Scan(&raw)
	if err == sql.ErrNoRows {
		return Candle{}, false, nil
	}
	if err != nil {
		return Candle{}, false, err
	}
	var state openState
	if err := json.Unmarshal([]byte(raw), &state); err != nil {
		return Candle{}, false, err
	}
	start, err := time.Parse(database.TimeLayout, state.Start)
	if err != nil {
		return Candle{}, false, err
	}
	return Candle{Start: start, Open: state.Open, High: state.High, Low: state.Low, Close: state.Close}, true, nil
}
