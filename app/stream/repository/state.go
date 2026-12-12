package repository

import (
	"context"
	"database/sql"
	"time"

	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
)

type State struct{ store *database.Store }

func NewState(store *database.Store) *State { return &State{store: store} }

func (s *State) All(ctx context.Context) (map[string]time.Time, error) {
	rows, err := s.store.Read.QueryContext(ctx, `SELECT symbol, last_ts FROM stream_state`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	last := map[string]time.Time{}
	for rows.Next() {
		var symbol, ts string
		if err := rows.Scan(&symbol, &ts); err != nil {
			return nil, err
		}
		if last[symbol], err = time.Parse(database.TimeLayout, ts); err != nil {
			return nil, err
		}
	}
	return last, rows.Err()
}

func (s *State) Save(ctx context.Context, tx *sql.Tx, symbol string, at time.Time) error {
	_, err := tx.ExecContext(ctx,
		`INSERT INTO stream_state (symbol, last_ts) VALUES (?, ?)
		 ON CONFLICT (symbol) DO UPDATE SET last_ts = excluded.last_ts`,
		symbol, at.UTC().Format(database.TimeLayout))
	return err
}
