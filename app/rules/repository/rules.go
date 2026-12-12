package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
)

type Record struct {
	RuleID    string
	UserID    string
	Name      string
	Symbols   []string
	Condition []byte
	Mode      string
	CreatedAt time.Time
}

type Rules struct{ store *database.Store }

func NewRules(store *database.Store) *Rules { return &Rules{store: store} }

const columns = `rule_id, user_id, name, symbols, condition, mode, created_at`

func (r *Rules) Insert(ctx context.Context, rec Record) error {
	symbols, err := json.Marshal(rec.Symbols)
	if err != nil {
		return err
	}
	return r.store.WriteTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO rules (`+columns+`) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			rec.RuleID, rec.UserID, rec.Name, string(symbols), string(rec.Condition), rec.Mode,
			rec.CreatedAt.UTC().Format(database.TimeLayout))
		return err
	})
}

func (r *Rules) Delete(ctx context.Context, userID, ruleID string) (bool, error) {
	var deleted bool
	err := r.store.WriteTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM rules WHERE rule_id = ? AND user_id = ?`, ruleID, userID)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		deleted = n > 0
		return err
	})
	return deleted, err
}

func (r *Rules) ListByUser(ctx context.Context, userID string) ([]Record, error) {
	return r.query(ctx, `SELECT `+columns+` FROM rules WHERE user_id = ? ORDER BY created_at, rule_id`, userID)
}

func (r *Rules) All(ctx context.Context) ([]Record, error) {
	return r.query(ctx, `SELECT `+columns+` FROM rules ORDER BY created_at, rule_id`)
}

func (r *Rules) query(ctx context.Context, query string, args ...any) ([]Record, error) {
	rows, err := r.store.Read.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var records []Record
	for rows.Next() {
		rec, err := scan(rows)
		if err != nil {
			return nil, err
		}
		records = append(records, rec)
	}
	return records, rows.Err()
}

func scan(rows *sql.Rows) (Record, error) {
	var rec Record
	var symbols, condition, createdAt string
	if err := rows.Scan(&rec.RuleID, &rec.UserID, &rec.Name, &symbols, &condition, &rec.Mode, &createdAt); err != nil {
		return Record{}, err
	}
	if err := json.Unmarshal([]byte(symbols), &rec.Symbols); err != nil {
		return Record{}, err
	}
	created, err := time.Parse(database.TimeLayout, createdAt)
	if err != nil {
		return Record{}, err
	}
	rec.Condition = []byte(condition)
	rec.CreatedAt = created
	return rec, nil
}
