package repository

import (
	"context"
	"database/sql"
	_ "embed"
	"fmt"
	"net/url"

	_ "modernc.org/sqlite"
)

const TimeLayout = "2006-01-02T15:04:05.000Z"

const (
	driverName    = "sqlite"
	readerMaxOpen = 4
)

//go:embed schema.sql
var schema string

type Store struct {
	Write *sql.DB
	Read  *sql.DB
}

func Open(path string) (*Store, error) {
	write, err := openPool(path, 1, "_txlock=immediate")
	if err != nil {
		return nil, err
	}
	if _, err := write.Exec(schema); err != nil {
		_ = write.Close()
		return nil, fmt.Errorf("apply schema: %w", err)
	}
	read, err := openPool(path, readerMaxOpen, "_pragma=query_only(1)")
	if err != nil {
		_ = write.Close()
		return nil, err
	}
	return &Store{Write: write, Read: read}, nil
}

func openPool(path string, maxOpen int, extra string) (*sql.DB, error) {
	query := url.Values{}
	for _, pragma := range []string{"journal_mode(WAL)", "synchronous(NORMAL)", "busy_timeout(5000)", "foreign_keys(ON)"} {
		query.Add("_pragma", pragma)
	}
	dsn := "file:" + path + "?" + query.Encode() + "&" + extra
	db, err := sql.Open(driverName, dsn)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	db.SetMaxOpenConns(maxOpen)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("open %s: %w", path, err)
	}
	return db, nil
}

func (s *Store) Close() error {
	werr := s.Write.Close()
	rerr := s.Read.Close()
	if werr != nil {
		return werr
	}
	return rerr
}

func (s *Store) WriteTx(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.Write.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}
