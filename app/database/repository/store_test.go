package repository

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func openTemp(t *testing.T) (*Store, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "engine.db")
	store, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store, path
}

func TestOpenUsesWAL(t *testing.T) {
	store, _ := openTemp(t)
	var mode string
	if err := store.Read.QueryRow(`PRAGMA journal_mode`).Scan(&mode); err != nil {
		t.Fatal(err)
	}
	if mode != "wal" {
		t.Fatalf("journal_mode = %q, want wal", mode)
	}
	var fk int
	if err := store.Write.QueryRow(`PRAGMA foreign_keys`).Scan(&fk); err != nil || fk != 1 {
		t.Fatalf("foreign_keys = %d, err %v", fk, err)
	}
}

func TestReaderIsReadOnly(t *testing.T) {
	store, _ := openTemp(t)
	if _, err := store.Read.Exec(`INSERT INTO stream_state (symbol, last_ts) VALUES ('A', 'x')`); err == nil {
		t.Fatal("reader pool must reject writes")
	}
}

func TestWriteTxCommitsAndRollsBack(t *testing.T) {
	store, _ := openTemp(t)
	ctx := context.Background()
	insert := func(tx *sql.Tx) error {
		_, err := tx.Exec(`INSERT INTO stream_state (symbol, last_ts) VALUES ('A', 't')`)
		return err
	}
	if err := store.WriteTx(ctx, insert); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("boom")
	err := store.WriteTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.Exec(`INSERT INTO stream_state (symbol, last_ts) VALUES ('B', 't')`); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	var n int
	if err := store.Read.QueryRow(`SELECT COUNT(*) FROM stream_state`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("rows = %d, err %v; rollback must discard the second insert", n, err)
	}
}

func TestReopenKeepsData(t *testing.T) {
	store, path := openTemp(t)
	if err := store.WriteTx(context.Background(), func(tx *sql.Tx) error {
		_, err := tx.Exec(`INSERT INTO stream_state (symbol, last_ts) VALUES ('A', 't')`)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close() }()
	var ts string
	if err := reopened.Read.QueryRow(`SELECT last_ts FROM stream_state WHERE symbol = 'A'`).Scan(&ts); err != nil || ts != "t" {
		t.Fatalf("ts = %q, err %v", ts, err)
	}
}

func TestAlertUniqueKeyIsFiringCounter(t *testing.T) {
	store, _ := openTemp(t)
	insert := func(firing int) error {
		_, err := store.Write.Exec(`INSERT INTO alerts (rule_id, user_id, symbol, triggered_at, detected_at, vals, firing) VALUES ('r', 'u', 'A', 't', 'd', '{}', ?)`, firing)
		return err
	}
	if err := insert(1); err != nil {
		t.Fatal(err)
	}
	if err := insert(2); err != nil {
		t.Fatalf("same triggered_at with a new firing must be accepted: %v", err)
	}
	if err := insert(2); err == nil {
		t.Fatal("repeating a firing number must be rejected")
	}
}
