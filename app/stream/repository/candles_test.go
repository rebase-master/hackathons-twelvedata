package repository

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
)

func newCandles(t *testing.T) (*Candles, *database.Store) {
	t.Helper()
	store, err := database.Open(filepath.Join(t.TempDir(), "engine.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return NewCandles(store), store
}

func candle(minute int, price float64) Candle {
	return Candle{Start: time.Date(2026, 12, 12, 15, minute, 0, 0, time.UTC), Open: price, High: price + 1, Low: price - 1, Close: price + 0.5}
}

func inTx(t *testing.T, store *database.Store, fn func(ctx context.Context, tx *sql.Tx) error) {
	t.Helper()
	ctx := context.Background()
	if err := store.WriteTx(ctx, func(tx *sql.Tx) error { return fn(ctx, tx) }); err != nil {
		t.Fatal(err)
	}
}

func TestClosedReturnsTheLastCandlesOldestFirstAndUpserts(t *testing.T) {
	repo, store := newCandles(t)
	inTx(t, store, func(ctx context.Context, tx *sql.Tx) error {
		for i := 0; i < 5; i++ {
			if err := repo.SaveClosed(ctx, tx, "A", "1min", candle(i, float64(10+i))); err != nil {
				return err
			}
		}
		if err := repo.SaveClosed(ctx, tx, "A", "1min", candle(4, 99)); err != nil {
			return err
		}
		if err := repo.SaveClosed(ctx, tx, "A", "5min", candle(0, 1)); err != nil {
			return err
		}
		if err := repo.SaveClosed(ctx, tx, "B", "1min", candle(0, 1)); err != nil {
			return err
		}
		got, err := repo.Closed(ctx, tx, "A", "1min", 3)
		if err != nil {
			return err
		}
		if len(got) != 3 || got[0] != candle(2, 12) || got[1] != candle(3, 13) || got[2] != candle(4, 99) {
			t.Fatalf("closed = %+v", got)
		}
		return nil
	})
}

func TestPruneDeletesOlderCandlesOfOnePair(t *testing.T) {
	repo, store := newCandles(t)
	inTx(t, store, func(ctx context.Context, tx *sql.Tx) error {
		for i := 0; i < 4; i++ {
			if err := repo.SaveClosed(ctx, tx, "A", "1min", candle(i, 1)); err != nil {
				return err
			}
		}
		if err := repo.SaveClosed(ctx, tx, "B", "1min", candle(0, 1)); err != nil {
			return err
		}
		if err := repo.Prune(ctx, tx, "A", "1min", candle(2, 0).Start); err != nil {
			return err
		}
		a, _ := repo.Closed(ctx, tx, "A", "1min", 10)
		b, _ := repo.Closed(ctx, tx, "B", "1min", 10)
		if len(a) != 2 || a[0].Start != candle(2, 0).Start || len(b) != 1 {
			t.Fatalf("a = %+v, b = %+v", a, b)
		}
		return nil
	})
}

func TestOpenCandleRoundTrip(t *testing.T) {
	repo, store := newCandles(t)
	inTx(t, store, func(ctx context.Context, tx *sql.Tx) error {
		if _, found, err := repo.Open(ctx, tx, "A", "5min"); err != nil || found {
			t.Fatalf("found %v err %v", found, err)
		}
		if err := repo.SaveOpen(ctx, tx, "A", "5min", candle(5, 3)); err != nil {
			return err
		}
		want := candle(5, 4)
		if err := repo.SaveOpen(ctx, tx, "A", "5min", want); err != nil {
			return err
		}
		got, found, err := repo.Open(ctx, tx, "A", "5min")
		if err != nil || !found || got != want {
			t.Fatalf("got %+v found %v err %v", got, found, err)
		}
		return nil
	})
}

func TestClosedAtReturnsOnlyTheCandleOfThatStart(t *testing.T) {
	repo, store := newCandles(t)
	want := candle(0, 1)
	inTx(t, store, func(ctx context.Context, tx *sql.Tx) error {
		if err := repo.SaveClosed(ctx, tx, "A", "1min", want); err != nil {
			return err
		}
		got, found, err := repo.ClosedAt(ctx, tx, "A", "1min", want.Start)
		if err != nil || !found || got != want {
			t.Fatalf("got %+v %v %v", got, found, err)
		}
		if _, found, err := repo.ClosedAt(ctx, tx, "A", "1min", want.Start.Add(time.Minute)); found || err != nil {
			t.Fatalf("found %v err %v", found, err)
		}
		return nil
	})
}
