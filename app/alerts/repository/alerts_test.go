package repository

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	rulesrepository "github.com/rebase-master/hackathons-twelvedata/app/rules/repository"
)

func newAlerts(t *testing.T) (*Alerts, *database.Store) {
	t.Helper()
	store, err := database.Open(filepath.Join(t.TempDir(), "engine.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	rec := rulesrepository.Record{
		RuleID: "r1", UserID: "u1", Symbols: []string{"A"}, Condition: []byte(`{}`), Mode: "stream",
		CreatedAt: time.Now(),
	}
	if err := rulesrepository.NewRules(store).Insert(context.Background(), rec); err != nil {
		t.Fatal(err)
	}
	return NewAlerts(store), store
}

func at(sec int) time.Time { return time.Date(2026, 12, 12, 15, 0, sec, 0, time.UTC) }

func alert(firing int, detected time.Time) Alert {
	return Alert{RuleID: "r1", UserID: "u1", Symbol: "A", TriggeredAt: at(0), DetectedAt: detected, Vals: `{"price":1}`, Firing: firing}
}

func inTx(t *testing.T, store *database.Store, fn func(*sql.Tx) error) error {
	t.Helper()
	return store.WriteTx(context.Background(), fn)
}

func TestStateRoundTrip(t *testing.T) {
	repo, store := newAlerts(t)
	ctx := context.Background()
	err := inTx(t, store, func(tx *sql.Tx) error {
		if _, found, err := repo.State(ctx, tx, "r1", "A"); err != nil || found {
			t.Fatalf("empty state: found %v, err %v", found, err)
		}
		want := State{LastTrue: true, Prev: `{"x":[1,2]}`, LastAt: at(3), Fired: 2}
		if err := repo.SaveState(ctx, tx, "r1", "A", want); err != nil {
			return err
		}
		want.Fired = 3
		if err := repo.SaveState(ctx, tx, "r1", "A", want); err != nil {
			return err
		}
		got, found, err := repo.State(ctx, tx, "r1", "A")
		if err != nil || !found || got != want {
			t.Fatalf("got %+v found %v err %v, want %+v", got, found, err, want)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestSameFiringTwiceFails(t *testing.T) {
	repo, store := newAlerts(t)
	err := inTx(t, store, func(tx *sql.Tx) error {
		if err := repo.Insert(context.Background(), tx, alert(1, at(1))); err != nil {
			t.Fatal(err)
		}
		return repo.Insert(context.Background(), tx, alert(1, at(2)))
	})
	if err == nil {
		t.Fatal("second insert of the same (rule, symbol, firing) must fail")
	}
}

func TestListFiltersAndOrders(t *testing.T) {
	repo, store := newAlerts(t)
	ctx := context.Background()
	err := inTx(t, store, func(tx *sql.Tx) error {
		for i, detected := range []time.Time{at(5), at(1), at(3)} {
			if err := repo.Insert(ctx, tx, alert(i+1, detected)); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	all, err := repo.List(ctx, "u1", time.Time{})
	if err != nil || len(all) != 3 || all[0].AlertID != 2 || all[1].AlertID != 3 || all[2].AlertID != 1 {
		t.Fatalf("all = %+v, err %v", all, err)
	}
	since, err := repo.List(ctx, "u1", at(3))
	if err != nil || len(since) != 2 || since[0].AlertID != 3 {
		t.Fatalf("since = %+v, err %v", since, err)
	}
	if other, _ := repo.List(ctx, "u2", time.Time{}); len(other) != 0 {
		t.Fatalf("other user sees %+v", other)
	}
}
