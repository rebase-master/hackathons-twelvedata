package repository

import (
	"context"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
)

func newRules(t *testing.T) (*Rules, *database.Store) {
	t.Helper()
	store, err := database.Open(filepath.Join(t.TempDir(), "engine.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return NewRules(store), store
}

func record(id, user string, created time.Time) Record {
	return Record{
		RuleID: id, UserID: user, Name: "rule " + id, Symbols: []string{"EUR/USD", "AAPL"},
		Condition: []byte(`{"left":{"price":{}},"op":"gt","right":{"value":1}}`),
		Mode:      "stream", CreatedAt: created,
	}
}

func TestInsertAndList(t *testing.T) {
	rules, _ := newRules(t)
	ctx := context.Background()
	base := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	for i, id := range []string{"b", "a", "c"} {
		user := "u1"
		if id == "c" {
			user = "u2"
		}
		if err := rules.Insert(ctx, record(id, user, base.Add(time.Duration(i)*time.Second))); err != nil {
			t.Fatal(err)
		}
	}
	got, err := rules.ListByUser(ctx, "u1")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].RuleID != "b" || got[1].RuleID != "a" {
		t.Fatalf("list must be oldest first and per user: %+v", got)
	}
	want := record("b", "u1", base)
	if !reflect.DeepEqual(got[0], want) {
		t.Fatalf("round trip\n got %+v\nwant %+v", got[0], want)
	}
	all, err := rules.All(ctx)
	if err != nil || len(all) != 3 {
		t.Fatalf("all = %d, err %v", len(all), err)
	}
}

func TestDeleteIsScopedToUser(t *testing.T) {
	rules, store := newRules(t)
	ctx := context.Background()
	if err := rules.Insert(ctx, record("a", "u1", time.Now())); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Write.Exec(`INSERT INTO firing_state (rule_id, symbol, last_true, prev, last_at) VALUES ('a', 'AAPL', 1, '{}', 't')`); err != nil {
		t.Fatal(err)
	}
	if deleted, err := rules.Delete(ctx, "u2", "a"); err != nil || deleted {
		t.Fatalf("another user must not delete: %v %v", deleted, err)
	}
	if deleted, err := rules.Delete(ctx, "u1", "a"); err != nil || !deleted {
		t.Fatalf("owner delete: %v %v", deleted, err)
	}
	if deleted, _ := rules.Delete(ctx, "u1", "a"); deleted {
		t.Fatal("second delete must report nothing deleted")
	}
	var n int
	if err := store.Read.QueryRow(`SELECT COUNT(*) FROM firing_state`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("firing state must cascade: %d %v", n, err)
	}
}
