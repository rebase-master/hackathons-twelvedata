package service

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestATickEvaluatesOnlyTheRulesOfItsOwnSymbol(t *testing.T) {
	n := boot(t, filepath.Join(t.TempDir(), "engine.db"))
	l := populate(t, n, 20, 200, 50)
	ctx := context.Background()
	for _, symbol := range []string{"EVAL:S003", hotSymbol} {
		l.advance(time.Second)
		if _, err := l.ingest.Ingest(ctx, []Tick{l.tick(symbol)}); err != nil {
			t.Fatal(err)
		}
	}
	rows := func(query string, args ...any) int {
		var count int
		if err := l.store.Read.QueryRow(query, args...).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count
	}
	for _, symbol := range []string{"EVAL:S003", hotSymbol} {
		if got, want := rows(`SELECT COUNT(*) FROM firing_state WHERE symbol = ?`, symbol), len(l.rules.Rules(symbol)); got != want {
			t.Fatalf("%s: %d evaluated rules, want %d", symbol, got, want)
		}
	}
	if got := rows(`SELECT COUNT(*) FROM firing_state WHERE symbol NOT IN ('EVAL:S003', ?)`, hotSymbol); got != 0 {
		t.Fatalf("%d rules of other symbols were evaluated", got)
	}
}
