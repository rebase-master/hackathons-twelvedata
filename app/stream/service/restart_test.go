package service

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	alertsrepository "github.com/rebase-master/hackathons-twelvedata/app/alerts/repository"
	alerts "github.com/rebase-master/hackathons-twelvedata/app/alerts/service"
	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	rulesrepository "github.com/rebase-master/hackathons-twelvedata/app/rules/repository"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	"github.com/rebase-master/hackathons-twelvedata/app/stream/repository"
)

type node struct {
	store  *database.Store
	rules  *rules.Service
	alerts *alertsrepository.Alerts
	ingest *Service
}

func boot(t *testing.T, path string) *node {
	t.Helper()
	store, err := database.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	ruleService, err := rules.New(context.Background(), rulesrepository.NewRules(store))
	if err != nil {
		t.Fatal(err)
	}
	alertsRepo := alertsrepository.NewAlerts(store)
	ingest, err := New(context.Background(), store, ruleService, alerts.New(alertsRepo), repository.NewState(store))
	if err != nil {
		t.Fatal(err)
	}
	return &node{store: store, rules: ruleService, alerts: alertsRepo, ingest: ingest}
}

var restarts = map[string]func(*testing.T, *node, string) *node{
	"clean shutdown": func(t *testing.T, old *node, path string) *node {
		if err := old.store.Close(); err != nil {
			t.Fatal(err)
		}
		return boot(t, path)
	},
	"abandoned store": func(t *testing.T, _ *node, path string) *node { return boot(t, path) },
}

func eachRestart(t *testing.T, run func(t *testing.T, path string, restart func() *node, first *node)) {
	t.Helper()
	for name, restart := range restarts {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "engine.db")
			first := boot(t, path)
			current := first
			run(t, path, func() *node {
				current = restart(t, current, path)
				return current
			}, first)
		})
	}
}

func (n *node) rule(t *testing.T, symbols, condition string) rules.Rule {
	t.Helper()
	rule, err := n.rules.Create(context.Background(), "u1", []byte(`{"symbols":`+symbols+`,"condition":`+condition+`}`))
	if err != nil {
		t.Fatal(err)
	}
	return rule
}

func (n *node) feed(t *testing.T, ticks ...Tick) {
	t.Helper()
	if _, err := n.ingest.Ingest(context.Background(), ticks); err != nil {
		t.Fatal(err)
	}
}

func (n *node) alertCount(t *testing.T) int {
	t.Helper()
	list, err := n.alerts.List(context.Background(), "u1", time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	return len(list)
}

func (n *node) column(t *testing.T, query string) []int {
	t.Helper()
	rows, err := n.store.Read.QueryContext(context.Background(), query)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var values []int
	for rows.Next() {
		var v int
		if err := rows.Scan(&v); err != nil {
			t.Fatal(err)
		}
		values = append(values, v)
	}
	return values
}

func TestRulesAreRebuiltAfterRestart(t *testing.T) {
	eachRestart(t, func(t *testing.T, _ string, restart func() *node, first *node) {
		rule := first.rule(t, `["EVAL:A"]`, above)
		second := restart()
		if got := second.rules.Rules("EVAL:A"); len(got) != 1 || got[0].RuleID != rule.RuleID {
			t.Fatalf("rules = %+v", got)
		}
	})
}

func TestFiredRuleDoesNotFireAgainAfterRestart(t *testing.T) {
	eachRestart(t, func(t *testing.T, _ string, restart func() *node, first *node) {
		first.rule(t, `["EVAL:A"]`, `{"left":{"value":1},"op":"gt","right":{"value":0}}`)
		first.feed(t, tick("EVAL:A", 100, 1))
		second := restart()
		second.feed(t, tick("EVAL:A", 200, 1), tick("EVAL:A", 300, 1))
		if got := second.alertCount(t); got != 1 {
			t.Fatalf("alerts = %d, want 1", got)
		}
	})
}

func TestCrossingUsesThePreviousValueStoredBeforeRestart(t *testing.T) {
	eachRestart(t, func(t *testing.T, _ string, restart func() *node, first *node) {
		first.rule(t, `["EVAL:A"]`, cross)
		first.feed(t, tick("EVAL:A", 100, 5))
		second := restart()
		second.feed(t, tick("EVAL:A", 200, 11))
		if got := second.alertCount(t); got != 1 {
			t.Fatalf("alerts = %d, want 1", got)
		}
	})
}

func TestOrderCheckSurvivesRestart(t *testing.T) {
	eachRestart(t, func(t *testing.T, _ string, restart func() *node, first *node) {
		first.feed(t, tick("EVAL:A", 480, 1))
		second := restart()
		var invalid *rules.InvalidError
		_, err := second.ingest.Ingest(context.Background(), []Tick{tick("EVAL:A", 100, 1)})
		if !errors.As(err, &invalid) {
			t.Fatalf("err = %v", err)
		}
		second.feed(t, tick("EVAL:A", 480, 1), tick("EVAL:A", 500, 1))
	})
}

func TestReArmSplitAcrossRestartGivesTwoAlertsAndContinuesCounter(t *testing.T) {
	eachRestart(t, func(t *testing.T, _ string, restart func() *node, first *node) {
		first.rule(t, `["EVAL:A"]`, above)
		first.feed(t, tick("EVAL:A", 100, 11))
		second := restart()
		second.feed(t, tick("EVAL:A", 200, 5), tick("EVAL:A", 300, 11))
		if got := second.alertCount(t); got != 2 {
			t.Fatalf("alerts = %d, want 2", got)
		}
		if got := second.column(t, `SELECT firing FROM alerts ORDER BY alert_id`); len(got) != 2 || got[0] != 1 || got[1] != 2 {
			t.Fatalf("firing = %v", got)
		}
		if got := second.column(t, `SELECT fired FROM firing_state`); len(got) != 1 || got[0] != 2 {
			t.Fatalf("fired = %v", got)
		}
	})
}

func TestUncommittedBatchLeavesNoTraceAfterRestart(t *testing.T) {
	eachRestart(t, func(t *testing.T, path string, restart func() *node, first *node) {
		first.rule(t, `["EVAL:A"]`, above)
		abandoned, err := first.store.Write.BeginTx(context.Background(), nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := first.ingestInto(abandoned, tick("EVAL:A", 100, 11)); err != nil {
			t.Fatal(err)
		}
		_ = abandoned.Rollback()
		second := restart()
		second.feed(t, tick("EVAL:A", 100, 11))
		if got := second.alertCount(t); got != 1 {
			t.Fatalf("alerts = %d, want 1", got)
		}
	})
}

func (n *node) ingestInto(tx *sql.Tx, tk Tick) error {
	event := alerts.Event{Symbol: tk.Symbol, At: tk.At, Values: rules.Values{"price": tk.Price}}
	return n.ingest.alerts.Process(context.Background(), tx, event, n.rules.Rules(tk.Symbol))
}
