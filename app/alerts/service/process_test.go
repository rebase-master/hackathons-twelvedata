package service

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/rebase-master/hackathons-twelvedata/app/alerts/repository"
	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	rulesrepository "github.com/rebase-master/hackathons-twelvedata/app/rules/repository"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
)

type harness struct {
	t      *testing.T
	store  *database.Store
	rules  *rules.Service
	alerts *repository.Alerts
	svc    *Service
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	store, err := database.Open(filepath.Join(t.TempDir(), "engine.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	ruleService, err := rules.New(context.Background(), rulesrepository.NewRules(store))
	if err != nil {
		t.Fatal(err)
	}
	alerts := repository.NewAlerts(store)
	return &harness{t: t, store: store, rules: ruleService, alerts: alerts, svc: New(alerts)}
}

func (h *harness) rule(symbols, condition string) rules.Rule {
	h.t.Helper()
	rule, err := h.rules.Create(context.Background(), "u1", []byte(`{"name":"r","symbols":`+symbols+`,"condition":`+condition+`}`))
	if err != nil {
		h.t.Fatal(err)
	}
	return rule
}

func (h *harness) process(ev Event) error {
	h.t.Helper()
	return h.store.WriteTx(context.Background(), func(tx *sql.Tx) error {
		return h.svc.Process(context.Background(), tx, ev, h.rules.Rules(ev.Symbol))
	})
}

func (h *harness) tick(symbol string, sec int, price float64) {
	h.t.Helper()
	ev := Event{Symbol: symbol, At: time.Date(2026, 12, 12, 15, 0, sec, 0, time.UTC), Values: rules.Values{"price": price}}
	if err := h.process(ev); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) count() int {
	h.t.Helper()
	list, err := h.alerts.List(context.Background(), "u1", time.Time{})
	if err != nil {
		h.t.Fatal(err)
	}
	return len(list)
}

const (
	crossesAbove = `{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}`
	above        = `{"left":{"price":{}},"op":"gt","right":{"value":10}}`
	always       = `{"left":{"value":1},"op":"gt","right":{"value":0}}`
	dailyField   = `{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"gt","right":{"value":0}}`
)

func TestFiresWhenConditionBecomesTrueAndOnlyAfterFalse(t *testing.T) {
	h := newHarness(t)
	h.rule(`["A"]`, above)
	for i, price := range []float64{5, 11, 12, 13} {
		h.tick("A", i, price)
	}
	if got := h.count(); got != 1 {
		t.Fatalf("alerts = %d, want 1 while the condition stays true", got)
	}
	h.tick("A", 4, 5)
	h.tick("A", 5, 20)
	if got := h.count(); got != 2 {
		t.Fatalf("alerts = %d, want 2 after re-arming", got)
	}
}

func TestAlwaysTrueRuleFiresOnceOnFirstEvaluation(t *testing.T) {
	h := newHarness(t)
	h.rule(`["A"]`, always)
	for i := 0; i < 3; i++ {
		h.tick("A", i, 1)
	}
	if got := h.count(); got != 1 {
		t.Fatalf("alerts = %d, want 1", got)
	}
}

func TestCrossesNeedsAPreviousValue(t *testing.T) {
	h := newHarness(t)
	h.rule(`["A"]`, crossesAbove)
	h.tick("A", 0, 20)
	if got := h.count(); got != 0 {
		t.Fatalf("alerts = %d, want 0 without a previous value", got)
	}
	h.tick("A", 1, 5)
	h.tick("A", 2, 11)
	if got := h.count(); got != 1 {
		t.Fatalf("alerts = %d, want 1 at the crossing", got)
	}
}

func TestAlertCarriesTickTimeAndValues(t *testing.T) {
	h := newHarness(t)
	h.rule(`["A"]`, above)
	h.tick("A", 7, 11)
	list, err := h.alerts.List(context.Background(), "u1", time.Time{})
	if err != nil || len(list) != 1 {
		t.Fatalf("list = %+v, err %v", list, err)
	}
	got := list[0]
	if !got.TriggeredAt.Equal(time.Date(2026, 12, 12, 15, 0, 7, 0, time.UTC)) || got.Vals != `{"price":11}` || got.Symbol != "A" {
		t.Fatalf("alert = %+v", got)
	}
}

func TestEachSymbolKeepsItsOwnState(t *testing.T) {
	h := newHarness(t)
	h.rule(`["A","B"]`, crossesAbove)
	h.tick("A", 0, 5)
	h.tick("B", 0, 50)
	h.tick("A", 1, 11)
	h.tick("B", 1, 60)
	if got := h.count(); got != 1 {
		t.Fatalf("alerts = %d, want only A to cross", got)
	}
}

func TestOnlyRulesOfTheEventModeRun(t *testing.T) {
	h := newHarness(t)
	h.rule(`["AAPL"]`, dailyField)
	h.rule(`["AAPL"]`, always)
	h.tick("AAPL", 0, 1)
	if got := h.count(); got != 1 {
		t.Fatalf("alerts = %d, want the stream rule only", got)
	}
}

func TestDailyEventAtOrBeforeLastEvaluatedIsSkipped(t *testing.T) {
	h := newHarness(t)
	h.rule(`["AAPL"]`, `{"left":{"price":{}},"op":"gt","right":{"field":"statistics.x.y"}}`)
	day := func(d int, price float64) Event {
		return Event{Symbol: "AAPL", Daily: true, At: time.Date(2026, 12, d, 0, 0, 0, 0, time.UTC),
			Values: rules.Values{"price": price, "field:statistics.x.y": 10}}
	}
	for _, ev := range []Event{day(2, 5), day(1, 50), day(2, 50), day(3, 50)} {
		if err := h.process(ev); err != nil {
			t.Fatal(err)
		}
	}
	if got := h.count(); got != 1 {
		t.Fatalf("alerts = %d, want 1: only day 3 is new and true", got)
	}
}

func TestEqualTickTimeIsEvaluated(t *testing.T) {
	h := newHarness(t)
	h.rule(`["A"]`, above)
	h.tick("A", 1, 5)
	h.tick("A", 1, 20)
	if got := h.count(); got != 1 {
		t.Fatalf("alerts = %d, want 1", got)
	}
}

func TestDailySeedMakesCrossingDetectableOnFirstCandle(t *testing.T) {
	h := newHarness(t)
	h.rule(`["AAPL"]`, `{"left":{"price":{}},"op":"crosses_above","right":{"field":"statistics.x.y"}}`)
	values := func(price float64) rules.Values { return rules.Values{"price": price, "field:statistics.x.y": 10} }
	ev := Event{Symbol: "AAPL", Daily: true, At: time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC), Values: values(11), Seed: values(9)}
	if err := h.process(ev); err != nil {
		t.Fatal(err)
	}
	if got := h.count(); got != 1 {
		t.Fatalf("alerts = %d, want 1", got)
	}
}

func TestFailingAlertInsertRollsBackState(t *testing.T) {
	h := newHarness(t)
	rule := h.rule(`["A"]`, above)
	ctx := context.Background()
	stale := repository.Alert{RuleID: rule.RuleID, UserID: "u1", Symbol: "A", TriggeredAt: time.Now(), DetectedAt: time.Now(), Vals: `{}`, Firing: 1}
	if err := h.store.WriteTx(ctx, func(tx *sql.Tx) error { return h.alerts.Insert(ctx, tx, stale) }); err != nil {
		t.Fatal(err)
	}
	if err := h.process(Event{Symbol: "A", At: time.Now(), Values: rules.Values{"price": 11}}); err == nil {
		t.Fatal("a firing counter that collides with a stored alert must fail")
	}
	err := h.store.WriteTx(ctx, func(tx *sql.Tx) error {
		_, found, err := h.alerts.State(ctx, tx, rule.RuleID, "A")
		if found {
			t.Fatal("state must be rolled back with the failed insert")
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
}
