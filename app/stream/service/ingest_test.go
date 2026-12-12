package service

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	alertsrepository "github.com/rebase-master/hackathons-twelvedata/app/alerts/repository"
	alerts "github.com/rebase-master/hackathons-twelvedata/app/alerts/service"
	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	rulesrepository "github.com/rebase-master/hackathons-twelvedata/app/rules/repository"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	"github.com/rebase-master/hackathons-twelvedata/app/stream/repository"
)

type harness struct {
	t      *testing.T
	store  *database.Store
	rules  *rules.Service
	alerts *alertsrepository.Alerts
	ingest *Service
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
	alertsRepo := alertsrepository.NewAlerts(store)
	ingest, err := New(context.Background(), store, ruleService, alerts.New(alertsRepo), repository.NewState(store))
	if err != nil {
		t.Fatal(err)
	}
	return &harness{t: t, store: store, rules: ruleService, alerts: alertsRepo, ingest: ingest}
}

func (h *harness) rule(symbols, condition string) rules.Rule {
	h.t.Helper()
	rule, err := h.rules.Create(context.Background(), "u1", []byte(`{"symbols":`+symbols+`,"condition":`+condition+`}`))
	if err != nil {
		h.t.Fatal(err)
	}
	return rule
}

func tick(symbol string, ms int, price float64) Tick {
	at := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC).Add(time.Duration(ms) * time.Millisecond)
	return Tick{Symbol: symbol, Price: price, At: at, Bucket: at}
}

func (h *harness) feed(ticks ...Tick) {
	h.t.Helper()
	n, err := h.ingest.Ingest(context.Background(), ticks)
	if err != nil || n != len(ticks) {
		h.t.Fatalf("ingest = %d, %v", n, err)
	}
}

func (h *harness) fired() []alertsrepository.Alert {
	h.t.Helper()
	list, err := h.alerts.List(context.Background(), "u1", time.Time{})
	if err != nil {
		h.t.Fatal(err)
	}
	return list
}

func (h *harness) symbolsFired() map[string]int {
	h.t.Helper()
	counts := map[string]int{}
	for _, alert := range h.fired() {
		counts[alert.Symbol]++
	}
	return counts
}

const (
	cross = `{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}`
	above = `{"left":{"price":{}},"op":"gt","right":{"value":10}}`
)

func TestAlertsAreReadableRightAfterIngest(t *testing.T) {
	h := newHarness(t)
	rule := h.rule(`["EVAL:A"]`, cross)
	h.feed(tick("EVAL:A", 120, 9), tick("EVAL:A", 480, 11))
	list := h.fired()
	if len(list) != 1 || list[0].RuleID != rule.RuleID || list[0].TriggeredAt.Sub(tick("EVAL:A", 480, 0).At) != 0 {
		t.Fatalf("alerts = %+v", list)
	}
}

func TestOutOfOrderTickRejectsTheWholeBatch(t *testing.T) {
	h := newHarness(t)
	h.rule(`["EVAL:A"]`, above)
	_, err := h.ingest.Ingest(context.Background(), []Tick{
		tick("EVAL:A", 100, 11), tick("EVAL:A", 480, 5), tick("EVAL:A", 200, 12), tick("EVAL:A", 500, 13),
	})
	var invalid *rules.InvalidError
	if !errors.As(err, &invalid) {
		t.Fatalf("err = %v", err)
	}
	want := "ticks[2]: EVAL:A timestamp 2026-12-12T15:00:00.200Z is before the previous tick at 2026-12-12T15:00:00.480Z; send ticks of one symbol in timestamp order"
	if invalid.Reason != want {
		t.Fatalf("reason %q", invalid.Reason)
	}
	if got := h.fired(); len(got) != 0 {
		t.Fatalf("alerts from earlier ticks of the failed batch are visible: %+v", got)
	}
	if !h.ingest.Last("EVAL:A").IsZero() {
		t.Fatal("stream state moved")
	}
}

func TestTickOlderThanStoredIsRejectedAndEqualIsAccepted(t *testing.T) {
	h := newHarness(t)
	h.feed(tick("EVAL:A", 480, 1))
	if _, err := h.ingest.Ingest(context.Background(), []Tick{tick("EVAL:A", 100, 1)}); err == nil ||
		!strings.Contains(err.Error(), "before the previous tick at 2026-12-12T15:00:00.480Z") {
		t.Fatalf("err = %v", err)
	}
	h.feed(tick("EVAL:A", 480, 2), tick("EVAL:A", 480, 3))
	if got := h.ingest.Last("EVAL:A"); !got.Equal(tick("EVAL:A", 480, 0).At) {
		t.Fatalf("last = %v", got)
	}
}

func TestEqualTimestampTickIsEvaluated(t *testing.T) {
	h := newHarness(t)
	h.rule(`["EVAL:A"]`, above)
	h.feed(tick("EVAL:A", 480, 5), tick("EVAL:A", 480, 20))
	if got := h.fired(); len(got) != 1 {
		t.Fatalf("alerts = %+v", got)
	}
}

func TestInterleavedSymbolsAreOrderedIndependently(t *testing.T) {
	h := newHarness(t)
	h.rule(`["EVAL:A","EVAL:B"]`, cross)
	h.feed(
		tick("EVAL:A", 100, 9), tick("EVAL:B", 50, 9), tick("EVAL:A", 300, 11),
		tick("EVAL:B", 60, 12), tick("EVAL:B", 70, 5), tick("EVAL:A", 400, 12),
	)
	if got := h.symbolsFired(); got["EVAL:A"] != 1 || got["EVAL:B"] != 1 {
		t.Fatalf("fired = %v", got)
	}
}

func TestRuleCreatedAfterTicksHasNoPreviousValue(t *testing.T) {
	h := newHarness(t)
	h.feed(tick("EVAL:A", 100, 50), tick("EVAL:A", 200, 60))
	h.rule(`["EVAL:A"]`, cross)
	h.rule(`["EVAL:A"]`, above)
	h.feed(tick("EVAL:A", 300, 70))
	if got := h.fired(); len(got) != 1 {
		t.Fatalf("alerts = %+v, want only the gt rule", got)
	}
}

func TestRuleReArmsAfterBeingFalse(t *testing.T) {
	h := newHarness(t)
	h.rule(`["EVAL:A"]`, above)
	h.feed(tick("EVAL:A", 100, 11), tick("EVAL:A", 200, 5), tick("EVAL:A", 300, 11), tick("EVAL:A", 400, 12))
	if got := h.fired(); len(got) != 2 {
		t.Fatalf("alerts = %+v", got)
	}
}

func TestNestedGroupsThreeLevelsDeep(t *testing.T) {
	h := newHarness(t)
	h.rule(`["EVAL:A"]`, `{"all":[
		{"any":[
			{"all":[{"left":{"price":{}},"op":"gt","right":{"value":10}},{"left":{"price":{}},"op":"lt","right":{"value":20}}]},
			{"left":{"price":{}},"op":"gt","right":{"value":100}}
		]},
		{"left":{"value":1},"op":"lt","right":{"value":2}}
	]}`)
	h.feed(tick("EVAL:A", 100, 5), tick("EVAL:A", 200, 15), tick("EVAL:A", 300, 25), tick("EVAL:A", 400, 150), tick("EVAL:A", 500, 25), tick("EVAL:A", 600, 15))
	if got := h.fired(); len(got) != 3 {
		t.Fatalf("alerts = %d, want 3", len(got))
	}
}

func TestOneRuleOnSeveralSymbolsKeepsSeparateState(t *testing.T) {
	h := newHarness(t)
	h.rule(`["EVAL:A","EVAL:B"]`, above)
	h.feed(tick("EVAL:A", 100, 11), tick("EVAL:B", 100, 11), tick("EVAL:A", 200, 12), tick("EVAL:B", 200, 5), tick("EVAL:B", 300, 12))
	if got := h.symbolsFired(); got["EVAL:A"] != 1 || got["EVAL:B"] != 2 {
		t.Fatalf("fired = %v", got)
	}
}

func TestDeletedRuleStopsFiring(t *testing.T) {
	h := newHarness(t)
	rule := h.rule(`["EVAL:A"]`, above)
	h.feed(tick("EVAL:A", 100, 11), tick("EVAL:A", 200, 5))
	if err := h.rules.Delete(context.Background(), "u1", rule.RuleID); err != nil {
		t.Fatal(err)
	}
	h.feed(tick("EVAL:A", 300, 11))
	if got := h.fired(); len(got) != 1 {
		t.Fatalf("alerts = %+v", got)
	}
}

func TestStreamIndicatorLeafIsUndefinedUntilLevelFour(t *testing.T) {
	h := newHarness(t)
	h.rule(`["EVAL:A"]`, `{"all":[
		{"left":{"price":{}},"op":"gt","right":{"value":10}},
		{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":40}}
	]}`)
	anyRule := h.rule(`["EVAL:A"]`, `{"any":[
		{"left":{"price":{}},"op":"gt","right":{"value":10}},
		{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":40}}
	]}`)
	h.feed(tick("EVAL:A", 100, 11))
	list := h.fired()
	if len(list) != 1 || list[0].RuleID != anyRule.RuleID {
		t.Fatalf("alerts = %+v", list)
	}
}

func TestStateSurvivesReopeningTheService(t *testing.T) {
	path := filepath.Join(t.TempDir(), "engine.db")
	open := func() (*Service, *database.Store) {
		store, err := database.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		ruleService, err := rules.New(context.Background(), rulesrepository.NewRules(store))
		if err != nil {
			t.Fatal(err)
		}
		svc, err := New(context.Background(), store, ruleService, alerts.New(alertsrepository.NewAlerts(store)), repository.NewState(store))
		if err != nil {
			t.Fatal(err)
		}
		return svc, store
	}
	svc, store := open()
	if _, err := svc.Ingest(context.Background(), []Tick{tick("EVAL:A", 480, 1)}); err != nil {
		t.Fatal(err)
	}
	_ = store.Close()
	svc, store = open()
	defer func() { _ = store.Close() }()
	if got := svc.Last("EVAL:A"); !got.Equal(tick("EVAL:A", 480, 0).At) {
		t.Fatalf("last = %v", got)
	}
}
