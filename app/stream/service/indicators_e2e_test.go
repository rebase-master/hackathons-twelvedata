package service

import (
	"context"
	"database/sql"
	"path/filepath"
	"slices"
	"testing"
	"time"

	alertsrepository "github.com/rebase-master/hackathons-twelvedata/app/alerts/repository"
)

const (
	smaKey    = "indicator:sma/1min?time_period=3"
	smaCross  = `{"left":{"indicator":{"name":"sma","interval":"1min","time_period":3}},"op":"crosses_above","right":{"value":10}}`
	smaDefine = `{"left":{"indicator":{"name":"sma","interval":"1min","time_period":3}},"op":"gt","right":{"value":0}}`
)

func minuteTick(symbol string, minute, second int, price float64) Tick {
	at := time.Date(2026, 12, 12, 15, minute, second, 0, time.UTC)
	return Tick{Symbol: symbol, Price: price, At: at, Bucket: at}
}

func TestIndicatorIsUndefinedUntilEnoughCandlesAndCrossesOnTheClosingTick(t *testing.T) {
	h := newHarness(t)
	h.rule(`["EVAL:A"]`, smaCross)
	h.rule(`["EVAL:A"]`, smaDefine)
	prices := []float64{5, 5, 5, 30, 40}
	for minute, price := range prices {
		h.feed(minuteTick("EVAL:A", minute, 30, price))
		got := h.fired()
		switch minute {
		case 0, 1, 2:
			if len(got) != 0 {
				t.Fatalf("minute %d: alerts %+v before three candles closed", minute, got)
			}
		case 3:
			if len(got) != 1 || !got[0].TriggeredAt.Equal(minuteTick("EVAL:A", 3, 30, 0).At) {
				t.Fatalf("minute 3: alerts %+v, want the first defined value", got)
			}
		case 4:
			if len(got) != 2 || !got[1].TriggeredAt.Equal(minuteTick("EVAL:A", 4, 30, 0).At) {
				t.Fatalf("minute 4: alerts %+v, want the crossing on the closing tick", got)
			}
			if v := got[1].Vals; v == "" {
				t.Fatal("alert has no values")
			}
		}
	}
}

func TestRuleCreatedAfterTenMinutesIsDefinedOnItsFirstTick(t *testing.T) {
	h := newHarness(t)
	for minute := 0; minute < 10; minute++ {
		h.feed(minuteTick("EVAL:A", minute, 10, 7))
	}
	h.rule(`["EVAL:A"]`, smaDefine)
	h.feed(minuteTick("EVAL:A", 10, 10, 7))
	if got := h.fired(); len(got) != 1 {
		t.Fatalf("alerts = %+v", got)
	}
}

func TestPriceRulesStillFireOnEveryTickAlongsideIndicators(t *testing.T) {
	h := newHarness(t)
	h.rule(`["EVAL:A"]`, `{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}`)
	h.rule(`["EVAL:A"]`, smaCross)
	h.feed(minuteTick("EVAL:A", 0, 1, 5), minuteTick("EVAL:A", 0, 2, 11))
	got := h.fired()
	if len(got) != 1 || !got[0].TriggeredAt.Equal(minuteTick("EVAL:A", 0, 2, 0).At) {
		t.Fatalf("alerts = %+v", got)
	}
}

func TestMarketSymbolIndicatorsStayUndefinedUntilWarm(t *testing.T) {
	h := newHarness(t)
	h.rule(`["BTC/USD"]`, smaDefine)
	for minute := 0; minute < 8; minute++ {
		h.feed(minuteTick("BTC/USD", minute, 10, 7))
	}
	if got := h.fired(); len(got) != 0 {
		t.Fatalf("alerts = %+v", got)
	}
}

func (h *harness) rowCount(query string) int {
	h.t.Helper()
	var n int
	if err := h.store.Read.QueryRow(query).Scan(&n); err != nil {
		h.t.Fatal(err)
	}
	return n
}

func TestFailedBatchLeavesNoCandleChangeAndDropsMemoryState(t *testing.T) {
	h := newHarness(t)
	h.feed(minuteTick("EVAL:A", 0, 10, 5), minuteTick("EVAL:A", 1, 10, 6))
	rule := h.rule(`["EVAL:A"]`, `{"left":{"price":{}},"op":"gt","right":{"value":0}}`)
	closedBefore := h.rowCount(`SELECT COUNT(*) FROM candles`)
	openBefore := h.rowCount(`SELECT SUM(LENGTH(state)) FROM candle_state`)
	stale := alertsrepository.Alert{RuleID: rule.RuleID, UserID: "u1", Symbol: "EVAL:A", TriggeredAt: time.Now(), DetectedAt: time.Now(), Vals: `{}`, Firing: 1}
	if err := h.store.WriteTx(context.Background(), func(tx *sql.Tx) error { return h.alerts.Insert(context.Background(), tx, stale) }); err != nil {
		t.Fatal(err)
	}
	if _, err := h.ingest.Ingest(context.Background(), []Tick{minuteTick("EVAL:A", 2, 10, 9), minuteTick("EVAL:A", 3, 10, 9)}); err == nil {
		t.Fatal("batch must fail")
	}
	if got := h.rowCount(`SELECT COUNT(*) FROM candles`); got != closedBefore {
		t.Fatalf("closed candles %d -> %d", closedBefore, got)
	}
	if got := h.rowCount(`SELECT SUM(LENGTH(state)) FROM candle_state`); got != openBefore {
		t.Fatalf("open candle state changed")
	}
	if _, kept := h.ingest.books["EVAL:A"]; kept {
		t.Fatal("in-memory candles survived the failed batch")
	}
	if !h.ingest.Last("EVAL:A").Equal(minuteTick("EVAL:A", 1, 10, 0).At) {
		t.Fatal("stream state moved")
	}
}

func TestReopeningTheStoreGivesTheSameAlertsAsAnUninterruptedRun(t *testing.T) {
	scenario := []Tick{
		minuteTick("EVAL:A", 0, 10, 5), minuteTick("EVAL:A", 1, 10, 5), minuteTick("EVAL:A", 2, 10, 5),
		minuteTick("EVAL:A", 3, 10, 30), minuteTick("EVAL:A", 4, 10, 40), minuteTick("EVAL:A", 5, 10, 2),
		minuteTick("EVAL:A", 6, 10, 2), minuteTick("EVAL:A", 7, 10, 2), minuteTick("EVAL:A", 8, 10, 90),
	}
	conditions := []string{smaCross, smaDefine, `{"left":{"indicator":{"name":"rsi","interval":"1min","time_period":2}},"op":"gt","right":{"value":50}}`}
	run := func(split int) []string {
		path := filepath.Join(t.TempDir(), "engine.db")
		n := boot(t, path)
		for _, c := range conditions {
			n.rule(t, `["EVAL:A"]`, c)
		}
		n.feed(t, scenario[:split]...)
		if split < len(scenario) {
			_ = n.store.Close()
			n = boot(t, path)
			n.feed(t, scenario[split:]...)
		}
		var out []string
		list, err := n.alerts.List(context.Background(), "u1", time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range list {
			out = append(out, a.TriggeredAt.Format(time.RFC3339Nano)+a.Vals)
		}
		return out
	}
	whole := run(len(scenario))
	for _, split := range []int{1, 3, 4, 6} {
		got := run(split)
		if !slices.Equal(got, whole) {
			t.Fatalf("split %d:\n got %v\nwant %v", split, got, whole)
		}
	}
	if len(whole) < 3 {
		t.Fatalf("scenario produced only %d alerts: %v", len(whole), whole)
	}
}
