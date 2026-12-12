package service

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	alertsrepository "github.com/rebase-master/hackathons-twelvedata/app/alerts/repository"
)

const live = "BTC/USD"

func liveTick(minute, receivedMinute, receivedSecond int, price float64) Tick {
	return Tick{
		Symbol: live, Price: price, Live: true,
		At:     time.Date(2026, 12, 12, 15, receivedMinute, receivedSecond, 0, time.UTC),
		Bucket: time.Date(2026, 12, 12, 15, minute, 0, 0, time.UTC),
	}
}

func (n *node) closed(t *testing.T, symbol, interval string) []Candle {
	t.Helper()
	var candles []Candle
	err := n.store.WriteTx(context.Background(), func(tx *sql.Tx) error {
		var err error
		candles, err = n.ingest.candles.Closed(context.Background(), tx, symbol, interval, maxClosedCandles)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return candles
}

func (n *node) openCandle(t *testing.T, symbol, interval string) Candle {
	t.Helper()
	var open Candle
	err := n.store.WriteTx(context.Background(), func(tx *sql.Tx) error {
		var err error
		open, _, err = n.ingest.candles.Open(context.Background(), tx, symbol, interval)
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return open
}

func (n *node) trackedValue(symbol, key string) (float64, bool) {
	return n.ingest.books[symbol].tracked[key].ind.Value()
}

func (n *node) freshValue(t *testing.T, symbol, key, interval string) (float64, bool) {
	t.Helper()
	op := streamIndicators(n.rules.Rules(symbol))[0]
	fresh, _ := newTracked(op)
	fresh.replay(n.closed(t, symbol, interval))
	return fresh.ind.Value()
}

func seedMinutes(n *node, t *testing.T) {
	n.feed(t, liveTick(0, 0, 10, 10), liveTick(0, 0, 20, 12), liveTick(1, 1, 10, 20), liveTick(2, 2, 10, 30), liveTick(3, 3, 10, 40))
}

func TestLateEventCorrectsTheClosedCandleAndPersistsIt(t *testing.T) {
	n := boot(t, filepath.Join(t.TempDir(), "engine.db"))
	seedMinutes(n, t)
	n.feed(t, liveTick(1, 3, 30, 5))
	candles := n.closed(t, live, "1min")
	if len(candles) != 3 {
		t.Fatalf("candles = %+v", candles)
	}
	got := candles[1]
	if got.Open != 20 || got.High != 20 || got.Low != 5 || got.Close != 5 {
		t.Fatalf("corrected candle = %+v", got)
	}
	n.feed(t, liveTick(1, 3, 40, 25))
	if got := n.closed(t, live, "1min")[1]; got.Low != 5 || got.High != 25 || got.Close != 25 {
		t.Fatalf("second correction = %+v", got)
	}
}

func TestCorrectionLeavesTheOpenCandleOfALaterBucketUntouched(t *testing.T) {
	n := boot(t, filepath.Join(t.TempDir(), "engine.db"))
	seedMinutes(n, t)
	before := n.openCandle(t, live, "1min")
	n.feed(t, liveTick(1, 3, 30, 5))
	if got := n.openCandle(t, live, "1min"); got != before || got.Close != 40 || !got.Start.Equal(time.Date(2026, 12, 12, 15, 3, 0, 0, time.UTC)) {
		t.Fatalf("open candle %+v, was %+v", got, before)
	}
}

func TestCorrectionRecomputesIndicatorsLikeAFreshReplay(t *testing.T) {
	n := boot(t, filepath.Join(t.TempDir(), "engine.db"))
	n.rule(t, `["`+live+`"]`, `{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":0}}`)
	key := streamIndicators(n.rules.Rules(live))[0].Key
	seedMinutes(n, t)
	before, _ := n.trackedValue(live, key)
	n.feed(t, liveTick(2, 3, 30, 4))
	got, ok := n.trackedValue(live, key)
	want, wantOK := n.freshValue(t, live, key, "1min")
	if !ok || !wantOK || got != want || got == before || got != 12 {
		t.Fatalf("after correction %v %v, fresh replay %v %v, before %v", got, ok, want, wantOK, before)
	}
	n.feed(t, liveTick(3, 3, 40, 50), liveTick(4, 4, 10, 60))
	got, _ = n.trackedValue(live, key)
	if want, _ := n.freshValue(t, live, key, "1min"); got != want {
		t.Fatalf("later value %v, fresh replay %v", got, want)
	}
}

func TestEventForAMissingBucketCreatesAndCorrectsNothing(t *testing.T) {
	n := boot(t, filepath.Join(t.TempDir(), "engine.db"))
	n.feed(t, liveTick(0, 0, 10, 10), liveTick(5, 5, 10, 20))
	before := n.closed(t, live, "1min")
	n.feed(t, liveTick(2, 5, 30, 99))
	after := n.closed(t, live, "1min")
	if len(after) != 1 || after[0] != before[0] {
		t.Fatalf("closed candles %+v, were %+v", after, before)
	}
	if got := n.openCandle(t, live, "1min"); got.Close != 20 || got.High != 20 {
		t.Fatalf("open candle %+v", got)
	}
}

func TestLongerIntervalsKeepOrdinaryUpdatesWhileTheBucketIsOpen(t *testing.T) {
	n := boot(t, filepath.Join(t.TempDir(), "engine.db"))
	seedMinutes(n, t)
	n.feed(t, liveTick(1, 3, 30, 5))
	if got := n.openCandle(t, live, "5min"); got.Low != 5 || got.Close != 5 || got.High != 40 || got.Open != 10 {
		t.Fatalf("5min open candle = %+v", got)
	}
	if len(n.closed(t, live, "5min")) != 0 {
		t.Fatal("a 5min candle was created")
	}
}

func TestLateEventIsStillEvaluatedAndCanFirePriceRules(t *testing.T) {
	n := boot(t, filepath.Join(t.TempDir(), "engine.db"))
	n.rule(t, `["`+live+`"]`, `{"left":{"price":{}},"op":"gt","right":{"value":100}}`)
	seedMinutes(n, t)
	late := liveTick(1, 3, 30, 150)
	n.feed(t, late)
	list, err := n.alerts.List(context.Background(), "u1", time.Time{})
	if err != nil || len(list) != 1 || !list[0].TriggeredAt.Equal(late.At) {
		t.Fatalf("alerts %+v, err %v", list, err)
	}
}

func TestLateEventIndicatorOperandsUseTheCorrectedValues(t *testing.T) {
	n := boot(t, filepath.Join(t.TempDir(), "engine.db"))
	n.rule(t, `["`+live+`"]`, `{"all":[{"left":{"price":{}},"op":"gt","right":{"value":0}},{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"lt","right":{"value":15}}]}`)
	n.ingest.warm[warmKey(live, "1min")] = true
	seedMinutes(n, t)
	if n.alertCount(t) != 0 {
		t.Fatal("rule fired before the correction")
	}
	n.feed(t, liveTick(2, 3, 30, 4))
	if got := n.alertCount(t); got != 1 {
		t.Fatalf("alerts = %d, want the corrected average to satisfy the rule", got)
	}
}

func TestEvalTickNeverCorrectsAClosedCandle(t *testing.T) {
	n := boot(t, filepath.Join(t.TempDir(), "engine.db"))
	n.feed(t, minuteTick("EVAL:A", 0, 10, 10), minuteTick("EVAL:A", 1, 10, 20))
	late := minuteTick("EVAL:A", 2, 10, 99)
	late.Bucket = minuteTick("EVAL:A", 0, 10, 0).Bucket
	n.feed(t, late)
	if got := n.closed(t, "EVAL:A", "1min"); len(got) != 1 || got[0].Close != 10 || got[0].High != 10 {
		t.Fatalf("closed = %+v", got)
	}
}

func TestFailedCorrectionLeavesDatabaseAndMemoryUnchanged(t *testing.T) {
	n := boot(t, filepath.Join(t.TempDir(), "engine.db"))
	rule := n.rule(t, `["`+live+`"]`, `{"left":{"price":{}},"op":"gt","right":{"value":1000}}`)
	seedMinutes(n, t)
	before := n.closed(t, live, "1min")
	late := liveTick(1, 3, 30, 5)
	stale := alertsrepository.Alert{RuleID: rule.RuleID, UserID: "u1", Symbol: live, TriggeredAt: time.Now(), DetectedAt: time.Now(), Vals: `{}`, Firing: 1}
	if err := n.store.WriteTx(context.Background(), func(tx *sql.Tx) error { return n.alerts.Insert(context.Background(), tx, stale) }); err != nil {
		t.Fatal(err)
	}
	late.Price = 5000
	if _, err := n.ingest.Ingest(context.Background(), []Tick{late}); err == nil {
		t.Fatal("ingest must fail")
	}
	after := n.closed(t, live, "1min")
	if len(after) != len(before) || after[1] != before[1] {
		t.Fatalf("closed candles %+v, were %+v", after, before)
	}
	if _, kept := n.ingest.books[live]; kept {
		t.Fatal("in-memory state survived the failed correction")
	}
	if !n.ingest.Last(live).Equal(liveTick(3, 3, 10, 0).At) {
		t.Fatal("stream state moved")
	}
}

func TestCorrectedStateSurvivesReopeningTheStore(t *testing.T) {
	scenario := []Tick{
		liveTick(0, 0, 10, 10), liveTick(1, 1, 10, 20), liveTick(2, 2, 10, 30), liveTick(3, 3, 10, 40),
		liveTick(1, 3, 30, 5), liveTick(4, 4, 10, 15), liveTick(2, 4, 20, 8), liveTick(5, 5, 10, 50),
	}
	condition := `{"left":{"indicator":{"name":"rsi","interval":"1min","time_period":2}},"op":"gt","right":{"value":0}}`
	run := func(split int) ([]Candle, []Candle, float64) {
		path := filepath.Join(t.TempDir(), "engine.db")
		n := boot(t, path)
		n.rule(t, `["`+live+`"]`, condition)
		n.feed(t, scenario[:split]...)
		if split < len(scenario) {
			_ = n.store.Close()
			n = boot(t, path)
			n.feed(t, scenario[split:]...)
		}
		key := streamIndicators(n.rules.Rules(live))[0].Key
		value, _ := n.trackedValue(live, key)
		return n.closed(t, live, "1min"), []Candle{n.openCandle(t, live, "1min"), n.openCandle(t, live, "5min")}, value
	}
	wantClosed, wantOpen, wantValue := run(len(scenario))
	for split := 1; split < len(scenario); split++ {
		closed, open, value := run(split)
		if len(closed) != len(wantClosed) || value != wantValue || open[0] != wantOpen[0] || open[1] != wantOpen[1] {
			t.Fatalf("split %d: closed %+v open %+v value %v; want %+v %+v %v", split, closed, open, value, wantClosed, wantOpen, wantValue)
		}
		for i := range closed {
			if closed[i] != wantClosed[i] {
				t.Fatalf("split %d: candle %d = %+v, want %+v", split, i, closed[i], wantClosed[i])
			}
		}
	}
}
