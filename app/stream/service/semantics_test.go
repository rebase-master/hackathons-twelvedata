package service

import (
	"path/filepath"
	"testing"
	"time"
)

func TestCrossingRuleFiresOnceOnTheTickThatClosesTheCrossingCandle(t *testing.T) {
	h := newHarness(t)
	rule := h.rule(`["EVAL:A"]`, `{"all":[
		{"left":{"indicator":{"name":"rsi","interval":"1min","time_period":2}},"op":"crosses_above","right":{"value":50}},
		{"left":{"price":{}},"op":"gt","right":{"value":5}}
	]}`)
	closes := []float64{10, 9, 8, 12, 7, 20, 6, 30}
	for minute, price := range closes {
		h.feed(minuteTick("EVAL:A", minute, 0, price), minuteTick("EVAL:A", minute, 30, price))
	}
	var got []time.Time
	for _, a := range h.fired() {
		if a.RuleID != rule.RuleID {
			t.Fatalf("alert of another rule %+v", a)
		}
		got = append(got, a.TriggeredAt)
	}
	want := []time.Time{minuteTick("EVAL:A", 4, 0, 0).At, minuteTick("EVAL:A", 6, 0, 0).At}
	if len(got) != len(want) || !got[0].Equal(want[0]) || !got[1].Equal(want[1]) {
		t.Fatalf("triggered at %v, want %v", got, want)
	}
}

func TestUndefinedIndicatorMakesEveryComparisonFalse(t *testing.T) {
	h := newHarness(t)
	sma := `{"indicator":{"name":"sma","interval":"1min","time_period":3}}`
	for _, op := range []string{"gt", "gte", "lt", "lte", "crosses_above", "crosses_below"} {
		h.rule(`["EVAL:A"]`, `{"left":`+sma+`,"op":"`+op+`","right":{"value":10}}`)
	}
	h.rule(`["EVAL:A"]`, `{"all":[{"left":`+sma+`,"op":"lt","right":{"value":10}},{"left":{"value":1},"op":"gt","right":{"value":0}}]}`)
	anyRule := h.rule(`["EVAL:A"]`, `{"any":[{"left":`+sma+`,"op":"lt","right":{"value":10}},{"left":{"value":1},"op":"gt","right":{"value":0}}]}`)
	h.feed(minuteTick("EVAL:A", 0, 0, 5), minuteTick("EVAL:A", 0, 30, 5), minuteTick("EVAL:A", 1, 0, 5), minuteTick("EVAL:A", 2, 0, 5))
	list := h.fired()
	if len(list) != 1 || list[0].RuleID != anyRule.RuleID {
		t.Fatalf("alerts = %+v, want only the any rule with a true sibling", list)
	}
}

func TestCrossingNeedsTwoDefinedValues(t *testing.T) {
	h := newHarness(t)
	h.rule(`["EVAL:A","EVAL:B","EVAL:C"]`, `{"left":{"indicator":{"name":"sma","interval":"1min","time_period":3}},"op":"crosses_above","right":{"value":10}}`)
	h.rule(`["EVAL:A","EVAL:B","EVAL:C"]`, `{"left":{"indicator":{"name":"sma","interval":"1min","time_period":3}},"op":"crosses_below","right":{"value":30}}`)
	series := map[string][]float64{"EVAL:A": {20, 20, 20, 20, 20, 20, 20}, "EVAL:B": {5, 5, 5, 40, 40, 40, 40}, "EVAL:C": {50, 50, 50, 50, 5, 5, 5}}
	for minute := 0; minute < 7; minute++ {
		for _, symbol := range []string{"EVAL:A", "EVAL:B", "EVAL:C"} {
			h.feed(minuteTick(symbol, minute, 0, series[symbol][minute]))
		}
		fired := h.symbolsFired()
		switch {
		case minute <= 3 && len(fired) != 0:
			t.Fatalf("minute %d: %v, a first defined value must not be a crossing", minute, fired)
		case minute == 4 && (fired["EVAL:B"] != 1 || len(fired) != 1):
			t.Fatalf("minute 4: %v, want the second defined candle to cross above for EVAL:B", fired)
		}
	}
	if fired := h.symbolsFired(); fired["EVAL:B"] != 1 || fired["EVAL:C"] != 1 || len(fired) != 2 {
		t.Fatalf("fired = %v", fired)
	}
}

func TestGapsCreateNoCandlesForAnyInterval(t *testing.T) {
	cases := []struct {
		interval string
		first    time.Time
		second   time.Time
	}{
		{"1min", minuteTick("EVAL:A", 0, 0, 0).At, minuteTick("EVAL:A", 3, 0, 0).At},
		{"5min", minuteTick("EVAL:A", 0, 0, 0).At, minuteTick("EVAL:A", 13, 0, 0).At},
		{"1h", minuteTick("EVAL:A", 0, 0, 0).At, minuteTick("EVAL:A", 0, 0, 0).At.Add(3 * time.Hour)},
	}
	for _, tc := range cases {
		t.Run(tc.interval, func(t *testing.T) {
			n := boot(t, filepath.Join(t.TempDir(), "engine.db"))
			n.feed(t, Tick{Symbol: "EVAL:A", Price: 1, At: tc.first, Bucket: tc.first}, Tick{Symbol: "EVAL:A", Price: 2, At: tc.second, Bucket: tc.second})
			closed := n.closed(t, "EVAL:A", tc.interval)
			if len(closed) != 1 || !closed[0].Start.Equal(tc.first.Truncate(map[string]time.Duration{"1min": time.Minute, "5min": 5 * time.Minute, "1h": time.Hour}[tc.interval])) {
				t.Fatalf("closed = %+v", closed)
			}
			if open := n.openCandle(t, "EVAL:A", tc.interval); open.Open != 2 {
				t.Fatalf("open = %+v", open)
			}
		})
	}
}

func TestIndicatorCountsOnlyRealCandlesAcrossGaps(t *testing.T) {
	h := newHarness(t)
	h.rule(`["EVAL:A"]`, `{"left":{"indicator":{"name":"sma","interval":"1min","time_period":2}},"op":"gt","right":{"value":0}}`)
	h.feed(minuteTick("EVAL:A", 0, 0, 5), minuteTick("EVAL:A", 3, 0, 5))
	if got := h.fired(); len(got) != 0 {
		t.Fatalf("alerts %+v after one real candle across a gap", got)
	}
	h.feed(minuteTick("EVAL:A", 7, 0, 5))
	if got := h.fired(); len(got) != 1 || !got[0].TriggeredAt.Equal(minuteTick("EVAL:A", 7, 0, 0).At) {
		t.Fatalf("alerts %+v, want the first defined value once two real candles closed", got)
	}
}
