package service

import (
	"testing"
	"time"

	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
)

func at(h, m, s int) time.Time { return time.Date(2026, 12, 12, h, m, s, 0, time.UTC) }

func TestBucketsAlignToUTC(t *testing.T) {
	b := newBook()
	b.add(1, at(15, 7, 31), false)
	for name, want := range map[string]time.Time{"1min": at(15, 7, 0), "5min": at(15, 5, 0), "1h": at(15, 0, 0)} {
		if got := b.open[name].Start; !got.Equal(want) {
			t.Errorf("%s start %s, want %s", name, got, want)
		}
	}
}

func TestCandleOpensUpdatesAndClosesOnTheFirstTickOfALaterBucket(t *testing.T) {
	b := newBook()
	for _, tick := range []struct {
		price float64
		at    time.Time
	}{{10, at(15, 0, 5)}, {12, at(15, 0, 20)}, {9, at(15, 0, 40)}, {11, at(15, 0, 59)}} {
		if closed, _ := b.add(tick.price, tick.at, false); len(closed) != 0 {
			t.Fatalf("closed early: %+v", closed)
		}
	}
	open := b.open["1min"]
	if open.Open != 10 || open.High != 12 || open.Low != 9 || open.Close != 11 {
		t.Fatalf("open = %+v", open)
	}
	closed, _ := b.add(20, at(15, 1, 0), false)
	if len(closed) != 1 || closed[0].Interval.Name != "1min" || closed[0].Candle != open {
		t.Fatalf("closed = %+v", closed)
	}
	if got := b.open["1min"]; got.Open != 20 || !got.Start.Equal(at(15, 1, 0)) {
		t.Fatalf("new open = %+v", got)
	}
	if got := b.open["5min"]; got.High != 20 || got.Close != 20 {
		t.Fatalf("5min open = %+v", got)
	}
}

func TestSeveralIntervalsCloseOnTheSameTick(t *testing.T) {
	b := newBook()
	b.add(1, at(15, 59, 59), false)
	closed, _ := b.add(2, at(16, 0, 0), false)
	names := map[string]bool{}
	for _, c := range closed {
		names[c.Interval.Name] = true
	}
	if len(closed) != 3 || !names["1min"] || !names["5min"] || !names["1h"] {
		t.Fatalf("closed = %+v", closed)
	}
}

func TestGapsCreateNoCandles(t *testing.T) {
	b := newBook()
	b.add(1, at(15, 0, 0), false)
	closed, _ := b.add(2, at(15, 30, 0), false)
	for _, c := range closed {
		if c.Interval.Name == "1min" && !c.Candle.Start.Equal(at(15, 0, 0)) {
			t.Fatalf("synthetic candle %+v", c)
		}
	}
	if len(closed) != 2 {
		t.Fatalf("closed = %+v", closed)
	}
}

func TestLateTickJoinsTheOpenCandle(t *testing.T) {
	b := newBook()
	b.add(10, at(15, 5, 10), false)
	if closed, _ := b.add(15, at(15, 4, 59), false); len(closed) != 0 {
		t.Fatalf("late tick closed %+v", closed)
	}
	if got := b.open["1min"]; !got.Start.Equal(at(15, 5, 0)) || got.High != 15 || got.Close != 15 || got.Open != 10 {
		t.Fatalf("open = %+v", got)
	}
}

func indicatorRule(t *testing.T, indicator string) rules.Rule {
	t.Helper()
	rule, err := rules.ParseRule([]byte(`{"symbols":["EVAL:A"],"condition":{"left":{"indicator":` + indicator + `},"op":"gt","right":{"value":0}}}`))
	if err != nil {
		t.Fatal(err)
	}
	return rule
}

func TestStreamIndicatorsAreCollectedOncePerKey(t *testing.T) {
	sma := indicatorRule(t, `{"name":"sma","interval":"1min","time_period":3}`)
	again := indicatorRule(t, `{"name":"sma","interval":"1min","time_period":3}`)
	other := indicatorRule(t, `{"name":"ema","interval":"5min"}`)
	price, err := rules.ParseRule([]byte(`{"symbols":["EVAL:A"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":0}}}`))
	if err != nil {
		t.Fatal(err)
	}
	got := streamIndicators([]rules.Rule{sma, again, other, price})
	if len(got) != 2 || got[0].Key != "indicator:sma/1min?time_period=3" || got[1].Key != "indicator:ema/5min" {
		t.Fatalf("operands = %+v", got)
	}
}

func TestReplayedIndicatorEqualsOneUpdatedCandleByCandle(t *testing.T) {
	op := streamIndicators([]rules.Rule{indicatorRule(t, `{"name":"rsi","interval":"1min","time_period":4,"series_type":"high"}`)})[0]
	var candles []Candle
	for i := 0; i < 30; i++ {
		price := float64(10 + (i*7)%11)
		candles = append(candles, Candle{Start: at(15, i, 0), Open: price, High: price + 1, Low: price - 1, Close: price})
	}
	continuous, _ := newTracked(op)
	for _, c := range candles {
		continuous.feed(c)
	}
	replayed, _ := newTracked(op)
	replayed.replay(candles)
	a, aok := continuous.ind.Value()
	b, bok := replayed.ind.Value()
	if !aok || !bok || a != b {
		t.Fatalf("continuous %v %v, replayed %v %v", a, aok, b, bok)
	}
}

func TestValuesAreOnlyDefinedForWarmTrackedIndicators(t *testing.T) {
	ops := streamIndicators([]rules.Rule{indicatorRule(t, `{"name":"sma","interval":"1min","time_period":2}`)})
	b := newBook()
	tr, _ := newTracked(ops[0])
	b.tracked[ops[0].Key] = tr
	tr.feed(Candle{Close: 4})
	if got := b.values(ops, func(string) bool { return true }); len(got) != 0 {
		t.Fatalf("values before warm-up count = %v", got)
	}
	tr.feed(Candle{Close: 6})
	if got := b.values(ops, func(string) bool { return true }); got[ops[0].Key] != 5 {
		t.Fatalf("values = %v", got)
	}
	if got := b.values(ops, func(string) bool { return false }); len(got) != 0 {
		t.Fatalf("cold pair values = %v", got)
	}
}
