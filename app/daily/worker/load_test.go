package worker

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	marketdata "github.com/rebase-master/hackathons-twelvedata/app/marketdata/service"
)

const (
	loadUsers  = 300
	loadRules  = 3000
	fieldEvery = 5
)

var (
	rsiParams = []string{
		`"time_period":14`,
		`"time_period":7`,
		`"time_period":21`,
		`"time_period":14,"series_type":"open"`,
	}
	smaPeriods  = []int{20, 50, 200}
	fieldPaths  = []string{"statistics.valuations_metrics.trailing_pe", "earnings.earnings.0.surprise_prc", "income_statement.income_statement.0.gross_profit"}
	fieldLimits = []float64{20, 0, 20000}
)

func rsiOperand(i int) string {
	return fmt.Sprintf(`{"indicator":{"name":"rsi","interval":"1day",%s}}`, rsiParams[i%len(rsiParams)])
}

func smaOperand(i int) string {
	return fmt.Sprintf(`{"indicator":{"name":"sma","interval":"1day","time_period":%d}}`, smaPeriods[i%len(smaPeriods)])
}

func leaf(left, op, right string) string {
	return fmt.Sprintf(`{"left":%s,"op":%q,"right":%s}`, left, op, right)
}

func constant(i int, low, span float64) string {
	return fmt.Sprintf(`{"value":%.2f}`, low+span*unit("constant", i))
}

func loadCondition(i, every int) string {
	price := `{"price":{}}`
	if i%every == 0 {
		k := (i / every) % len(fieldPaths)
		return leaf(fmt.Sprintf(`{"field":%q}`, fieldPaths[k]), "lt", fmt.Sprintf(`{"value":%v}`, fieldLimits[k]+20*unit("limit", i)))
	}
	switch i % 4 {
	case 0:
		return leaf(rsiOperand(i), "lt", constant(i, 30, 50))
	case 1:
		return leaf(price, "crosses_above", smaOperand(i))
	case 2:
		return fmt.Sprintf(`{"all":[%s,%s]}`, leaf(price, "gt", constant(i, 20, 100)), leaf(rsiOperand(i), "lt", constant(i, 40, 50)))
	}
	nested := fmt.Sprintf(`{"all":[%s,%s]}`, leaf(rsiOperand(i), "gt", constant(i, 20, 40)), leaf(price, "lt", constant(i, 60, 120)))
	return fmt.Sprintf(`{"any":[%s,%s]}`, nested, leaf(price, "crosses_below", smaOperand(i+1)))
}

func loadSymbol(i, every int) string {
	if i%every == 0 {
		return symbolName((i / every) % stockCount)
	}
	return symbolName(i % instrumentSum)
}

type loadRig struct {
	t      *testing.T
	api    *fakeAPI
	clock  *simClock
	h      *harness
	client *marketdata.Client
	in     *instance
}

func newLoadRig(t *testing.T) *loadRig {
	clock := newSimClock()
	api := newFakeAPI(t, clock)
	h := &harness{t: t, path: filepath.Join(t.TempDir(), "engine.db"), server: api.server}
	rig := &loadRig{t: t, api: api, clock: clock, h: h}
	rig.boot()
	return rig
}

func (r *loadRig) boot() {
	store, err := database.Open(r.h.path)
	if err != nil {
		r.t.Fatal(err)
	}
	r.t.Cleanup(func() { _ = store.Close() })
	r.client = marketdata.New(marketdata.Config{
		BaseURL: r.api.server.URL, APIKey: "k", Now: r.clock.Now, BatchWindow: 5 * time.Millisecond,
		Limiter: marketdata.NewTimedLimiter(creditsPerMin, r.clock.Now, r.clock.Sleep),
	})
	r.in = r.h.startWith(store, r.client)
}

func (r *loadRig) restart() {
	_ = r.in.store.Close()
	r.boot()
}

func (r *loadRig) populate(count, every int) {
	for i := 0; i < count; i++ {
		body := fmt.Sprintf(`{"symbols":[%q],"condition":%s}`, loadSymbol(i, every), loadCondition(i, every))
		if _, err := r.in.rules.Create(context.Background(), fmt.Sprintf("u%03d", i%loadUsers), []byte(body)); err != nil {
			r.t.Fatalf("rule %d: %v", i, err)
		}
	}
}

func (r *loadRig) alertCount() int {
	total := 0
	for u := 0; u < loadUsers; u++ {
		list, err := r.in.alerts.List(context.Background(), fmt.Sprintf("u%03d", u), time.Time{})
		if err != nil {
			r.t.Fatal(err)
		}
		total += len(list)
	}
	return total
}

func (r *loadRig) sweep() (time.Duration, usage) {
	started := r.clock.Now()
	r.in.worker.Sweep(context.Background())
	return r.clock.Now().Sub(started), r.api.usage()
}

func heapMiB() uint64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc >> 20
}

func TestLoadFirstPassStaysWithinTheCreditLimit(t *testing.T) {
	if testing.Short() {
		t.Skip("load run")
	}
	rig := newLoadRig(t)
	rig.populate(loadRules, fieldEvery)
	took, first := rig.sweep()
	alerts := rig.alertCount()
	heap := heapMiB()
	t.Logf("heap after the first pass: %d MiB", heap)
	if heap > 300 {
		t.Fatalf("heap after the first pass = %d MiB, the 512 MiB machine would not hold the cache of %d instruments", heap, instrumentSum)
	}
	t.Logf("first pass: %d requests (%s), 429s %d, peak %d credits/min, per minute %s, simulated time %s, alerts %d",
		first.requests, first.endpoints(), first.limited, first.peakMinute, first.minutes(rig.clock.base), took.Round(time.Second), alerts)
	if first.limited != 0 || first.peakMinute > creditsPerMin {
		t.Fatalf("limit broken: 429s %d, peak %d", first.limited, first.peakMinute)
	}
	if candles, ceiling := first.byEndpoint["time_series"], (instrumentSum+119)/120+2; candles > ceiling {
		t.Fatalf("candle batches = %d, want at most %d for %d instruments", candles, ceiling, instrumentSum)
	}
	if alerts == 0 {
		t.Fatal("no alert fired")
	}
	_, second := rig.sweep()
	t.Logf("second pass: %d new requests, alerts %d", second.requests-first.requests, rig.alertCount())
	if second.requests != first.requests {
		t.Fatalf("second pass spent credits: %d", second.requests-first.requests)
	}
	rig.restart()
	_, third := rig.sweep()
	t.Logf("restart pass (cold cache): %d requests, alerts %d", third.requests-second.requests, rig.alertCount())
	if rig.alertCount() != alerts {
		t.Fatalf("restart changed alerts: %d -> %d", alerts, rig.alertCount())
	}
}

func TestLoadCreditsSpentByAnotherProcessPauseUntilTheNextMinute(t *testing.T) {
	if testing.Short() {
		t.Skip("load run")
	}
	baseline := newLoadRig(t)
	baseline.populate(loadRules, fieldEvery)
	baseline.sweep()
	want := baseline.alertCount()

	rig := newLoadRig(t)
	rig.api.hideCredits = true
	rig.api.steal(0, 400)
	rig.populate(loadRules, fieldEvery)
	_, first := rig.sweep()
	t.Logf("with 400 credits spent elsewhere: %d requests, %d answered 429, per minute %s, alerts %d (baseline %d)",
		first.requests, first.limited, first.minutes(rig.clock.base), rig.alertCount(), want)
	if first.limited == 0 {
		t.Fatal("the provider never answered 429, the scenario did not run")
	}
	if late := rig.api.requestsAfterFirstLimit(10 * time.Second); late != 0 {
		t.Fatalf("%d requests were sent in the same minute after the 429", late)
	}
	if got := rig.alertCount(); got != want {
		t.Fatalf("alerts = %d, want %d: an evaluation was lost or repeated", got, want)
	}
	_, second := rig.sweep()
	if second.requests != first.requests || rig.alertCount() != want {
		t.Fatalf("second pass changed state: %d requests, %d alerts", second.requests-first.requests, rig.alertCount())
	}
}
