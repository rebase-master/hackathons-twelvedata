package service

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	rulescontroller "github.com/rebase-master/hackathons-twelvedata/app/rules/controller"
	server "github.com/rebase-master/hackathons-twelvedata/app/server/controller"
)

const hotSymbol = "EVAL:HOT"

type load struct {
	*node
	symbols []string
	clock   time.Time
	rng     *rand.Rand
	price   map[string]float64
}

func ruleMix(rng *rand.Rand, i int) string {
	level := fmt.Sprintf("%.2f", 95+rng.Float64()*10)
	leaf := func(op string) string {
		return `{"left":{"price":{}},"op":"` + op + `","right":{"value":` + level + `}}`
	}
	switch i % 10 {
	case 0, 1:
		return leaf("gt")
	case 2, 3:
		return leaf("lt")
	case 4, 5:
		return leaf("crosses_above")
	case 6:
		return leaf("crosses_below")
	case 7, 8:
		return `{"all":[{"any":[` + leaf("gt") + `,` + leaf("lt") + `]},{"all":[` + leaf("crosses_above") + `,{"left":{"value":1},"op":"gt","right":{"value":0}}]}]}`
	}
	return `{"left":{"indicator":{"name":"sma","interval":"1min","time_period":5}},"op":"crosses_above","right":{"value":` + level + `}}`
}

func newLoad(tb testing.TB, symbols, rulesTotal, hotRules int) *load {
	tb.Helper()
	n := boot(tb, filepath.Join(tb.TempDir(), "engine.db"))
	return populate(tb, n, symbols, rulesTotal, hotRules)
}

func populate(tb testing.TB, n *node, symbols, rulesTotal, hotRules int) *load {
	tb.Helper()
	l := &load{node: n, clock: time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC), rng: rand.New(rand.NewSource(1)), price: map[string]float64{}}
	for i := 0; i < symbols; i++ {
		l.symbols = append(l.symbols, fmt.Sprintf("EVAL:S%03d", i))
	}
	ctx := context.Background()
	create := func(i int, symbol string) {
		body := `{"symbols":["` + symbol + `"],"condition":` + ruleMix(l.rng, i) + `}`
		if _, err := n.rules.Create(ctx, fmt.Sprintf("u%03d", i%300), []byte(body)); err != nil {
			tb.Fatal(err)
		}
	}
	for i := 0; i < rulesTotal; i++ {
		create(i, l.symbols[i%symbols])
	}
	for i := 0; i < hotRules; i++ {
		create(i, hotSymbol)
	}
	return l
}

func (l *load) tick(symbol string) Tick {
	p, ok := l.price[symbol]
	if !ok {
		p = 100
	}
	p += l.rng.NormFloat64()
	l.price[symbol] = p
	return Tick{Symbol: symbol, Price: p, At: l.clock, Bucket: l.clock}
}

func (l *load) advance(d time.Duration) { l.clock = l.clock.Add(d) }

func (l *load) totalChanges(tb testing.TB) int64 {
	var n int64
	if err := l.store.Write.QueryRow(`SELECT total_changes()`).Scan(&n); err != nil {
		tb.Fatal(err)
	}
	return n
}

func benchTicks(b *testing.B, symbol string) {
	l := newLoad(b, 300, 5000, 1000)
	ctx := context.Background()
	for i := 0; i < 70; i++ {
		l.advance(time.Second)
		if _, err := l.ingest.Ingest(ctx, []Tick{l.tick(symbol)}); err != nil {
			b.Fatal(err)
		}
	}
	changes := l.totalChanges(b)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l.advance(time.Second)
		if _, err := l.ingest.Ingest(ctx, []Tick{l.tick(symbol)}); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(l.totalChanges(b)-changes)/float64(b.N), "rows/tick")
	b.ReportMetric(float64(len(l.rules.Rules(symbol))), "rules")
}

func BenchmarkTickOrdinarySymbol(b *testing.B) { benchTicks(b, "EVAL:S007") }

func BenchmarkTickHotSymbol(b *testing.B) { benchTicks(b, hotSymbol) }

func heapInUse() uint64 {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapInuse
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	return sorted[int(float64(len(sorted)-1)*p)]
}

func BenchmarkSustainedThreeHundredSymbols(b *testing.B) {
	l := newLoad(b, 300, 5000, 1000)
	ctx := context.Background()
	run := func(seconds int) []time.Duration {
		var each []time.Duration
		for s := 0; s < seconds; s++ {
			for _, symbol := range append(slices.Clone(l.symbols), hotSymbol) {
				l.advance(time.Millisecond)
				start := time.Now()
				if _, err := l.ingest.Ingest(ctx, []Tick{l.tick(symbol)}); err != nil {
					b.Fatal(err)
				}
				each = append(each, time.Since(start))
			}
			l.advance(time.Second - 301*time.Millisecond)
		}
		return each
	}
	run(30)
	heapBefore := heapInUse()
	b.ResetTimer()
	var all []time.Duration
	start := time.Now()
	for i := 0; i < b.N; i++ {
		all = append(all, run(30)...)
	}
	wall := time.Since(start)
	b.StopTimer()
	heapAfter := heapInUse()
	slices.Sort(all)
	b.ReportMetric(float64(wall.Milliseconds())/float64(b.N), "ms/30s-of-ticks")
	b.ReportMetric(float64(percentile(all, 0.5).Microseconds()), "p50-us")
	b.ReportMetric(float64(percentile(all, 0.99).Microseconds()), "p99-us")
	b.ReportMetric(float64(all[len(all)-1].Microseconds()), "max-us")
	b.ReportMetric(float64(heapBefore)/1e6, "heap-before-MB")
	b.ReportMetric(float64(heapAfter)/1e6, "heap-after-MB")
}

func BenchmarkRuleCreationUnderTickLoad(b *testing.B) {
	l := newLoad(b, 300, 5000, 1000)
	h := server.New(slog.New(slog.NewTextHandler(io.Discard, nil)), rulescontroller.New(l.rules).Register)
	ctx, stop := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		pace := time.NewTicker(100 * time.Millisecond)
		defer pace.Stop()
		for round := 0; ; round++ {
			select {
			case <-ctx.Done():
				return
			case <-pace.C:
			}
			batch := make([]Tick, 0, 31)
			for _, symbol := range l.symbols[(round%10)*30 : (round%10)*30+30] {
				l.advance(time.Millisecond)
				batch = append(batch, l.tick(symbol))
			}
			if round%10 == 0 {
				batch = append(batch, l.tick(hotSymbol))
			}
			if _, err := l.ingest.Ingest(ctx, batch); err != nil && ctx.Err() == nil {
				b.Error(err)
				return
			}
		}
	}()
	rng := rand.New(rand.NewSource(2))
	var each []time.Duration
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < 2000; j++ {
			body := `{"symbols":["EVAL:S` + fmt.Sprintf("%03d", j%300) + `","` + hotSymbol + `"],"condition":` + ruleMix(rng, j) + `}`
			rec := httptest.NewRecorder()
			start := time.Now()
			h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/users/load/rules", strings.NewReader(body)))
			each = append(each, time.Since(start))
			if rec.Code != http.StatusCreated {
				b.Fatalf("status %d %s", rec.Code, rec.Body)
			}
		}
	}
	b.StopTimer()
	stop()
	wg.Wait()
	slices.Sort(each)
	b.ReportMetric(float64(percentile(each, 0.5).Microseconds()), "p50-us")
	b.ReportMetric(float64(percentile(each, 0.99).Microseconds()), "p99-us")
	b.ReportMetric(float64(each[len(each)-1].Microseconds()), "max-us")
}

func BenchmarkIndexUpdatePerCreation(b *testing.B) {
	l := newLoad(b, 300, 5000, 1000)
	rng := rand.New(rand.NewSource(3))
	body := []byte(`{"symbols":["` + hotSymbol + `"],"condition":` + ruleMix(rng, 0) + `}`)
	ctx := context.Background()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := l.rules.Create(ctx, "u", body); err != nil {
			b.Fatal(err)
		}
	}
}
