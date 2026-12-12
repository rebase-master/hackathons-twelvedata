package service

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const testKey = "secret-key-123"

type upstream struct {
	t       *testing.T
	calls   atomic.Int64
	mu      sync.Mutex
	queries []url.Values
	handler func(w http.ResponseWriter, q url.Values)
	server  *httptest.Server
}

func newUpstream(t *testing.T, handler func(w http.ResponseWriter, q url.Values)) *upstream {
	u := &upstream{t: t, handler: handler}
	u.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.calls.Add(1)
		q := r.URL.Query()
		if q.Get("apikey") != testKey {
			t.Errorf("apikey missing from request")
		}
		u.mu.Lock()
		u.queries = append(u.queries, q)
		u.mu.Unlock()
		u.handler(w, q)
	}))
	t.Cleanup(u.server.Close)
	return u
}

func (u *upstream) client(clock *fakeClock) *Client {
	limiter := NewLimiter(610, clock.Now)
	limiter.wait = clock.Wait
	return New(Config{BaseURL: u.server.URL, APIKey: testKey, Now: clock.Now, Limiter: limiter, BatchWindow: 20 * time.Millisecond})
}

func seriesBody(symbol string, rows ...string) string {
	return fmt.Sprintf(`{"meta":{"symbol":%q,"interval":"1day","type":"Common Stock"},"values":[%s],"status":"ok"}`, symbol, strings.Join(rows, ","))
}

func row(date, close string) string {
	return fmt.Sprintf(`{"datetime":%q,"open":"1.5","high":"2","low":"1","close":%q}`, date, close)
}

var dailyParams = url.Values{"interval": {"1day"}, "outputsize": {"400"}}

func echoSeries(w http.ResponseWriter, q url.Values) {
	symbols := strings.Split(q.Get("symbol"), ",")
	if len(symbols) == 1 {
		fmt.Fprint(w, seriesBody(symbols[0], row("2026-12-11", "2.5"), row("2026-12-10", "1.25")))
		return
	}
	parts := make([]string, len(symbols))
	for i, s := range symbols {
		parts[i] = fmt.Sprintf("%q:%s", s, seriesBody(s, row("2026-12-11", "2.5")))
	}
	fmt.Fprintf(w, "{%s}", strings.Join(parts, ","))
}

func TestSeriesParsesNumbersAndOrdersOldestFirst(t *testing.T) {
	up := newUpstream(t, echoSeries)
	got, err := up.client(newClock()).Series(context.Background(), "time_series", "AAPL", dailyParams)
	if err != nil {
		t.Fatal(err)
	}
	if got.Type != "Common Stock" || len(got.Rows) != 2 {
		t.Fatalf("unexpected series %+v", got)
	}
	if got.Rows[0].Date != "2026-12-10" || got.Rows[0].Values.Value("close") != 1.25 || got.Rows[1].Values.Value("open") != 1.5 {
		t.Fatalf("rows = %+v", got.Rows)
	}
}

func TestSeriesIsCachedUntilNextUTCMidnight(t *testing.T) {
	up := newUpstream(t, echoSeries)
	clock := newClock()
	client := up.client(clock)
	for i := 0; i < 3; i++ {
		if _, err := client.Series(context.Background(), "time_series", "AAPL", dailyParams); err != nil {
			t.Fatal(err)
		}
	}
	if up.calls.Load() != 1 {
		t.Fatalf("upstream calls = %d, want 1", up.calls.Load())
	}
	clock.mu.Lock()
	clock.now = time.Date(2026, 12, 13, 0, 0, 1, 0, time.UTC)
	clock.mu.Unlock()
	if _, err := client.Series(context.Background(), "time_series", "AAPL", dailyParams); err != nil {
		t.Fatal(err)
	}
	if up.calls.Load() != 2 {
		t.Fatalf("upstream calls = %d, want 2 after midnight", up.calls.Load())
	}
}

func TestConcurrentIdenticalRequestsShareOneCall(t *testing.T) {
	up := newUpstream(t, echoSeries)
	client := up.client(newClock())
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := client.Series(context.Background(), "time_series", "AAPL", dailyParams); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if up.calls.Load() != 1 {
		t.Fatalf("upstream calls = %d, want 1", up.calls.Load())
	}
}

func TestSymbolsAreBatchedIntoOneRequest(t *testing.T) {
	up := newUpstream(t, func(w http.ResponseWriter, q url.Values) {
		fmt.Fprintf(w, `{"AAPL":%s,"NOPE":{"code":404,"message":"symbol not found","status":"error"},"MSFT":%s}`,
			seriesBody("AAPL", row("2026-12-11", "10")), seriesBody("MSFT", row("2026-12-11", "20")))
	})
	client := up.client(newClock())
	symbols := []string{"AAPL", "NOPE", "MSFT"}
	results := make([]error, len(symbols))
	closes := make([]float64, len(symbols))
	var wg sync.WaitGroup
	for i, symbol := range symbols {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, err := client.Series(context.Background(), "time_series", symbol, dailyParams)
			results[i] = err
			if err == nil {
				closes[i] = s.Rows[0].Values.Value("close")
			}
		}()
	}
	wg.Wait()
	if up.calls.Load() != 1 {
		t.Fatalf("upstream calls = %d, want 1", up.calls.Load())
	}
	if got := strings.Split(up.queries[0].Get("symbol"), ","); len(got) != 3 {
		t.Fatalf("symbol param = %q", up.queries[0].Get("symbol"))
	}
	if results[0] != nil || results[2] != nil || closes[0] != 10 || closes[2] != 20 {
		t.Fatalf("good symbols: %v %v", results, closes)
	}
	if !errors.Is(results[1], ErrNoData) {
		t.Fatalf("per-symbol error object must be ErrNoData, got %v", results[1])
	}
}

func TestBatchesAreCappedAt120Symbols(t *testing.T) {
	up := newUpstream(t, echoSeries)
	client := up.client(newClock())
	var wg sync.WaitGroup
	for i := 0; i < 250; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := client.Series(context.Background(), "time_series", fmt.Sprintf("S%d", i), dailyParams); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if up.calls.Load() != 3 {
		t.Fatalf("upstream calls = %d, want 3", up.calls.Load())
	}
	for _, q := range up.queries {
		if n := len(strings.Split(q.Get("symbol"), ",")); n > 120 {
			t.Fatalf("batch of %d symbols", n)
		}
	}
}

func TestDifferentParametersAreNotBatched(t *testing.T) {
	up := newUpstream(t, echoSeries)
	client := up.client(newClock())
	var wg sync.WaitGroup
	for _, endpoint := range []string{"rsi", "sma"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := client.Series(context.Background(), endpoint, "AAPL", dailyParams); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if up.calls.Load() != 2 {
		t.Fatalf("upstream calls = %d, want 2", up.calls.Load())
	}
}

func TestErrorBodiesAreNoDataAndCached(t *testing.T) {
	bodies := []struct {
		name   string
		status int
		body   string
	}{
		{"plain text 404", 404, "404 page not found"},
		{"json 400", 400, `{"code":400,"message":"bad period","status":"error"}`},
		{"json 200 error", 200, `{"code":404,"message":"nope","status":"error"}`},
	}
	for _, tt := range bodies {
		t.Run(tt.name, func(t *testing.T) {
			up := newUpstream(t, func(w http.ResponseWriter, _ url.Values) {
				w.WriteHeader(tt.status)
				fmt.Fprint(w, tt.body)
			})
			client := up.client(newClock())
			for i := 0; i < 2; i++ {
				if _, err := client.Series(context.Background(), "rsi", "AAPL", dailyParams); !errors.Is(err, ErrNoData) {
					t.Fatalf("err = %v, want ErrNoData", err)
				}
			}
			if up.calls.Load() != 1 {
				t.Fatalf("upstream calls = %d, want 1: errors cost credits and are cached", up.calls.Load())
			}
		})
	}
}

func TestServerErrorsAreNotCached(t *testing.T) {
	up := newUpstream(t, func(w http.ResponseWriter, _ url.Values) { w.WriteHeader(http.StatusBadGateway) })
	client := up.client(newClock())
	for i := 0; i < 2; i++ {
		_, err := client.Series(context.Background(), "time_series", "AAPL", dailyParams)
		if err == nil || errors.Is(err, ErrNoData) {
			t.Fatalf("err = %v", err)
		}
	}
	if up.calls.Load() != 2 {
		t.Fatalf("upstream calls = %d, want 2", up.calls.Load())
	}
}

func TestRateLimitWaitsForNextMinuteBeforeRetry(t *testing.T) {
	var attempts atomic.Int64
	clock := newClock()
	up := newUpstream(t, func(w http.ResponseWriter, q url.Values) {
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			fmt.Fprint(w, `{"code":429,"message":"limit","status":"error"}`)
			return
		}
		if clock.Now().Second() != 0 {
			t.Errorf("retried at %v, before the next minute", clock.Now())
		}
		echoSeries(w, q)
	})
	if _, err := up.client(clock).Series(context.Background(), "time_series", "AAPL", dailyParams); err != nil {
		t.Fatal(err)
	}
	if attempts.Load() != 2 || len(clock.waits) != 1 {
		t.Fatalf("attempts %d waits %v", attempts.Load(), clock.waits)
	}
}

func TestRateLimitInsideBodyWithOKStatus(t *testing.T) {
	var attempts atomic.Int64
	clock := newClock()
	up := newUpstream(t, func(w http.ResponseWriter, q url.Values) {
		if attempts.Add(1) == 1 {
			fmt.Fprint(w, `{"code": 429, "message":"limit","status":"error"}`)
			return
		}
		echoSeries(w, q)
	})
	if _, err := up.client(clock).Series(context.Background(), "time_series", "AAPL", dailyParams); err != nil {
		t.Fatal(err)
	}
	if attempts.Load() != 2 {
		t.Fatalf("attempts %d", attempts.Load())
	}
}

func TestRateLimitGivesUpAfterThreeAttempts(t *testing.T) {
	up := newUpstream(t, func(w http.ResponseWriter, _ url.Values) { w.WriteHeader(http.StatusTooManyRequests) })
	_, err := up.client(newClock()).Series(context.Background(), "time_series", "AAPL", dailyParams)
	if err == nil || errors.Is(err, ErrNoData) || up.calls.Load() != 3 {
		t.Fatalf("err %v calls %d", err, up.calls.Load())
	}
}

func TestCreditsLeftHeaderCorrectsTheLimiter(t *testing.T) {
	clock := newClock()
	up := newUpstream(t, func(w http.ResponseWriter, q url.Values) {
		w.Header().Set("Api-Credits-Left", "0")
		echoSeries(w, q)
	})
	client := up.client(clock)
	if _, err := client.Series(context.Background(), "time_series", "AAPL", dailyParams); err != nil {
		t.Fatal(err)
	}
	if _, err := client.Series(context.Background(), "time_series", "MSFT", dailyParams); err != nil {
		t.Fatal(err)
	}
	if len(clock.waits) != 1 {
		t.Fatalf("second request must wait for the next minute: %v", clock.waits)
	}
}

func TestAPIKeyNeverLeaks(t *testing.T) {
	up := newUpstream(t, echoSeries)
	client := up.client(newClock())
	up.server.Close()
	_, err := client.Series(context.Background(), "time_series", "AAPL", dailyParams)
	if err == nil || strings.Contains(err.Error(), testKey) {
		t.Fatalf("err = %v", err)
	}
	if strings.Contains(cacheKey("time_series", dailyParams, "AAPL"), "apikey") {
		t.Fatal("cache key contains the API key")
	}
}

func TestIntradayForcesUTCAndDropsFormingBar(t *testing.T) {
	clock := newClock()
	up := newUpstream(t, func(w http.ResponseWriter, q url.Values) {
		if q.Get("timezone") != "UTC" {
			t.Errorf("timezone = %q", q.Get("timezone"))
		}
		fmt.Fprint(w, seriesBody("EUR/USD", row("2026-12-12 10:00:00", "3"), row("2026-12-12 09:55:00", "2"), row("2026-12-12 09:50:00", "1")))
	})
	got, err := up.client(clock).Series(context.Background(), "time_series", "EUR/USD", url.Values{"interval": {"5min"}, "outputsize": {"10"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Rows) != 2 || got.Rows[1].Date != "2026-12-12 09:55:00" {
		t.Fatalf("rows = %+v", got.Rows)
	}
}

func TestSeriesHonoursContext(t *testing.T) {
	release := make(chan struct{})
	up := newUpstream(t, func(w http.ResponseWriter, q url.Values) {
		<-release
		echoSeries(w, q)
	})
	defer close(release)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := up.client(newClock()).Series(ctx, "time_series", "AAPL", dailyParams); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
}

func TestDocumentIsDecodedCachedAndShared(t *testing.T) {
	up := newUpstream(t, func(w http.ResponseWriter, q url.Values) {
		if q.Get("symbol") != "AAPL" {
			t.Errorf("symbol = %q", q.Get("symbol"))
		}
		fmt.Fprint(w, `{"meta":{"symbol":"AAPL"},"earnings":[{"surprise_prc":6.06}],"status":"ok"}`)
	})
	client := up.client(newClock())
	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			doc, err := client.Document(context.Background(), "earnings", "AAPL")
			if err != nil {
				t.Error(err)
				return
			}
			rows := doc.(map[string]any)["earnings"].([]any)
			if rows[0].(map[string]any)["surprise_prc"] != 6.06 {
				t.Errorf("doc = %v", doc)
			}
		}()
	}
	wg.Wait()
	if _, err := client.Document(context.Background(), "earnings", "AAPL"); err != nil {
		t.Fatal(err)
	}
	if up.calls.Load() != 1 {
		t.Fatalf("upstream calls = %d, want 1", up.calls.Load())
	}
}

func TestDocumentErrorBodiesAreNoDataAndCached(t *testing.T) {
	up := newUpstream(t, func(w http.ResponseWriter, _ url.Values) {
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `{"code":404,"message":"No earning were found","status":"error"}`)
	})
	client := up.client(newClock())
	for i := 0; i < 2; i++ {
		if _, err := client.Document(context.Background(), "earnings", "EUR/USD"); !errors.Is(err, ErrNoData) {
			t.Fatalf("err = %v", err)
		}
	}
	if up.calls.Load() != 1 {
		t.Fatalf("upstream calls = %d, want 1", up.calls.Load())
	}
}

func TestDocumentExpiresAfterTwelveHours(t *testing.T) {
	up := newUpstream(t, func(w http.ResponseWriter, _ url.Values) { fmt.Fprint(w, `{"statistics":{},"status":"ok"}`) })
	clock := newClock()
	client := up.client(clock)
	_, _ = client.Document(context.Background(), "statistics", "AAPL")
	clock.mu.Lock()
	clock.now = clock.now.Add(13 * time.Hour)
	clock.mu.Unlock()
	_, _ = client.Document(context.Background(), "statistics", "AAPL")
	if up.calls.Load() != 2 {
		t.Fatalf("upstream calls = %d, want 2", up.calls.Load())
	}
}

func TestInteractiveCallPromotesTheBackgroundCallItJoins(t *testing.T) {
	clock := newClock()
	up := newUpstream(t, echoSeries)
	waiting := make(chan struct{}, 1)
	gate := make(chan struct{})
	var sleeps atomic.Int32
	limiter := NewTimedLimiter(10, clock.Now, func(ctx context.Context, d time.Duration) error {
		sleeps.Add(1)
		select {
		case waiting <- struct{}{}:
		default:
		}
		select {
		case <-gate:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	for i := 0; i < 9; i++ {
		if err := limiter.Acquire(context.Background(), background); err != nil {
			t.Fatal(err)
		}
	}
	client := New(Config{BaseURL: up.server.URL, APIKey: testKey, Now: clock.Now, Limiter: limiter, BatchWindow: time.Millisecond})
	done := make(chan error, 2)
	go func() {
		_, err := client.Series(Background(context.Background()), "time_series", "AAPL", dailyParams)
		done <- err
	}()
	<-waiting
	go func() {
		_, err := client.Series(context.Background(), "time_series", "AAPL", dailyParams)
		done <- err
	}()
	key := cacheKey("time_series", dailyParams, "AAPL")
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		client.mu.Lock()
		promoted := client.inflight[key].urgent.Load()
		client.mu.Unlock()
		if promoted {
			break
		}
	}
	close(gate)
	for i := 0; i < 2; i++ {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	if sleeps.Load() != 1 || up.calls.Load() != 1 {
		t.Fatalf("sleeps %d calls %d: the promoted call must use the reserve without waiting for the next minute", sleeps.Load(), up.calls.Load())
	}
}

func TestSeriesFetchedLateInTheDayExpiresAtMidnightNotAfter24Hours(t *testing.T) {
	up := newUpstream(t, echoSeries)
	clock := newClock()
	clock.set(time.Date(2026, 12, 12, 23, 0, 0, 0, time.UTC))
	client := up.client(clock)
	fetch := func() {
		if _, err := client.Series(context.Background(), "time_series", "AAPL", dailyParams); err != nil {
			t.Fatal(err)
		}
	}
	fetch()
	clock.set(time.Date(2026, 12, 12, 23, 59, 59, 0, time.UTC))
	fetch()
	if up.calls.Load() != 1 {
		t.Fatalf("calls = %d, want 1 before the daily close", up.calls.Load())
	}
	clock.set(time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC))
	fetch()
	if up.calls.Load() != 2 {
		t.Fatalf("calls = %d, want 2 at the next daily close, not 24 hours after the first fetch", up.calls.Load())
	}
}

func TestFailedSymbolInsideABatchIsNotAskedAgain(t *testing.T) {
	up := newUpstream(t, func(w http.ResponseWriter, q url.Values) {
		fmt.Fprintf(w, `{"AAPL":%s,"NOPE":{"code":404,"message":"symbol not found","status":"error"}}`, seriesBody("AAPL", row("2026-12-11", "10")))
	})
	client := up.client(newClock())
	var wg sync.WaitGroup
	for _, symbol := range []string{"AAPL", "NOPE"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = client.Series(context.Background(), "time_series", symbol, dailyParams)
		}()
	}
	wg.Wait()
	for i := 0; i < 5; i++ {
		if _, err := client.Series(context.Background(), "time_series", "NOPE", dailyParams); !errors.Is(err, ErrNoData) {
			t.Fatalf("err = %v", err)
		}
	}
	if up.calls.Load() != 1 {
		t.Fatalf("calls = %d, want 1: the failed symbol is cached until the daily close", up.calls.Load())
	}
}

func TestExpiredEntriesAreSweptSoMemoryDoesNotGrowWithDays(t *testing.T) {
	up := newUpstream(t, echoSeries)
	clock := newClock()
	client := up.client(clock)
	for day := 0; day < 5; day++ {
		for i := 0; i < 20; i++ {
			if _, err := client.Series(context.Background(), "time_series", fmt.Sprintf("S%d", i), dailyParams); err != nil {
				t.Fatal(err)
			}
		}
		clock.mu.Lock()
		clock.now = clock.now.Add(24 * time.Hour)
		clock.mu.Unlock()
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	if len(client.cache) > 40 {
		t.Fatalf("cache holds %d entries after 5 days of 20 symbols", len(client.cache))
	}
}
