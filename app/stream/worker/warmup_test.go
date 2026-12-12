package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	marketdata "github.com/rebase-master/hackathons-twelvedata/app/marketdata/service"
	stream "github.com/rebase-master/hackathons-twelvedata/app/stream/service"
)

var warmNow = time.Date(2026, 12, 12, 15, 7, 30, 0, time.UTC)

type restServer struct {
	mu      sync.Mutex
	queries []string
	url     string
}

func newRESTServer(t *testing.T) *restServer {
	t.Helper()
	r := &restServer{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		q := req.URL.Query()
		symbols := strings.Split(q.Get("symbol"), ",")
		sorted := slices.Sorted(slices.Values(symbols))
		r.mu.Lock()
		r.queries = append(r.queries, strings.Join(sorted, ",")+" "+q.Get("interval")+" "+q.Get("outputsize")+" "+q.Get("timezone"))
		r.mu.Unlock()
		body := map[string]any{}
		for _, symbol := range symbols {
			body[symbol] = seriesDoc()
		}
		if len(symbols) == 1 {
			_ = json.NewEncoder(w).Encode(seriesDoc())
			return
		}
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(srv.Close)
	r.url = srv.URL
	return r
}

func (r *restServer) calls() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string{}, r.queries...)
}

func seriesDoc() map[string]any {
	var values []map[string]string
	for start := warmNow.Truncate(5 * time.Minute); start.After(warmNow.Add(-4 * time.Hour)); start = start.Add(-5 * time.Minute) {
		price := 100 + float64(start.Minute()%15)
		values = append(values, map[string]string{
			"datetime": start.Format("2006-01-02 15:04:05"), "open": fmt.Sprint(price), "high": fmt.Sprint(price + 1),
			"low": fmt.Sprint(price - 1), "close": fmt.Sprint(price),
		})
	}
	return map[string]any{"meta": map[string]string{"symbol": "X", "interval": "5min"}, "values": values, "status": "ok"}
}

func newWarmup(t *testing.T, h *harness) (*Warmup, *restServer) {
	t.Helper()
	rest := newRESTServer(t)
	client := marketdata.New(marketdata.Config{BaseURL: rest.url, APIKey: "k", BatchWindow: 20 * time.Millisecond, Now: func() time.Time { return warmNow }})
	return NewWarmup(client, h.ingest, h.rules, slog.New(slog.NewTextHandler(io.Discard, nil))), rest
}

const rsiPositive = `{"left":{"indicator":{"name":"rsi","interval":"5min"}},"op":"gt","right":{"value":0}}`

func (h *harness) candleCount(symbol, interval string) (count int, newest string) {
	h.t.Helper()
	err := h.store.Read.QueryRow(`SELECT COUNT(*), COALESCE(MAX(start), '') FROM candles WHERE symbol = ? AND interval = ?`, symbol, interval).Scan(&count, &newest)
	if err != nil {
		h.t.Fatal(err)
	}
	return count, newest
}

func (h *harness) ingestTick(symbol string, at time.Time, price float64) {
	h.t.Helper()
	minute := at.Truncate(time.Minute)
	if _, err := h.ingest.Ingest(context.Background(), []stream.Tick{{Symbol: symbol, Price: price, At: at, Bucket: minute}}); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) alertCount() int {
	h.t.Helper()
	list, err := h.alerts.List(context.Background(), "u1", time.Time{})
	if err != nil {
		h.t.Fatal(err)
	}
	return len(list)
}

func TestWarmupFetchesOneBatchAndMakesIndicatorsDefined(t *testing.T) {
	h := start(t, time.Hour, noon)
	h.rule(`["BTC/USD","ETH/USD","EVAL:A"]`, rsiPositive)
	h.rule(`["XAU/USD"]`, `{"left":{"price":{}},"op":"gt","right":{"value":0}}`)
	w, rest := newWarmup(t, h)
	before := h.alertCount()

	h.ingestTick("ETH/USD", warmNow.Add(-30*time.Second), 105)
	if got := h.alertCount(); got != before {
		t.Fatal("indicator defined before warm-up")
	}
	if failed := w.Sweep(context.Background()); failed {
		t.Fatal("sweep failed")
	}
	calls := rest.calls()
	if len(calls) != 1 || calls[0] != "BTC/USD,ETH/USD 5min 2000 UTC" {
		t.Fatalf("calls = %q", calls)
	}
	count, newest := h.candleCount("ETH/USD", "5min")
	if count != 47 || newest != "2026-12-12T15:00:00.000Z" {
		t.Fatalf("candles = %d, newest %s", count, newest)
	}
	h.ingestTick("ETH/USD", warmNow.Add(-20*time.Second), 106)
	if got := h.alertCount(); got != before+1 {
		t.Fatalf("alerts = %d, want the rsi rule to fire after warm-up", got-before)
	}
	if w.Sweep(context.Background()); len(rest.calls()) != 1 {
		t.Fatalf("warmed pairs fetched again: %q", rest.calls())
	}
}

func TestWarmIgnoresBarsAtOrAfterTheOpenCandle(t *testing.T) {
	h := start(t, time.Hour, noon)
	h.rule(`["BTC/USD"]`, rsiPositive)
	h.ingestTick("BTC/USD", time.Date(2026, 12, 12, 15, 1, 0, 0, time.UTC), 100)
	bars := []stream.Candle{
		{Start: time.Date(2026, 12, 12, 14, 55, 0, 0, time.UTC), Open: 1, High: 1, Low: 1, Close: 1},
		{Start: time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC), Open: 2, High: 2, Low: 2, Close: 2},
	}
	if err := h.ingest.Warm(context.Background(), "BTC/USD", "5min", bars); err != nil {
		t.Fatal(err)
	}
	count, newest := h.candleCount("BTC/USD", "5min")
	if count != 1 || newest != "2026-12-12T14:55:00.000Z" {
		t.Fatalf("candles = %d, newest %s", count, newest)
	}
}
