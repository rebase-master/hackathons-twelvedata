package worker

import (
	"context"
	"fmt"
	"hash/fnv"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	simSpeed       = 30
	creditsPerMin  = 610
	candleDepth    = 400
	stockCount     = 1700
	cryptoCount    = 200
	forexCount     = 100
	instrumentSum  = stockCount + cryptoCount + forexCount
	stockType      = "Common Stock"
	cryptoType     = "Digital Currency"
	forexType      = "Physical Currency"
	rateLimitBody  = `{"code":429,"message":"You have run out of API credits for the current minute.","status":"error"}`
	unknownSymbol  = `{"code":400,"message":"symbol not found","status":"error"}`
	documentStatus = `{"code":403,"message":"not available","status":"error"}`
)

type simClock struct {
	base  time.Time
	start time.Time
}

func newSimClock() *simClock {
	today := time.Now().UTC().Truncate(24 * time.Hour)
	return &simClock{base: today.Add(12 * time.Hour), start: time.Now()}
}

func (c *simClock) Now() time.Time {
	return c.base.Add(time.Since(c.start) * simSpeed)
}

func (c *simClock) Sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d / simSpeed)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type request struct {
	at       time.Time
	endpoint string
	symbols  int
	limited  bool
}

type fakeAPI struct {
	clock       *simClock
	server      *httptest.Server
	mu          sync.Mutex
	perMinute   map[time.Time]int
	stolen      map[time.Time]int
	log         []request
	hideCredits bool
	badSymbols  map[string]bool
}

func newFakeAPI(t *testing.T, clock *simClock) *fakeAPI {
	api := &fakeAPI{clock: clock, perMinute: map[time.Time]int{}, stolen: map[time.Time]int{}, badSymbols: map[string]bool{}}
	api.server = httptest.NewServer(api)
	t.Cleanup(api.server.Close)
	return api
}

func (a *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	endpoint := strings.TrimPrefix(r.URL.Path, "/")
	symbols := strings.Split(r.URL.Query().Get("symbol"), ",")
	if !a.admit(endpoint, len(symbols), w) {
		return
	}
	switch endpoint {
	case "statistics", "earnings", "income_statement":
		fmt.Fprint(w, a.document(endpoint, symbols[0]))
	default:
		fmt.Fprint(w, a.seriesBody(endpoint, symbols, r.URL.Query().Get("outputsize")))
	}
}

func (a *fakeAPI) admit(endpoint string, symbols int, w http.ResponseWriter) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.clock.Now()
	minute := now.Truncate(time.Minute)
	if n, ok := a.stolen[minute]; ok {
		a.perMinute[minute] += n
		delete(a.stolen, minute)
	}
	if a.perMinute[minute] >= creditsPerMin {
		a.log = append(a.log, request{at: now, endpoint: endpoint, symbols: symbols, limited: true})
		w.WriteHeader(http.StatusTooManyRequests)
		fmt.Fprint(w, rateLimitBody)
		return false
	}
	a.perMinute[minute]++
	a.log = append(a.log, request{at: now, endpoint: endpoint, symbols: symbols})
	if !a.hideCredits {
		w.Header().Set("Api-Credits-Used", strconv.Itoa(a.perMinute[minute]))
		w.Header().Set("Api-Credits-Left", strconv.Itoa(creditsPerMin-a.perMinute[minute]))
	}
	return true
}

func (a *fakeAPI) steal(minuteOffset int, credits int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.stolen[a.clock.base.Truncate(time.Minute).Add(time.Duration(minuteOffset)*time.Minute)] = credits
}

func (a *fakeAPI) seriesBody(endpoint string, symbols []string, outputsize string) string {
	depth := candleDepth
	if n, err := strconv.Atoi(outputsize); err == nil {
		depth = min(depth, n)
	}
	parts := make([]string, len(symbols))
	for i, symbol := range symbols {
		parts[i] = strconv.Quote(symbol) + ":" + a.seriesDocument(endpoint, symbol, depth)
	}
	if len(symbols) == 1 {
		return a.seriesDocument(endpoint, symbols[0], depth)
	}
	return "{" + strings.Join(parts, ",") + "}"
}

func instrumentType(symbol string) string {
	switch {
	case strings.HasPrefix(symbol, "C"):
		return cryptoType
	case strings.HasPrefix(symbol, "F"):
		return forexType
	}
	return stockType
}

func unit(parts ...any) float64 {
	h := fnv.New32a()
	fmt.Fprint(h, parts...)
	return float64(h.Sum32()%100000) / 100000
}

func (a *fakeAPI) seriesDocument(endpoint, symbol string, depth int) string {
	if a.badSymbols[symbol] {
		return unknownSymbol
	}
	typ := instrumentType(symbol)
	day := a.clock.base.Truncate(24 * time.Hour)
	rows := make([]string, 0, depth)
	for index := 0; len(rows) < depth; index++ {
		date := day.AddDate(0, 0, -index)
		if typ != cryptoType && (date.Weekday() == time.Saturday || date.Weekday() == time.Sunday) {
			continue
		}
		stamp := date.Format(dateLayout)
		rows = append(rows, fmt.Sprintf(`{"datetime":%q,%s}`, stamp, a.fields(endpoint, symbol, index)))
	}
	return fmt.Sprintf(`{"meta":{"symbol":%q,"type":%q},"values":[%s],"status":"ok"}`, symbol, typ, strings.Join(rows, ","))
}

func (a *fakeAPI) fields(endpoint, symbol string, index int) string {
	if endpoint == "time_series" {
		close := 20 + 160*unit(symbol, "close", index)
		return fmt.Sprintf(`"open":"%.4f","high":"%.4f","low":"%.4f","close":"%.4f","volume":"1000"`, close, close, close, close)
	}
	scale := 100.0
	if endpoint != "rsi" {
		scale = 160
	}
	offset := 0.0
	if endpoint != "rsi" {
		offset = 20
	}
	return fmt.Sprintf(`%q:"%.4f"`, endpoint, offset+scale*unit(symbol, endpoint, index/3))
}

func (a *fakeAPI) document(endpoint, symbol string) string {
	if a.badSymbols[symbol] || instrumentType(symbol) != stockType {
		return documentStatus
	}
	value := 40 * unit(symbol, endpoint)
	switch endpoint {
	case "statistics":
		return fmt.Sprintf(`{"meta":{"symbol":%q},"statistics":{"valuations_metrics":{"trailing_pe":%.3f}}}`, symbol, value)
	case "earnings":
		return fmt.Sprintf(`{"meta":{"symbol":%q},"earnings":[{"surprise_prc":%.3f}]}`, symbol, value-20)
	}
	return fmt.Sprintf(`{"meta":{"symbol":%q},"income_statement":[{"gross_profit":%.3f}]}`, symbol, value*1000)
}

type usage struct {
	requests    int
	limited     int
	byEndpoint  map[string]int
	perMinute   map[time.Time]int
	peakMinute  int
	lastRequest time.Time
}

func (a *fakeAPI) usage() usage {
	a.mu.Lock()
	defer a.mu.Unlock()
	u := usage{byEndpoint: map[string]int{}, perMinute: map[time.Time]int{}}
	for _, r := range a.log {
		if r.limited {
			u.limited++
			continue
		}
		u.requests++
		u.byEndpoint[r.endpoint]++
		u.perMinute[r.at.Truncate(time.Minute)]++
		u.peakMinute = max(u.peakMinute, u.perMinute[r.at.Truncate(time.Minute)])
		if r.at.After(u.lastRequest) {
			u.lastRequest = r.at
		}
	}
	return u
}

func (u usage) endpoints() string {
	names := make([]string, 0, len(u.byEndpoint))
	for name := range u.byEndpoint {
		names = append(names, name)
	}
	sort.Strings(names)
	parts := make([]string, len(names))
	for i, name := range names {
		parts[i] = fmt.Sprintf("%s=%d", name, u.byEndpoint[name])
	}
	return strings.Join(parts, " ")
}

func (u usage) minutes(base time.Time) string {
	keys := make([]time.Time, 0, len(u.perMinute))
	for minute := range u.perMinute {
		keys = append(keys, minute)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].Before(keys[j]) })
	parts := make([]string, len(keys))
	for i, minute := range keys {
		parts[i] = fmt.Sprintf("+%dm=%d", int(minute.Sub(base.Truncate(time.Minute))/time.Minute), u.perMinute[minute])
	}
	return strings.Join(parts, " ")
}

func symbolName(index int) string {
	switch {
	case index < stockCount:
		return fmt.Sprintf("S%04d", index)
	case index < stockCount+cryptoCount:
		return fmt.Sprintf("C%04d/USD", index)
	}
	return fmt.Sprintf("F%04d/USD", index)
}

func (a *fakeAPI) requestsAfterFirstLimit(grace time.Duration) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	var first time.Time
	late := 0
	for _, r := range a.log {
		if first.IsZero() {
			if r.limited {
				first = r.at
			}
			continue
		}
		if r.at.Before(first.Add(grace)) || !r.at.Truncate(time.Minute).Equal(first.Truncate(time.Minute)) {
			continue
		}
		late++
	}
	return late
}
