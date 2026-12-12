package worker

import (
	"context"
	"fmt"
	"hash/fnv"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	idleTicks      = 10
	creditsPerMin  = 610
	candleDepth    = 400
	stockType      = "Common Stock"
	cryptoType     = "Digital Currency"
	forexType      = "Physical Currency"
	rateLimitBody  = `{"code":429,"message":"You have run out of API credits for the current minute.","status":"error"}`
	unknownSymbol  = `{"code":400,"message":"symbol not found","status":"error"}`
	documentStatus = `{"code":403,"message":"not available","status":"error"}`
)

var (
	loadScale     = scaleFromEnvironment()
	stockCount    = 1700 / loadScale
	cryptoCount   = 200 / loadScale
	forexCount    = 100 / loadScale
	instrumentSum = stockCount + cryptoCount + forexCount
)

func scaleFromEnvironment() int {
	if scale, err := strconv.Atoi(os.Getenv("LOAD_SCALE")); err == nil && scale > 0 {
		return scale
	}
	return 5
}

type waiter struct {
	target time.Time
	wake   chan struct{}
}

type simClock struct {
	mu      sync.Mutex
	base    time.Time
	now     time.Time
	waiters map[*waiter]struct{}
	sleeps  int
}

func newSimClock() *simClock {
	today := time.Now().UTC().Truncate(24 * time.Hour).Add(12 * time.Hour)
	return &simClock{base: today, now: today, waiters: map[*waiter]struct{}{}}
}

func (c *simClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *simClock) Sleep(ctx context.Context, d time.Duration) error {
	c.mu.Lock()
	w := &waiter{target: c.now.Add(d), wake: make(chan struct{})}
	c.waiters[w] = struct{}{}
	c.sleeps++
	c.mu.Unlock()
	select {
	case <-w.wake:
		return nil
	case <-ctx.Done():
		c.mu.Lock()
		delete(c.waiters, w)
		c.mu.Unlock()
		return ctx.Err()
	}
}

func (c *simClock) state() (sleeps, waiting int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sleeps, len(c.waiters)
}

func (c *simClock) advance() {
	c.mu.Lock()
	defer c.mu.Unlock()
	var next time.Time
	for w := range c.waiters {
		if next.IsZero() || w.target.Before(next) {
			next = w.target
		}
	}
	if next.IsZero() {
		return
	}
	c.now = next
	for w := range c.waiters {
		if !w.target.After(next) {
			delete(c.waiters, w)
			close(w.wake)
		}
	}
}

func (c *simClock) drive(ctx context.Context, api *fakeAPI) {
	type snapshot struct{ served, sleeps, waiting int }
	var last snapshot
	stable := 0
	for ctx.Err() == nil {
		time.Sleep(time.Millisecond)
		sleeps, waiting := c.state()
		current := snapshot{api.inFlightOrServed(), sleeps, waiting}
		if current != last || waiting == 0 || api.flying() > 0 {
			last, stable = current, 0
			continue
		}
		if stable++; stable >= idleTicks {
			c.advance()
			stable = 0
		}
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
	log         []request
	hideCredits bool
	badSymbols  map[string]bool
	theft       int
	flight      int
}

func newFakeAPI(t *testing.T, clock *simClock) *fakeAPI {
	api := &fakeAPI{clock: clock, perMinute: map[time.Time]int{}, badSymbols: map[string]bool{}}
	api.server = httptest.NewServer(api)
	t.Cleanup(api.server.Close)
	return api
}

func (a *fakeAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	a.mu.Lock()
	a.flight++
	a.mu.Unlock()
	defer func() {
		a.mu.Lock()
		a.flight--
		a.mu.Unlock()
	}()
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
	if a.theft > 0 {
		a.perMinute[minute] += a.theft
		a.theft = 0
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

func (a *fakeAPI) stealOnFirstRequest(credits int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.theft = credits
}

func (a *fakeAPI) flying() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.flight
}

func (a *fakeAPI) inFlightOrServed() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.log)
}

func (a *fakeAPI) waitServed(t *testing.T, n int) {
	t.Helper()
	for deadline := time.Now().Add(time.Minute); a.inFlightOrServed() < n; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the provider never received %d requests", n)
		}
	}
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

func (a *fakeAPI) requestsAfterFirstLimit() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	var first time.Time
	late := 0
	for _, r := range a.log {
		switch {
		case first.IsZero():
			if r.limited {
				first = r.at
			}
		case r.at.After(first) && r.at.Truncate(time.Minute).Equal(first.Truncate(time.Minute)):
			late++
		}
	}
	return late
}
