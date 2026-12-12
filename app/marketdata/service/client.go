package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	creditsPerMinute = 610
	maxBatch         = 120
	maxAttempts      = 3
	sweepEvery       = 10 * time.Minute
	documentLifetime = 12 * time.Hour
	fetchTimeout     = 5 * time.Minute
	requestTimeout   = 30 * time.Second
	dailyInterval    = "1day"
	intradayLayout   = "2006-01-02 15:04:05"
)

var (
	ErrNoData      = errors.New("no data")
	errRateLimited = errors.New("rate limited by the data provider")
	rateLimitedRe  = regexp.MustCompile(`"code"\s*:\s*429`)
	intradaySpans  = map[string]time.Duration{"1min": time.Minute, "5min": 5 * time.Minute, "1h": time.Hour}
)

type Row struct {
	Date   string
	Values Fields
}

type Fields struct {
	keys []string
	nums []float64
}

func (f Fields) Get(key string) (float64, bool) {
	for i, k := range f.keys {
		if k == key {
			return f.nums[i], true
		}
	}
	return 0, false
}

func (f Fields) Value(key string) float64 {
	value, _ := f.Get(key)
	return value
}

type Series struct {
	Type string
	Rows []Row
}

type Config struct {
	BaseURL     string
	APIKey      string
	HTTP        *http.Client
	Limiter     *Limiter
	Now         func() time.Time
	BatchWindow time.Duration
}

type Client struct {
	cfg       Config
	mu        sync.Mutex
	cache     map[string]entry
	inflight  map[string]*call
	pending   map[string]*group
	lastSweep time.Time
}

type entry struct {
	series  Series
	doc     any
	err     error
	expires time.Time
}

type call struct {
	urgent atomic.Bool
	done   chan struct{}
	series Series
	doc    any
	err    error
}

type group struct {
	endpoint string
	params   url.Values
	symbols  []string
	calls    map[string]*call
	timer    *time.Timer
}

type result struct {
	series Series
	doc    any
	err    error
	cache  bool
}

func New(cfg Config) *Client {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.HTTP == nil {
		cfg.HTTP = &http.Client{Timeout: requestTimeout}
	}
	if cfg.Limiter == nil {
		cfg.Limiter = NewLimiter(creditsPerMinute, cfg.Now)
	}
	if cfg.BatchWindow == 0 {
		cfg.BatchWindow = 100 * time.Millisecond
	}
	return &Client{
		cfg: cfg, cache: map[string]entry{}, inflight: map[string]*call{}, pending: map[string]*group{},
		lastSweep: cfg.Now(),
	}
}

func (c *Client) Series(ctx context.Context, endpoint, symbol string, params url.Values) (Series, error) {
	pending := c.join(ctx, endpoint, symbol, params)
	select {
	case <-pending.done:
		return pending.series, pending.err
	case <-ctx.Done():
		return Series{}, ctx.Err()
	}
}

func cacheKey(endpoint string, params url.Values, symbol string) string {
	return endpoint + "?" + params.Encode() + "&symbol=" + symbol
}

func groupKey(endpoint string, params url.Values) string {
	return endpoint + "?" + params.Encode()
}

func (c *Client) join(ctx context.Context, endpoint, symbol string, params url.Values) *call {
	key := cacheKey(endpoint, params, symbol)
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.cfg.Now()
	if cached, ok := c.cache[key]; ok {
		if now.Before(cached.expires) {
			return &call{done: closedChan(), series: cached.series, doc: cached.doc, err: cached.err}
		}
		delete(c.cache, key)
	}
	if existing, ok := c.inflight[key]; ok {
		promote(ctx, existing)
		return existing
	}
	pending := &call{done: make(chan struct{})}
	promote(ctx, pending)
	c.inflight[key] = pending
	gk := groupKey(endpoint, params)
	g := c.pending[gk]
	if g == nil {
		g = &group{endpoint: endpoint, params: params, calls: map[string]*call{}}
		c.pending[gk] = g
		g.timer = time.AfterFunc(c.cfg.BatchWindow, func() { c.flush(gk, g) })
	}
	g.symbols = append(g.symbols, symbol)
	g.calls[symbol] = pending
	if len(g.symbols) >= maxBatch {
		g.timer.Stop()
		delete(c.pending, gk)
		go c.fetch(g)
	}
	return pending
}

func closedChan() chan struct{} {
	done := make(chan struct{})
	close(done)
	return done
}

func (c *Client) flush(gk string, g *group) {
	c.mu.Lock()
	if c.pending[gk] != g {
		c.mu.Unlock()
		return
	}
	delete(c.pending, gk)
	c.mu.Unlock()
	c.fetch(g)
}

func (c *Client) fetch(g *group) {
	ctx, cancel := context.WithTimeout(context.Background(), fetchTimeout)
	defer cancel()
	results := map[string]result{}
	body, err := c.send(ctx, g.endpoint, c.seriesQuery(g), g.urgent)
	if err != nil {
		for _, symbol := range g.symbols {
			results[symbol] = result{err: err}
		}
	} else {
		results = parse(g.symbols, body, g.params.Get("interval"), c.cfg.Now())
	}
	c.complete(g, results)
}

func (c *Client) complete(g *group, results map[string]result) {
	c.mu.Lock()
	defer c.mu.Unlock()
	expires := expiry(g.params.Get("interval"), c.cfg.Now())
	for _, symbol := range g.symbols {
		c.settle(cacheKey(g.endpoint, g.params, symbol), results[symbol], expires)
	}
}

func (c *Client) settle(key string, res result, expires time.Time) {
	pending := c.inflight[key]
	pending.series, pending.doc, pending.err = res.series, res.doc, res.err
	if res.cache {
		c.cache[key] = entry{series: res.series, doc: res.doc, err: res.err, expires: expires}
	}
	delete(c.inflight, key)
	close(pending.done)
	c.sweep(c.cfg.Now())
}

func (c *Client) sweep(now time.Time) {
	if now.Sub(c.lastSweep) < sweepEvery {
		return
	}
	c.lastSweep = now
	for key, cached := range c.cache {
		if !now.Before(cached.expires) {
			delete(c.cache, key)
		}
	}
}

func expiry(interval string, now time.Time) time.Time {
	span := 24 * time.Hour
	if interval != dailyInterval {
		span = intradaySpan(interval)
	}
	return now.UTC().Truncate(span).Add(span)
}

func intradaySpan(interval string) time.Duration {
	if span, ok := intradaySpans[interval]; ok {
		return span
	}
	return time.Minute
}

func (c *Client) seriesQuery(g *group) url.Values {
	query := url.Values{}
	for k, v := range g.params {
		query[k] = v
	}
	query.Set("symbol", strings.Join(g.symbols, ","))
	if g.params.Get("interval") != dailyInterval {
		query.Set("timezone", "UTC")
	}
	return query
}

func (c *Client) send(ctx context.Context, endpoint string, query url.Values, urgent func() bool) ([]byte, error) {
	query.Set("apikey", c.cfg.APIKey)
	target := c.cfg.BaseURL + "/" + endpoint + "?" + query.Encode()
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := c.cfg.Limiter.Acquire(ctx, urgent); err != nil {
			return nil, err
		}
		sentAt := c.cfg.Now()
		status, header, body, err := c.get(ctx, target)
		if err != nil {
			return nil, fmt.Errorf("request %s: %w", endpoint, err)
		}
		if left, err := strconv.Atoi(header.Get("Api-Credits-Left")); err == nil {
			c.cfg.Limiter.Sync(sentAt, left)
		}
		if status == http.StatusTooManyRequests || rateLimitedRe.Match(body) {
			c.cfg.Limiter.Exhaust(sentAt)
			continue
		}
		if status >= http.StatusInternalServerError {
			return nil, fmt.Errorf("request %s: provider answered %d", endpoint, status)
		}
		return body, nil
	}
	return nil, fmt.Errorf("request %s: %w", endpoint, errRateLimited)
}

func (c *Client) get(ctx context.Context, target string) (int, http.Header, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return 0, nil, nil, errors.New("invalid request")
	}
	resp, err := c.cfg.HTTP.Do(req)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return 0, nil, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, resp.Header, body, err
}

func parse(symbols []string, body []byte, interval string, now time.Time) map[string]result {
	results := make(map[string]result, len(symbols))
	var top map[string]json.RawMessage
	if json.Unmarshal(body, &top) != nil || isSingle(top) {
		series, err := parseSeries(body, interval, now)
		for _, symbol := range symbols {
			results[symbol] = result{series: series, err: err, cache: true}
		}
		return results
	}
	for _, symbol := range symbols {
		series, err := parseSeries(top[symbol], interval, now)
		results[symbol] = result{series: series, err: err, cache: true}
	}
	return results
}

func isSingle(top map[string]json.RawMessage) bool {
	for _, key := range []string{"values", "status", "meta", "code"} {
		if _, ok := top[key]; ok {
			return true
		}
	}
	return false
}

func parseSeries(raw []byte, interval string, now time.Time) (Series, error) {
	var doc struct {
		Meta   struct{ Type string } `json:"meta"`
		Values []map[string]any      `json:"values"`
		Status string                `json:"status"`
	}
	if json.Unmarshal(raw, &doc) != nil || doc.Status != "ok" {
		return Series{}, ErrNoData
	}
	rows := make([]Row, 0, len(doc.Values))
	for i := len(doc.Values) - 1; i >= 0; i-- {
		row, ok := parseRow(doc.Values[i], interval, now)
		if !ok {
			continue
		}
		if n := len(rows); n > 0 && slices.Equal(rows[n-1].Values.keys, row.Values.keys) {
			row.Values.keys = rows[n-1].Values.keys
		}
		rows = append(rows, row)
	}
	return Series{Type: doc.Meta.Type, Rows: rows}, nil
}

func parseRow(raw map[string]any, interval string, now time.Time) (Row, bool) {
	date, _ := raw["datetime"].(string)
	if date == "" {
		return Row{}, false
	}
	if interval != dailyInterval && !closedBar(date, interval, now) {
		return Row{}, false
	}
	keys := make([]string, 0, len(raw))
	for key := range raw {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	fields := Fields{keys: keys[:0], nums: make([]float64, 0, len(keys))}
	for _, key := range keys {
		switch v := raw[key].(type) {
		case string:
			if f, err := strconv.ParseFloat(v, 64); err == nil && key != "datetime" {
				fields.keys, fields.nums = append(fields.keys, key), append(fields.nums, f)
			}
		case float64:
			fields.keys, fields.nums = append(fields.keys, key), append(fields.nums, v)
		}
	}
	return Row{Date: date, Values: fields}, true
}

func closedBar(date, interval string, now time.Time) bool {
	start, err := time.ParseInLocation(intradayLayout, date, time.UTC)
	return err == nil && !start.Add(intradaySpan(interval)).After(now)
}

func (c *Client) Document(ctx context.Context, endpoint, symbol string) (any, error) {
	key := "document:" + endpoint + "?symbol=" + symbol
	pending, owner := c.joinDocument(ctx, key)
	if owner {
		go c.fetchDocument(key, endpoint, symbol, pending.urgent.Load)
	}
	select {
	case <-pending.done:
		return pending.doc, pending.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *Client) joinDocument(ctx context.Context, key string) (*call, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cached, ok := c.cache[key]; ok {
		if c.cfg.Now().Before(cached.expires) {
			return &call{done: closedChan(), doc: cached.doc, err: cached.err}, false
		}
		delete(c.cache, key)
	}
	if existing, ok := c.inflight[key]; ok {
		promote(ctx, existing)
		return existing, false
	}
	pending := &call{done: make(chan struct{})}
	promote(ctx, pending)
	c.inflight[key] = pending
	return pending, true
}

func (c *Client) fetchDocument(key, endpoint, symbol string, urgent func() bool) {
	ctx, cancel := context.WithTimeout(context.Background(), fetchTimeout)
	defer cancel()
	res := result{}
	body, err := c.send(ctx, endpoint, url.Values{"symbol": {symbol}}, urgent)
	if err != nil {
		res.err = err
	} else {
		res.doc, res.err = parseDocument(body)
		res.cache = true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.settle(key, res, c.cfg.Now().Add(documentLifetime))
}

func parseDocument(raw []byte) (any, error) {
	var doc map[string]any
	if json.Unmarshal(raw, &doc) != nil || doc["status"] == "error" || doc["code"] != nil {
		return nil, ErrNoData
	}
	return doc, nil
}
