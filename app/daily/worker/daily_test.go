package worker

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	alertsrepository "github.com/rebase-master/hackathons-twelvedata/app/alerts/repository"
	alerts "github.com/rebase-master/hackathons-twelvedata/app/alerts/service"
	daily "github.com/rebase-master/hackathons-twelvedata/app/daily/service"
	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	marketdata "github.com/rebase-master/hackathons-twelvedata/app/marketdata/service"
	rulesrepository "github.com/rebase-master/hackathons-twelvedata/app/rules/repository"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
)

type upstream struct {
	mu     sync.Mutex
	closes []float64
	calls  atomic.Int64
}

func (u *upstream) set(closes ...float64) {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.closes = closes
}

func (u *upstream) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	u.calls.Add(1)
	u.mu.Lock()
	defer u.mu.Unlock()
	start := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	values := make([]string, 0, len(u.closes))
	for i := len(u.closes) - 1; i >= 0; i-- {
		values = append(values, fmt.Sprintf(`{"datetime":%q,"close":"%v","rsi":"%v"}`, start.AddDate(0, 0, i).Format(dateLayout), u.closes[i], u.closes[i]))
	}
	symbols := strings.Split(r.URL.Query().Get("symbol"), ",")
	parts := make([]string, len(symbols))
	for i, s := range symbols {
		parts[i] = fmt.Sprintf(`%q:{"meta":{"type":"Common Stock"},"values":[%s],"status":"ok"}`, s, strings.Join(values, ","))
	}
	if len(symbols) == 1 {
		fmt.Fprintf(w, `{"meta":{"type":"Common Stock"},"values":[%s],"status":"ok"}`, strings.Join(values, ","))
		return
	}
	fmt.Fprintf(w, "{%s}", strings.Join(parts, ","))
}

type harness struct {
	t      *testing.T
	path   string
	api    *upstream
	server *httptest.Server
}

func newHarness(t *testing.T) *harness {
	api := &upstream{}
	server := httptest.NewServer(api)
	t.Cleanup(server.Close)
	return &harness{t: t, path: filepath.Join(t.TempDir(), "engine.db"), api: api, server: server}
}

type instance struct {
	store  *database.Store
	rules  *rules.Service
	alerts *alertsrepository.Alerts
	worker *Worker
}

func (h *harness) start() *instance {
	h.t.Helper()
	store, err := database.Open(h.path)
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { _ = store.Close() })
	return h.startWith(store, marketdata.New(marketdata.Config{BaseURL: h.server.URL, APIKey: "k", BatchWindow: 5 * time.Millisecond}))
}

func (h *harness) startWith(store *database.Store, client *marketdata.Client) *instance {
	h.t.Helper()
	ruleService, err := rules.New(context.Background(), rulesrepository.NewRules(store))
	if err != nil {
		h.t.Fatal(err)
	}
	repo := alertsrepository.NewAlerts(store)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	w := New(store, ruleService, daily.New(client), alerts.New(repo), repo, logger)
	return &instance{store: store, rules: ruleService, alerts: repo, worker: w}
}

func (i *instance) create(t *testing.T, symbols, condition string) rules.Rule {
	t.Helper()
	rule, err := i.rules.Create(context.Background(), "u1", []byte(`{"symbols":`+symbols+`,"condition":`+condition+`}`))
	if err != nil {
		t.Fatal(err)
	}
	return rule
}

func (i *instance) triggered(t *testing.T) []string {
	t.Helper()
	list, err := i.alerts.List(context.Background(), "u1", time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	out := make([]string, len(list))
	for n, a := range list {
		out[n] = a.Symbol + "@" + a.TriggeredAt.Format(dateLayout)
	}
	return out
}

func equal(got, want []string) bool { return strings.Join(got, ",") == strings.Join(want, ",") }

const crossesTwo = `{"left":{"indicator":{"name":"rsi","interval":"1day"}},"op":"crosses_above","right":{"value":2}}`

func TestNewRuleFiresOnceOnLatestClosedCandle(t *testing.T) {
	h := newHarness(t)
	h.api.set(1, 1, 3)
	in := h.start()
	in.create(t, `["AAPL"]`, crossesTwo)
	in.worker.Sweep(context.Background())
	in.worker.Sweep(context.Background())
	if got := in.triggered(t); !equal(got, []string{"AAPL@2020-01-03"}) {
		t.Fatalf("alerts = %v", got)
	}
}

func TestOnlyLatestCandleIsEvaluatedForNewRule(t *testing.T) {
	h := newHarness(t)
	h.api.set(1, 3, 1, 1)
	in := h.start()
	in.create(t, `["AAPL"]`, crossesTwo)
	in.worker.Sweep(context.Background())
	if got := in.triggered(t); len(got) != 0 {
		t.Fatalf("history before the rule existed must not fire: %v", got)
	}
}

func TestCrossingUsesTheCandleBeforeAsSeed(t *testing.T) {
	h := newHarness(t)
	h.api.set(3, 3)
	in := h.start()
	in.create(t, `["AAPL"]`, crossesTwo)
	in.worker.Sweep(context.Background())
	if got := in.triggered(t); len(got) != 0 {
		t.Fatalf("no crossing between two high candles: %v", got)
	}
}

func TestCatchUpAfterDowntimeAndNoRepeatAfterRestart(t *testing.T) {
	h := newHarness(t)
	h.api.set(1, 1)
	first := h.start()
	first.create(t, `["AAPL"]`, crossesTwo)
	first.worker.Sweep(context.Background())
	_ = first.store.Close()

	h.api.set(1, 1, 3, 1, 3, 3)
	second := h.start()
	second.worker.Sweep(context.Background())
	want := []string{"AAPL@2020-01-03", "AAPL@2020-01-05"}
	if got := second.triggered(t); !equal(got, want) {
		t.Fatalf("catch-up alerts = %v, want %v", got, want)
	}
	third := h.start()
	third.worker.Sweep(context.Background())
	if got := third.triggered(t); !equal(got, want) {
		t.Fatalf("a restart repeated alerts: %v", got)
	}
}

func TestCatchUpIsLimitedToTheLastFiveCandles(t *testing.T) {
	h := newHarness(t)
	h.api.set(1, 1)
	in := h.start()
	in.create(t, `["AAPL"]`, crossesTwo)
	in.worker.Sweep(context.Background())
	h.api.set(1, 1, 3, 1, 3, 1, 3, 1, 3, 1)
	fresh := h.start()
	fresh.worker.Sweep(context.Background())
	if got := fresh.triggered(t); !equal(got, []string{"AAPL@2020-01-07", "AAPL@2020-01-09"}) {
		t.Fatalf("only the last five candles are caught up, so the crossings on 03 and 05 stay unreported: %v", got)
	}
}

func TestHundredsOfRulesOnOneSymbolShareCalls(t *testing.T) {
	h := newHarness(t)
	h.api.set(1, 3)
	in := h.start()
	for i := 0; i < 200; i++ {
		in.create(t, `["AAPL"]`, crossesTwo)
	}
	in.worker.Sweep(context.Background())
	if h.api.calls.Load() != 2 {
		t.Fatalf("upstream calls = %d, want 2 (candles and rsi, shared by every rule)", h.api.calls.Load())
	}
	if got := in.triggered(t); len(got) != 200 {
		t.Fatalf("alerts = %d", len(got))
	}
}

func TestStreamRulesAreIgnored(t *testing.T) {
	h := newHarness(t)
	h.api.set(1, 3)
	in := h.start()
	in.create(t, `["AAPL"]`, `{"left":{"price":{}},"op":"gt","right":{"value":1}}`)
	in.worker.Sweep(context.Background())
	if h.api.calls.Load() != 0 {
		t.Fatalf("stream rules must not trigger daily fetches: %d calls", h.api.calls.Load())
	}
}

func TestCreatingADailyRuleWakesTheWorker(t *testing.T) {
	h := newHarness(t)
	h.api.set(1, 3)
	in := h.start()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		in.worker.Run(ctx)
		close(done)
	}()
	in.create(t, `["AAPL"]`, crossesTwo)
	deadline := time.Now().Add(5 * time.Second)
	for len(in.triggered(t)) == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	<-done
	if got := in.triggered(t); !equal(got, []string{"AAPL@2020-01-02"}) {
		t.Fatalf("alerts = %v", got)
	}
}
