package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	alertsrepository "github.com/rebase-master/hackathons-twelvedata/app/alerts/repository"
	alerts "github.com/rebase-master/hackathons-twelvedata/app/alerts/service"
	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	rulesrepository "github.com/rebase-master/hackathons-twelvedata/app/rules/repository"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	"github.com/rebase-master/hackathons-twelvedata/app/stream/repository"
	stream "github.com/rebase-master/hackathons-twelvedata/app/stream/service"
)

const (
	wait    = 5 * time.Second
	apiKey  = "test-key"
	subBTC  = `{"action":"subscribe","params":{"symbols":"BTC/USD"}}`
	subBoth = `{"action":"subscribe","params":{"symbols":"BTC/USD,ETH/USD"}}`
)

type fakeServer struct {
	url     string
	headers chan http.Header
	query   chan string
	conns   chan *websocket.Conn
	frames  chan string
}

func newFakeServer(t *testing.T) *fakeServer {
	t.Helper()
	f := &fakeServer{
		headers: make(chan http.Header, 8), query: make(chan string, 8),
		conns: make(chan *websocket.Conn, 8), frames: make(chan string, 64),
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		f.headers <- r.Header
		f.query <- r.URL.RawQuery
		f.conns <- conn
		for {
			_, data, err := conn.Read(context.Background())
			if err != nil {
				return
			}
			f.frames <- string(data)
		}
	}))
	t.Cleanup(srv.Close)
	f.url = "ws" + strings.TrimPrefix(srv.URL, "http")
	return f
}

func (f *fakeServer) frame(t *testing.T) string {
	t.Helper()
	select {
	case frame := <-f.frames:
		return frame
	case <-time.After(wait):
		t.Fatal("no frame from the worker")
		return ""
	}
}

func (f *fakeServer) conn(t *testing.T) *websocket.Conn {
	t.Helper()
	select {
	case conn := <-f.conns:
		return conn
	case <-time.After(wait):
		t.Fatal("worker did not connect")
		return nil
	}
}

func (f *fakeServer) push(t *testing.T, conn *websocket.Conn, text string) {
	t.Helper()
	if err := conn.Write(context.Background(), websocket.MessageText, []byte(text)); err != nil {
		t.Fatal(err)
	}
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type harness struct {
	t      *testing.T
	store  *database.Store
	server *fakeServer
	rules  *rules.Service
	ingest *stream.Service
	alerts *alertsrepository.Alerts
	logs   *lockedBuffer
}

func start(t *testing.T, heartbeat time.Duration, now time.Time) *harness {
	t.Helper()
	return startAt(t, filepath.Join(t.TempDir(), "engine.db"), heartbeat, now)
}

func startAt(t *testing.T, path string, heartbeat time.Duration, now time.Time) *harness {
	t.Helper()
	store, err := database.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	ruleService, err := rules.New(context.Background(), rulesrepository.NewRules(store))
	if err != nil {
		t.Fatal(err)
	}
	alertsRepo := alertsrepository.NewAlerts(store)
	ingest, err := stream.New(context.Background(), store, ruleService, alerts.New(alertsRepo), repository.NewState(store))
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, store: store, server: newFakeServer(t), rules: ruleService, ingest: ingest, alerts: alertsRepo, logs: &lockedBuffer{}}
	h.rule(`["BTC/USD"]`, `{"left":{"price":{}},"op":"gt","right":{"value":100}}`)
	h.worker(heartbeat, now)
	return h
}

func (h *harness) worker(heartbeat time.Duration, now time.Time) {
	cfg := Config{
		URL: h.server.url, APIKey: apiKey, Heartbeat: heartbeat,
		MinBackoff: 5 * time.Millisecond, MaxBackoff: 20 * time.Millisecond, Now: func() time.Time { return now },
	}
	w := New(cfg, h.ingest, h.rules, slog.New(slog.NewTextHandler(h.logs, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); w.Run(ctx) }()
	h.t.Cleanup(func() { cancel(); <-done })
}

func (h *harness) rule(symbols, condition string) {
	h.t.Helper()
	if _, err := h.rules.Create(context.Background(), "u1", []byte(`{"symbols":`+symbols+`,"condition":`+condition+`}`)); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) eventually(what string, check func() bool) {
	h.t.Helper()
	deadline := time.Now().Add(wait)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	h.t.Fatalf("timed out waiting for %s", what)
}

func priceEvent(symbol string, price float64, minute time.Time) string {
	return fmt.Sprintf(`{"event":"price","symbol":%q,"price":%v,"timestamp":%d}`, symbol, price, minute.Unix())
}

var noon = time.Date(2026, 12, 12, 15, 0, 20, 500000000, time.UTC)

func TestSubscribesOnConnectOncePerFrameWithKeyInHeader(t *testing.T) {
	h := start(t, time.Hour, noon)
	h.rule(`["ETH/USD","EVAL:A"]`, `{"left":{"price":{}},"op":"gt","right":{"value":1}}`)
	h.rule(`["AAPL"]`, `{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"gt","right":{"value":0}}`)
	got := h.server.frame(t)
	if got != subBTC && got != subBoth {
		t.Fatalf("first frame %q", got)
	}
	if header := <-h.server.headers; header.Get("X-TD-APIKEY") != apiKey {
		t.Fatalf("header %v", header)
	}
	if query := <-h.server.query; query != "" {
		t.Fatalf("query %q must not carry the key", query)
	}
	if got == subBTC {
		if next := h.server.frame(t); next != `{"action":"subscribe","params":{"symbols":"ETH/USD"}}` {
			t.Fatalf("second frame %q", next)
		}
	}
}

func TestSubscribesNewSymbolAndNeverEval(t *testing.T) {
	h := start(t, time.Hour, noon)
	if got := h.server.frame(t); got != subBTC {
		t.Fatalf("first frame %q", got)
	}
	h.rule(`["EVAL:A"]`, `{"left":{"price":{}},"op":"gt","right":{"value":1}}`)
	h.rule(`["XAU/USD","EVAL:B"]`, `{"left":{"price":{}},"op":"gt","right":{"value":1}}`)
	if got := h.server.frame(t); got != `{"action":"subscribe","params":{"symbols":"XAU/USD"}}` {
		t.Fatalf("frame %q", got)
	}
}

func TestUnsubscribesSymbolOfDeletedRule(t *testing.T) {
	h := start(t, time.Hour, noon)
	h.server.frame(t)
	list, err := h.rules.List(context.Background(), "u1")
	if err != nil || len(list) != 1 {
		t.Fatal(list, err)
	}
	if err := h.rules.Delete(context.Background(), "u1", list[0].RuleID); err != nil {
		t.Fatal(err)
	}
	if got := h.server.frame(t); got != `{"action":"unsubscribe","params":{"symbols":"BTC/USD"}}` {
		t.Fatalf("frame %q", got)
	}
}

func TestReconnectsAndResubscribesEverything(t *testing.T) {
	h := start(t, time.Hour, noon)
	h.rule(`["ETH/USD"]`, `{"left":{"price":{}},"op":"gt","right":{"value":1}}`)
	first := h.server.conn(t)
	h.eventually("first subscription", func() bool { return len(h.server.frames) > 0 })
	for len(h.server.frames) > 0 {
		<-h.server.frames
	}
	if err := first.Close(websocket.StatusGoingAway, "restart"); err != nil {
		t.Logf("close: %v", err)
	}
	h.server.conn(t)
	var symbols []string
	h.eventually("resubscription", func() bool {
		select {
		case frame := <-h.server.frames:
			symbols = append(symbols, frame)
		default:
		}
		joined := strings.Join(symbols, "")
		return strings.Contains(joined, "BTC/USD") && strings.Contains(joined, "ETH/USD")
	})
}

func TestForwardsPricesWithTheReceiveTimeAndIncreasingTimes(t *testing.T) {
	h := start(t, time.Hour, noon)
	conn := h.server.conn(t)
	h.server.frame(t)
	minute := noon.Truncate(time.Minute)
	for _, p := range []float64{50, 101, 102} {
		h.server.push(t, conn, priceEvent("BTC/USD", p, minute))
	}
	want := noon.Add(2 * time.Millisecond)
	h.eventually("three ticks ingested", func() bool { return h.ingest.Last("BTC/USD").Equal(want) })
	list, err := h.alerts.List(context.Background(), "u1", time.Time{})
	if err != nil || len(list) != 1 || !list[0].TriggeredAt.Equal(noon.Add(time.Millisecond)) {
		t.Fatalf("alerts = %+v, err %v", list, err)
	}
}

func TestTickWithAPastMinuteStillGetsTheReceiveTime(t *testing.T) {
	h := start(t, time.Hour, noon)
	conn := h.server.conn(t)
	h.server.frame(t)
	stale := noon.Add(-2 * time.Hour).Truncate(time.Minute)
	h.server.push(t, conn, priceEvent("BTC/USD", 10, stale))
	h.eventually("tick ingested", func() bool { return h.ingest.Last("BTC/USD").Equal(noon) })
}

func TestSendsHeartbeats(t *testing.T) {
	h := start(t, 10*time.Millisecond, noon)
	beats := 0
	for beats < 2 {
		if h.server.frame(t) == `{"action":"heartbeat"}` {
			beats++
		}
	}
}

func TestFailedSymbolIsLoggedAndRetriedOnNextChange(t *testing.T) {
	h := start(t, time.Hour, noon)
	h.rule(`["ETH/USD"]`, `{"left":{"price":{}},"op":"gt","right":{"value":1}}`)
	conn := h.server.conn(t)
	for !strings.Contains(h.server.frame(t), "ETH/USD") {
	}
	h.server.push(t, conn, `{"event":"subscribe-status","status":"warning","success":[],"fails":[{"symbol":"ETH/USD"}]}`)
	h.eventually("failure logged", func() bool { return strings.Contains(h.logs.String(), "websocket symbol failed") })
	h.rule(`["XAU/USD"]`, `{"left":{"price":{}},"op":"gt","right":{"value":1}}`)
	if got := h.server.frame(t); got != `{"action":"subscribe","params":{"symbols":"ETH/USD,XAU/USD"}}` {
		t.Fatalf("frame %q", got)
	}
}

func TestLogsEachSubscriptionChange(t *testing.T) {
	h := start(t, time.Hour, noon)
	h.server.frame(t)
	h.eventually("subscription logged", func() bool {
		return strings.Contains(h.logs.String(), "websocket subscribed") && strings.Contains(h.logs.String(), "BTC/USD")
	})
}

func TestThousandsOfSymbolsAreSubscribedInFewFrames(t *testing.T) {
	h := start(t, time.Hour, noon)
	h.server.frame(t)
	for r := 0; r < 30; r++ {
		symbols := make([]string, 100)
		for i := range symbols {
			symbols[i] = fmt.Sprintf(`"S%04d/USD"`, r*100+i)
		}
		h.rule("["+strings.Join(symbols, ",")+"]", `{"left":{"price":{}},"op":"gt","right":{"value":1}}`)
	}
	seen := map[string]bool{}
	frames := 0
	for len(seen) < 3000 {
		var frame struct {
			Action string
			Params struct{ Symbols string }
		}
		if err := json.Unmarshal([]byte(h.server.frame(t)), &frame); err != nil || frame.Action != "subscribe" {
			t.Fatalf("frame %+v: %v", frame, err)
		}
		symbols := strings.Split(frame.Params.Symbols, ",")
		if len(symbols) > frameSymbols {
			t.Fatalf("frame with %d symbols", len(symbols))
		}
		for _, s := range symbols {
			seen[s] = true
		}
		frames++
	}
	if frames > 30 {
		t.Fatalf("%d frames for 3000 symbols", frames)
	}
	t.Logf("3000 symbols subscribed in %d frames", frames)
}

func TestEventForAnEarlierMinuteCorrectsItsClosedCandle(t *testing.T) {
	h := start(t, time.Hour, noon)
	conn := h.server.conn(t)
	h.server.frame(t)
	minute := noon.Truncate(time.Minute)
	for i, p := range []float64{10, 20, 30} {
		h.server.push(t, conn, priceEvent("BTC/USD", p, minute.Add(time.Duration(i)*time.Minute)))
	}
	h.server.push(t, conn, priceEvent("BTC/USD", 7, minute))
	h.eventually("four ticks ingested", func() bool { return h.ingest.Last("BTC/USD").Equal(noon.Add(3 * time.Millisecond)) })
	var closeAt, low float64
	row := h.store.Read.QueryRow(`SELECT close, low FROM candles WHERE symbol = 'BTC/USD' AND interval = '1min' AND start = ?`, minute.Format(database.TimeLayout))
	if err := row.Scan(&closeAt, &low); err != nil || closeAt != 7 || low != 7 {
		t.Fatalf("close %v low %v err %v", closeAt, low, err)
	}
}
