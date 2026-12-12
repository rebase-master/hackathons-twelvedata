package worker

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	stream "github.com/rebase-master/hackathons-twelvedata/app/stream/service"
)

const (
	apiKeyHeader = "X-TD-APIKEY"
	evalPrefix   = "EVAL:"
	frameSymbols = 500
	readLimit    = 1 << 20
	queueSize    = 4096
	batchSize    = 256
	dialTimeout  = 10 * time.Second
	idleTimeout  = 30 * time.Second
	writeTimeout = 10 * time.Second
)

type Config struct {
	URL        string
	APIKey     string
	Heartbeat  time.Duration
	MinBackoff time.Duration
	MaxBackoff time.Duration
	Now        func() time.Time
}

func DefaultConfig(url, apiKey string) Config {
	return Config{
		URL: url, APIKey: apiKey, Heartbeat: 10 * time.Second,
		MinBackoff: time.Second, MaxBackoff: 5 * time.Second, Now: time.Now,
	}
}

type Worker struct {
	cfg      Config
	ingest   *stream.Service
	index    *rules.Service
	logger   *slog.Logger
	wake     chan struct{}
	previous map[string]time.Time
}

func New(cfg Config, ingest *stream.Service, index *rules.Service, logger *slog.Logger) *Worker {
	w := &Worker{
		cfg: cfg, ingest: ingest, index: index, logger: logger,
		wake: make(chan struct{}, 1), previous: map[string]time.Time{},
	}
	index.OnChange(w.notify)
	return w
}

func (w *Worker) notify() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *Worker) Run(ctx context.Context) {
	backoff := w.cfg.MinBackoff
	for ctx.Err() == nil {
		connected, err := w.session(ctx)
		if ctx.Err() != nil {
			return
		}
		w.logger.Warn("websocket session ended", "connected", connected, "error", err, "retry_in", backoff)
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, w.cfg.MaxBackoff)
		if connected {
			backoff = w.cfg.MinBackoff
		}
	}
}

type message struct {
	Event     string  `json:"event"`
	Status    string  `json:"status"`
	Symbol    string  `json:"symbol"`
	Price     float64 `json:"price"`
	Timestamp int64   `json:"timestamp"`
	Fails     []struct {
		Symbol   string `json:"symbol"`
		Exchange string `json:"exchange"`
	} `json:"fails"`
}

type price struct {
	Symbol   string
	Price    float64
	Minute   time.Time
	Received time.Time
}

type session struct {
	worker     *Worker
	conn       *websocket.Conn
	mu         sync.Mutex
	subscribed map[string]bool
}

func (w *Worker) session(ctx context.Context) (bool, error) {
	dialCtx, cancel := context.WithTimeout(ctx, dialTimeout)
	conn, _, err := websocket.Dial(dialCtx, w.cfg.URL, &websocket.DialOptions{
		HTTPHeader: http.Header{apiKeyHeader: {w.cfg.APIKey}},
	})
	cancel()
	if err != nil {
		return false, err
	}
	defer func() { _ = conn.CloseNow() }()
	conn.SetReadLimit(readLimit)
	w.logger.Info("websocket connected")

	ctx, stop := context.WithCancel(ctx)
	defer stop()
	s := &session{worker: w, conn: conn, subscribed: map[string]bool{}}
	prices := make(chan price, queueSize)
	failed := make(chan error, 1)
	go func() { failed <- s.read(ctx, prices) }()
	if err := s.sync(ctx); err != nil {
		return true, err
	}

	heartbeat := time.NewTicker(w.cfg.Heartbeat)
	defer heartbeat.Stop()
	for {
		var err error
		select {
		case <-ctx.Done():
			return true, ctx.Err()
		case err = <-failed:
			return true, err
		case <-heartbeat.C:
			err = s.send(ctx, map[string]any{"action": "heartbeat"})
		case <-w.wake:
			err = s.sync(ctx)
		case first := <-prices:
			w.forward(ctx, drain(first, prices))
		}
		if err != nil {
			return true, err
		}
	}
}

func drain(first price, prices <-chan price) []price {
	batch := []price{first}
	for len(batch) < batchSize {
		select {
		case next := <-prices:
			batch = append(batch, next)
		default:
			return batch
		}
	}
	return batch
}

func (w *Worker) forward(ctx context.Context, prices []price) {
	ticks := make([]stream.Tick, len(prices))
	for i, p := range prices {
		previous, ok := w.previous[p.Symbol]
		if !ok {
			previous = w.ingest.Last(p.Symbol)
		}
		at := Stamp(p.Received, previous)
		w.previous[p.Symbol] = at
		ticks[i] = stream.Tick{Symbol: p.Symbol, Price: p.Price, At: at, Bucket: p.Minute, Live: true}
	}
	if _, err := w.ingest.Ingest(ctx, ticks); err != nil {
		w.logger.Error("ingest websocket ticks", "ticks", len(ticks), "error", err)
	}
}

func (s *session) read(ctx context.Context, prices chan price) error {
	for {
		readCtx, cancel := context.WithTimeout(ctx, idleTimeout)
		_, data, err := s.conn.Read(readCtx)
		cancel()
		if err != nil {
			return err
		}
		received := s.worker.cfg.Now().UTC().Truncate(time.Millisecond)
		var msg message
		if err := json.Unmarshal(data, &msg); err != nil {
			s.worker.logger.Warn("undecodable websocket message", "error", err)
			continue
		}
		switch msg.Event {
		case "price":
			s.enqueue(prices, price{Symbol: msg.Symbol, Price: msg.Price, Minute: time.Unix(msg.Timestamp, 0).UTC(), Received: received})
		case "subscribe-status", "unsubscribe-status":
			s.report(msg)
		case "heartbeat":
			s.worker.logger.Debug("websocket heartbeat", "status", msg.Status)
		}
	}
}

func (s *session) enqueue(prices chan price, p price) {
	for {
		select {
		case prices <- p:
			return
		default:
		}
		select {
		case dropped := <-prices:
			s.worker.logger.Warn("price queue full, dropped oldest", "symbol", dropped.Symbol)
		default:
		}
	}
}

func (s *session) report(msg message) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, fail := range msg.Fails {
		s.worker.logger.Warn("websocket symbol failed", "event", msg.Event, "symbol", fail.Symbol, "exchange", fail.Exchange)
		if msg.Event == "subscribe-status" {
			delete(s.subscribed, fail.Symbol)
		}
	}
}

func (s *session) sync(ctx context.Context) error {
	desired := s.worker.desired()
	add, remove := s.diff(desired)
	for _, action := range []struct {
		name    string
		symbols []string
	}{{"subscribe", add}, {"unsubscribe", remove}} {
		for chunk := range slices.Chunk(action.symbols, frameSymbols) {
			frame := map[string]any{"action": action.name, "params": map[string]string{"symbols": strings.Join(chunk, ",")}}
			if err := s.send(ctx, frame); err != nil {
				return err
			}
			s.worker.logger.Info("websocket "+action.name+"d", "symbols", chunk)
		}
	}
	return nil
}

func (s *session) diff(desired []string) (add, remove []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, symbol := range desired {
		if !s.subscribed[symbol] {
			add = append(add, symbol)
			s.subscribed[symbol] = true
		}
	}
	for symbol := range s.subscribed {
		if !slices.Contains(desired, symbol) {
			remove = append(remove, symbol)
			delete(s.subscribed, symbol)
		}
	}
	slices.Sort(remove)
	return add, remove
}

func (s *session) send(ctx context.Context, frame any) error {
	data, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	writeCtx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	return s.conn.Write(writeCtx, websocket.MessageText, data)
}

func (w *Worker) desired() []string {
	var symbols []string
	for _, symbol := range w.index.Symbols(rules.ModeStream) {
		if !strings.HasPrefix(symbol, evalPrefix) {
			symbols = append(symbols, symbol)
		}
	}
	slices.Sort(symbols)
	return symbols
}
