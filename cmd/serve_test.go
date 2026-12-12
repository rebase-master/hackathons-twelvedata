package cmd

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestSettingsFromEnv(t *testing.T) {
	env := func(pairs map[string]string) func(string) string {
		return func(key string) string { return pairs[key] }
	}
	cfg, err := settingsFromEnv(env(map[string]string{}))
	if err != nil || cfg.Port != defaultPort || cfg.DBPath != defaultDBPath || cfg.WebSocket {
		t.Fatalf("defaults: %+v, %v", cfg, err)
	}
	for _, value := range []string{"", "off", "ON", "true", "1"} {
		if cfg, _ := settingsFromEnv(env(map[string]string{"WEBSOCKET": value})); cfg.WebSocket {
			t.Fatalf("WEBSOCKET=%q must leave the worker off", value)
		}
	}
	cfg, err = settingsFromEnv(env(map[string]string{"WEBSOCKET": "on", "TWELVEDATA_API_KEY": "k", "PORT": "9", "EVAL_TOKEN": "t"}))
	if err != nil || !cfg.WebSocket || cfg.APIKey != "k" || cfg.Port != "9" || cfg.EvalToken != "t" {
		t.Fatalf("on: %+v, %v", cfg, err)
	}
	if _, err := settingsFromEnv(env(map[string]string{"WEBSOCKET": "on"})); err == nil {
		t.Fatal("WEBSOCKET=on without an API key must fail")
	}
}

func TestRunStartsTheWebSocketWorkerOnlyWhenEnabled(t *testing.T) {
	frames := make(chan string, 8)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		for {
			_, data, err := conn.Read(context.Background())
			if err != nil {
				return
			}
			frames <- string(data)
		}
	}))
	defer upstream.Close()
	cfg := settings{
		DBPath: filepath.Join(t.TempDir(), "engine.db"), APIKey: "k", WebSocket: true,
		WebSocketURL: "ws" + strings.TrimPrefix(upstream.URL, "http"),
	}
	base, stop := startServer(t, cfg)
	defer stop()
	rule := `{"symbols":["BTC/USD"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`
	resp, err := http.Post(base+"/users/u1/rules", "application/json", strings.NewReader(rule))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	select {
	case frame := <-frames:
		if frame != `{"action":"subscribe","params":{"symbols":"BTC/USD"}}` {
			t.Fatalf("frame %q", frame)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not subscribe")
	}
}

func startServer(t *testing.T, cfg settings) (string, func()) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	go func() { done <- run(ctx, logger, listener, cfg) }()
	return "http://" + listener.Addr().String(), func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("server did not shut down")
		}
	}
}

func TestRunServesAndShutsDownGracefully(t *testing.T) {
	base, stop := startServer(t, settings{DBPath: filepath.Join(t.TempDir(), "nested", "engine.db")})
	defer stop()
	resp, err := http.Get(base + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
}
