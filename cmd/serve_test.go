package cmd

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"testing"
	"time"
)

func TestEnvOr(t *testing.T) {
	t.Setenv("ENGINE_TEST_SET", "value")
	t.Setenv("ENGINE_TEST_EMPTY", "")
	if got := envOr("ENGINE_TEST_SET", "fallback"); got != "value" {
		t.Fatalf("got %q", got)
	}
	if got := envOr("ENGINE_TEST_EMPTY", "fallback"); got != "fallback" {
		t.Fatalf("got %q", got)
	}
}

func TestRunServesAndShutsDownGracefully(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	go func() {
		done <- run(ctx, logger, listener, settings{DBPath: filepath.Join(t.TempDir(), "nested", "engine.db")})
	}()

	resp, err := http.Get("http://" + listener.Addr().String() + "/healthz")
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d", resp.StatusCode)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("server did not shut down")
	}
}
