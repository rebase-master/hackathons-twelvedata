package cmd

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/spf13/cobra"

	alertscontroller "github.com/rebase-master/hackathons-twelvedata/app/alerts/controller"
	alertsrepository "github.com/rebase-master/hackathons-twelvedata/app/alerts/repository"
	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	rulescontroller "github.com/rebase-master/hackathons-twelvedata/app/rules/controller"
	rulesrepository "github.com/rebase-master/hackathons-twelvedata/app/rules/repository"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	server "github.com/rebase-master/hackathons-twelvedata/app/server/controller"
)

const (
	defaultDBPath   = "data/engine.db"
	defaultPort     = "8080"
	shutdownTimeout = 10 * time.Second
)

func init() {
	rootCmd.AddCommand(&cobra.Command{
		Use:   "serve",
		Short: "Run the HTTP API",
		RunE: func(*cobra.Command, []string) error {
			logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
			ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()
			listener, err := net.Listen("tcp", ":"+envOr("PORT", defaultPort))
			if err != nil {
				return err
			}
			return run(ctx, logger, listener, envOr("DB_PATH", defaultDBPath))
		},
	})
}

func run(ctx context.Context, logger *slog.Logger, listener net.Listener, dbPath string) error {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o755); err != nil {
		return err
	}
	store, err := database.Open(dbPath)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	rulesService, err := rules.New(ctx, rulesrepository.NewRules(store))
	if err != nil {
		return err
	}
	gin.SetMode(gin.ReleaseMode)
	srv := &http.Server{
		Handler: server.New(logger,
			rulescontroller.New(rulesService).Register,
			alertscontroller.New(alertsrepository.NewAlerts(store)).Register),
		ReadHeaderTimeout: 10 * time.Second,
	}

	failed := make(chan error, 1)
	go func() { failed <- srv.Serve(listener) }()
	logger.Info("listening", "addr", listener.Addr().String(), "db", dbPath)

	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	if err := <-failed; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func envOr(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}
