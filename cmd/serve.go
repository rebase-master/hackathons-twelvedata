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
	"sync"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/spf13/cobra"

	alertscontroller "github.com/rebase-master/hackathons-twelvedata/app/alerts/controller"
	alertsrepository "github.com/rebase-master/hackathons-twelvedata/app/alerts/repository"
	alerts "github.com/rebase-master/hackathons-twelvedata/app/alerts/service"
	dailycontroller "github.com/rebase-master/hackathons-twelvedata/app/daily/controller"
	daily "github.com/rebase-master/hackathons-twelvedata/app/daily/service"
	dailyworker "github.com/rebase-master/hackathons-twelvedata/app/daily/worker"
	database "github.com/rebase-master/hackathons-twelvedata/app/database/repository"
	marketdata "github.com/rebase-master/hackathons-twelvedata/app/marketdata/service"
	rulescontroller "github.com/rebase-master/hackathons-twelvedata/app/rules/controller"
	rulesrepository "github.com/rebase-master/hackathons-twelvedata/app/rules/repository"
	rules "github.com/rebase-master/hackathons-twelvedata/app/rules/service"
	server "github.com/rebase-master/hackathons-twelvedata/app/server/controller"
	streamcontroller "github.com/rebase-master/hackathons-twelvedata/app/stream/controller"
	streamrepository "github.com/rebase-master/hackathons-twelvedata/app/stream/repository"
	stream "github.com/rebase-master/hackathons-twelvedata/app/stream/service"
	"github.com/rebase-master/hackathons-twelvedata/app/stream/worker"
)

const (
	defaultDBPath   = "data/engine.db"
	defaultPort     = "8080"
	shutdownTimeout = 10 * time.Second
	webSocketURL    = "wss://ws.twelvedata.com/v1/quotes/price"
	restURL         = "https://api.twelvedata.com"
)

func init() {
	rootCmd.AddCommand(&cobra.Command{
		Use:   "serve",
		Short: "Run the HTTP API",
		RunE: func(*cobra.Command, []string) error {
			logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
			ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
			defer stop()
			cfg, err := settingsFromEnv(os.Getenv)
			if err != nil {
				return err
			}
			listener, err := net.Listen("tcp", ":"+cfg.Port)
			if err != nil {
				return err
			}
			return run(ctx, logger, listener, cfg)
		},
	})
}

type settings struct {
	Port         string
	DBPath       string
	APIKey       string
	WebSocket    bool
	WebSocketURL string
	RESTURL      string
}

func settingsFromEnv(get func(string) string) (settings, error) {
	cfg := settings{
		Port:         orDefault(get("PORT"), defaultPort),
		DBPath:       orDefault(get("DB_PATH"), defaultDBPath),
		APIKey:       get("TWELVEDATA_API_KEY"),
		WebSocket:    get("WEBSOCKET") == "on",
		WebSocketURL: webSocketURL,
		RESTURL:      restURL,
	}
	if cfg.WebSocket && cfg.APIKey == "" {
		return settings{}, errors.New("TWELVEDATA_API_KEY is required when WEBSOCKET=on")
	}
	return cfg, nil
}

func run(ctx context.Context, logger *slog.Logger, listener net.Listener, cfg settings) error {
	if err := os.MkdirAll(filepath.Dir(cfg.DBPath), 0o755); err != nil {
		return err
	}
	store, err := database.Open(cfg.DBPath)
	if err != nil {
		return err
	}
	defer func() { _ = store.Close() }()

	rulesService, err := rules.New(ctx, rulesrepository.NewRules(store))
	if err != nil {
		return err
	}
	alertsRepo := alertsrepository.NewAlerts(store)
	alertsService := alerts.New(alertsRepo)
	ingest, err := stream.New(ctx, store, rulesService, alertsService, streamrepository.NewState(store))
	if err != nil {
		return err
	}
	workerCtx, stopWorker := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer func() {
		stopWorker()
		workers.Wait()
	}()
	client := marketdata.New(marketdata.Config{BaseURL: cfg.RESTURL, APIKey: cfg.APIKey})
	dailyService := daily.New(client)
	if cfg.APIKey != "" {
		w := dailyworker.New(store, rulesService, dailyService, alertsService, alertsRepo, logger)
		workers.Add(1)
		go func() {
			defer workers.Done()
			w.Run(workerCtx)
		}()
	}
	if cfg.WebSocket {
		w := worker.New(worker.DefaultConfig(cfg.WebSocketURL, cfg.APIKey), ingest, rulesService, logger)
		warmup := worker.NewWarmup(client, ingest, rulesService, logger)
		workers.Add(2)
		go func() {
			defer workers.Done()
			w.Run(workerCtx)
		}()
		go func() {
			defer workers.Done()
			warmup.Run(workerCtx)
		}()
	}
	gin.SetMode(gin.ReleaseMode)
	srv := &http.Server{
		Handler: server.New(logger,
			rulescontroller.New(rulesService).Register,
			alertscontroller.New(alertsRepo).Register,
			dailycontroller.New(rulesService, dailyService).Register,
			streamcontroller.New(ingest).Register),
		ReadHeaderTimeout: 10 * time.Second,
	}

	failed := make(chan error, 1)
	go func() { failed <- srv.Serve(listener) }()
	logger.Info("listening", "addr", listener.Addr().String(), "db", cfg.DBPath)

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

func orDefault(value, fallback string) string {
	if value != "" {
		return value
	}
	return fallback
}
