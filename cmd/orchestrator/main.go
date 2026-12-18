package main

import (
	"context"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/alabahri/durable-webhook-orchestrator/internal/api"
	"github.com/alabahri/durable-webhook-orchestrator/internal/observability"
	"github.com/alabahri/durable-webhook-orchestrator/internal/outbox"
	"github.com/alabahri/durable-webhook-orchestrator/internal/ratelimit"
	"github.com/alabahri/durable-webhook-orchestrator/internal/worker"
)

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	port := envOrDefault("PORT", "8080")
	secret := envOrDefault("WEBHOOK_SIGNING_SECRET", "dev-signing-secret-change-in-prod")
	dbURL := os.Getenv("DATABASE_URL")
	workers, _ := strconv.Atoi(envOrDefault("WORKER_CONCURRENCY", "8"))
	if workers <= 0 {
		workers = 8
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	var store outbox.Store
	if dbURL != "" {
		pgStore, err := outbox.NewPostgresOutboxStore(ctx, dbURL, time.Now)
		if err != nil {
			logger.Error("failed to initialize PostgreSQL outbox store", "err", err)
			os.Exit(1)
		}
		if err := pgStore.EnsureSchema(ctx); err != nil {
			logger.Error("failed to apply PostgreSQL outbox schema", "err", err)
			os.Exit(1)
		}
		defer pgStore.Close()
		store = pgStore
		logger.Info("using PostgreSQL FOR UPDATE SKIP LOCKED outbox store")
	} else {
		store = outbox.NewMemoryOutboxStore(time.Now)
		logger.Info("DATABASE_URL not set; using in-memory outbox store")
	}

	limiter := ratelimit.NewTokenBucketLimiter(50.0, 100, time.Now)
	metrics := &observability.Metrics{}

	pool := worker.NewPool(store, limiter, metrics, logger, worker.Config{
		NumWorkers:    workers,
		BatchSize:     32,
		PollInterval:  50 * time.Millisecond,
		BaseBackoff:   250 * time.Millisecond,
		MaxBackoff:    10 * time.Second,
		HTTPTimeout:   5 * time.Second,
		SigningSecret: secret,
	})
	pool.Start(ctx)

	if rec, ok := store.(outbox.RecoveryStore); ok {
		go func() {
			ticker := time.NewTicker(15 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if n := rec.RecoverStaleDeliveries(time.Now().Add(-30 * time.Second)); n > 0 {
						logger.Warn("recovered stale in-flight webhook deliveries", "count", n)
					}
				}
			}
		}()
	}

	srv := api.NewServer(store, metrics, false)
	httpSrv := &http.Server{
		Addr:         ":" + port,
		Handler:      srv.Handler(),
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
	}

	go func() {
		logger.Info("durable-webhook-orchestrator listening", "port", port, "workers", workers)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			logger.Error("HTTP server error", "err", err)
			cancel()
		}
	}()

	<-ctx.Done()
	logger.Info("Graceful shutdown initiated")
	shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer shutCancel()
	_ = httpSrv.Shutdown(shutCtx)
	pool.Wait()
	logger.Info("Shutdown complete")
}
