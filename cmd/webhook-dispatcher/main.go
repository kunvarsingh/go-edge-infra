package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/kunvarsingh/go-edge-infra/internal/dispatcher"
	"github.com/kunvarsingh/go-edge-infra/internal/observability"
)

func main() {
	logFormat := envStr("DISPATCHER_LOG_FORMAT", "json")
	logger := observability.NewLogger("webhook-dispatcher", logFormat, os.Stdout)
	reg := observability.NewRegistry()

	cfg := dispatcher.DefaultConfig()
	cfg.Workers = envInt("DISPATCHER_WORKERS", cfg.Workers)
	cfg.QueueSize = envInt("DISPATCHER_QUEUE_SIZE", cfg.QueueSize)
	cfg.MaxRetries = envInt("DISPATCHER_MAX_RETRIES", cfg.MaxRetries)
	cfg.BaseBackoff = envDuration("DISPATCHER_BASE_BACKOFF", cfg.BaseBackoff)
	cfg.MaxBackoff = envDuration("DISPATCHER_MAX_BACKOFF", cfg.MaxBackoff)
	cfg.RequestTimeout = envDuration("DISPATCHER_REQUEST_TIMEOUT", cfg.RequestTimeout)
	cfg.DefaultSecret = envStr("DISPATCHER_HMAC_SECRET", cfg.DefaultSecret)
	cfg.Breaker.FailureThreshold = envInt("DISPATCHER_CB_FAILURE_THRESHOLD", cfg.Breaker.FailureThreshold)
	cfg.Breaker.ResetTimeout = envDuration("DISPATCHER_CB_RESET_TIMEOUT", cfg.Breaker.ResetTimeout)

	engine := dispatcher.NewEngine(cfg, logger, reg)
	addr := envStr("DISPATCHER_ADDR", ":8081")

	srv := &http.Server{
		Addr:              addr,
		Handler:           dispatcher.NewHandler(engine, logger),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		logger.Info("webhook dispatcher listening",
			slog.String("addr", addr),
			slog.Int("workers", cfg.Workers),
			slog.Int("queue_size", cfg.QueueSize),
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server error", slog.String("error", err.Error()))
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	logger.Info("shutdown signal received, draining connections and worker pool")

	httpCtx, httpCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer httpCancel()
	if err := srv.Shutdown(httpCtx); err != nil {
		logger.Warn("http server shutdown warning", slog.String("error", err.Error()))
	}

	engineCtx, engineCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer engineCancel()
	if err := engine.Shutdown(engineCtx); err != nil {
		logger.Warn("dispatcher shutdown timeout", slog.String("error", err.Error()))
	}
	logger.Info("webhook dispatcher stopped cleanly")
}

func envStr(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return fallback
}

func envDuration(key string, fallback time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return fallback
}
