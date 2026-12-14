package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/kunvarsingh/go-edge-infra/internal/gateway"
	"github.com/kunvarsingh/go-edge-infra/internal/observability"
)

func main() {
	logFormat := envStr("GATEWAY_LOG_FORMAT", "json")
	logger := observability.NewLogger("gateway-proxy", logFormat, os.Stdout)
	reg := observability.NewRegistry()

	cfg := gateway.DefaultConfig()
	cfg.UpstreamURL = envStr("GATEWAY_UPSTREAM_URL", cfg.UpstreamURL)
	cfg.JWTSecret = envStr("GATEWAY_JWT_SECRET", cfg.JWTSecret)
	cfg.RequireAuth = envBool("GATEWAY_REQUIRE_AUTH", cfg.RequireAuth)
	cfg.RateLimitRPS = envFloat("GATEWAY_RATE_LIMIT_RPS", cfg.RateLimitRPS)
	cfg.RateLimitBurst = envInt("GATEWAY_RATE_LIMIT_BURST", cfg.RateLimitBurst)
	cfg.CacheTTL = envDuration("GATEWAY_CACHE_TTL", cfg.CacheTTL)
	cfg.CacheMaxEntries = envInt("GATEWAY_CACHE_MAX_ENTRIES", cfg.CacheMaxEntries)
	cfg.RedisAddr = envStr("REDIS_ADDR", "")
	cfg.RedisPassword = envStr("REDIS_PASSWORD", "")

	gw, err := gateway.NewServer(cfg, logger, reg)
	if err != nil {
		logger.Error("failed to initialize gateway", slog.String("error", err.Error()))
		os.Exit(1)
	}
	if gw.Redis != nil {
		pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := gw.Redis.Ping(pingCtx); err != nil {
			logger.Warn("redis ping failed; gateway will fail-open to local sharded limiter/cache until redis recovers",
				slog.String("redis_addr", cfg.RedisAddr),
				slog.String("error", err.Error()),
			)
		} else {
			logger.Info("connected to redis backend", slog.String("redis_addr", cfg.RedisAddr))
		}
		cancel()
	}

	addr := envStr("GATEWAY_ADDR", ":8080")
	srv := &http.Server{
		Addr:              addr,
		Handler:           gw.Handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       90 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		logger.Info("api gateway listening",
			slog.String("addr", addr),
			slog.String("mode", gw.Mode),
			slog.String("upstream", cfg.UpstreamURL),
			slog.Float64("rps", cfg.RateLimitRPS),
			slog.Int("burst", cfg.RateLimitBurst),
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("gateway http server error", slog.String("error", err.Error()))
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	logger.Info("shutdown signal received, draining gateway connections")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Warn("gateway shutdown warning", slog.String("error", err.Error()))
	}
	if gw.Redis != nil {
		_ = gw.Redis.Close()
	}
	logger.Info("api gateway stopped cleanly")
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

func envFloat(key string, fallback float64) float64 {
	if v := os.Getenv(key); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			return f
		}
	}
	return fallback
}

func envBool(key string, fallback bool) bool {
	if v := os.Getenv(key); v != "" {
		return strings.EqualFold(v, "true") || v == "1"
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
