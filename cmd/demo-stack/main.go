package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/kunvarsingh/go-edge-infra/internal/dispatcher"
	"github.com/kunvarsingh/go-edge-infra/internal/gateway"
	"github.com/kunvarsingh/go-edge-infra/internal/observability"
)

func main() {
	logger := observability.NewLogger("demo-stack", "text", os.Stdout)

	var upstreamHits atomic.Int64
	upstreamMux := http.NewServeMux()
	upstreamMux.HandleFunc("/api/v1/rates", func(w http.ResponseWriter, _ *http.Request) {
		n := upstreamHits.Add(1)
		time.Sleep(25 * time.Millisecond) // Simulates upstream DB/third-party API latency.
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"source":          "upstream-mock",
			"upstream_hits":   n,
			"btc_usd":         98420.50,
			"eth_usd":         3610.25,
			"server_time_utc": time.Now().UTC(),
		})
	})
	upstreamMux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"echo_path": r.URL.Path,
			"client":    r.Header.Get("X-Gateway-Client"),
			"tier":      r.Header.Get("X-Gateway-Tier"),
		})
	})
	upstreamSrv := &http.Server{Addr: ":9090", Handler: upstreamMux}

	const webhookSecret = "whsec_dev_super_secret_key"
	var verifiedWebhooks atomic.Int64
	sinkMux := http.NewServeMux()
	sinkMux.HandleFunc("POST /webhooks", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sig := r.Header.Get("X-Webhook-Signature")
		valid := dispatcher.VerifySignature([]byte(webhookSecret), sig, body, time.Now(), 5*time.Minute)
		if !valid {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		count := verifiedWebhooks.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"verified": true, "received_total": count})
	})
	sinkSrv := &http.Server{Addr: ":9091", Handler: sinkMux}

	dispCfg := dispatcher.DefaultConfig()
	dispCfg.DefaultSecret = webhookSecret
	dispCfg.BaseBackoff = 150 * time.Millisecond
	dispCfg.MaxBackoff = 2 * time.Second
	dispEngine := dispatcher.NewEngine(dispCfg, logger.With("component", "dispatcher"), observability.NewRegistry())
	dispSrv := &http.Server{Addr: ":8081", Handler: dispatcher.NewHandler(dispEngine, logger)}

	gwCfg := gateway.DefaultConfig()
	gwCfg.UpstreamURL = "http://127.0.0.1:9090"
	gwCfg.RateLimitRPS = 15
	gwCfg.RateLimitBurst = 20
	gw, err := gateway.NewServer(gwCfg, logger.With("component", "gateway"), observability.NewRegistry())
	if err != nil {
		logger.Error("failed to start gateway", slog.String("error", err.Error()))
		os.Exit(1)
	}
	gwSrv := &http.Server{Addr: ":8080", Handler: gw.Handler}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	start := func(name string, s *http.Server) {
		go func() {
			if err := s.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("server error", slog.String("server", name), slog.String("error", err.Error()))
			}
		}()
	}

	start("upstream", upstreamSrv)
	start("webhook-sink", sinkSrv)
	start("dispatcher", dispSrv)
	start("gateway", gwSrv)

	logger.Info("demo stack running",
		slog.String("gateway_playground", "http://localhost:8080/playground"),
		slog.String("dispatcher_playground", "http://localhost:8081/playground"),
		slog.String("mock_upstream", "http://localhost:9090/api/v1/rates"),
		slog.String("mock_webhook_sink", "http://localhost:9091/webhooks"),
	)

	<-ctx.Done()
	logger.Info("shutting down demo stack")

	shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = gwSrv.Shutdown(shCtx)
	_ = dispSrv.Shutdown(shCtx)
	_ = dispEngine.Shutdown(shCtx)
	_ = sinkSrv.Shutdown(shCtx)
	_ = upstreamSrv.Shutdown(shCtx)
}
