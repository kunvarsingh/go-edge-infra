package gateway

import (
	"encoding/json"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"time"

	"github.com/kunvarsingh/go-edge-infra/internal/auth"
	"github.com/kunvarsingh/go-edge-infra/internal/observability"
	"github.com/kunvarsingh/go-edge-infra/internal/redis"
)

// Config configures the API Gateway & Reverse Proxy.
type Config struct {
	UpstreamURL     string
	JWTSecret       string
	RequireAuth     bool
	RateLimitRPS    float64
	RateLimitBurst  int
	CacheTTL        time.Duration
	CacheMaxEntries int
	RedisAddr       string
	RedisPassword   string
	Transport       http.RoundTripper
}

// DefaultConfig returns sensible local defaults.
func DefaultConfig() Config {
	return Config{
		UpstreamURL:     "http://localhost:9090",
		JWTSecret:       "gw_dev_hs256_secret_key",
		RequireAuth:     false,
		RateLimitRPS:    50,
		RateLimitBurst:  100,
		CacheTTL:        30 * time.Second,
		CacheMaxEntries: 2048,
	}
}

// Server wraps the configured gateway HTTP handler, stores, and telemetry.
type Server struct {
	Handler   http.Handler
	Limiter   RateLimiter
	Cache     ResponseCache
	Analytics *AnalyticsTracker
	Metrics   *observability.Registry
	Redis     *redis.Client
	Mode      string
}

// NewServer constructs a complete API Gateway handler with middleware chain and control endpoints.
func NewServer(cfg Config, logger *slog.Logger, reg *observability.Registry) (*Server, error) {
	target, err := url.Parse(cfg.UpstreamURL)
	if err != nil || target.Scheme == "" || target.Host == "" {
		return nil, err
	}
	if logger == nil {
		logger = observability.NewLogger("gateway-proxy", "json", nil)
	}
	if reg == nil {
		reg = observability.NewRegistry()
	}

	var limiter RateLimiter
	var cache ResponseCache
	var redisClient *redis.Client
	mode := "memory"

	if cfg.RedisAddr != "" {
		redisClient = redis.NewClient(cfg.RedisAddr, cfg.RedisPassword, 32)
		limiter = NewRedisTokenBucket(redisClient, "gw:rl:")
		cache = NewRedisCache(redisClient, "gw:cache:", cfg.CacheMaxEntries)
		mode = "redis"
	} else {
		limiter = NewShardedTokenBucket()
		cache = NewMemoryCache(cfg.CacheMaxEntries)
	}

	analytics := NewAnalyticsTracker()

	mReqs := reg.Counter(
		"gateway_requests_total",
		"Total API gateway requests by HTTP method, status, and cache outcome.",
		"method", "status", "cache",
	)
	mDur := reg.Histogram(
		"gateway_request_duration_seconds",
		"API gateway request latency in seconds.",
		[]float64{0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1},
		"method", "cache",
	)
	mLimited := reg.Counter(
		"gateway_rate_limited_total",
		"Total requests rejected by token-bucket rate limiter.",
		"tier",
	)

	proxy := httputil.NewSingleHostReverseProxy(target)
	if cfg.Transport != nil {
		proxy.Transport = cfg.Transport
	} else {
		proxy.Transport = &http.Transport{
			DialContext: (&net.Dialer{
				Timeout:   3 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			MaxIdleConns:        512,
			MaxIdleConnsPerHost: 128,
			IdleConnTimeout:     90 * time.Second,
		}
	}
	defaultDirector := proxy.Director
	proxy.Director = func(req *http.Request) {
		defaultDirector(req)
		req.Host = target.Host
		if rid := observability.RequestIDFromContext(req.Context()); rid != "" {
			req.Header.Set("X-Request-ID", rid)
		}
	}
	proxy.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
		logger.Warn("upstream proxy error", slog.String("error", err.Error()), slog.String("path", r.URL.Path))
		writeGatewayJSON(w, http.StatusBadGateway, map[string]any{
			"error":  "upstream unavailable",
			"detail": err.Error(),
		})
	}

	secretBytes := []byte(cfg.JWTSecret)
	sf := &Singleflight{}

	proxiedChain := Chain(
		proxy,
		RecoveryMiddleware(logger),
		ObservabilityMiddleware(logger, analytics, mReqs, mDur),
		JWTAuthMiddleware(secretBytes, cfg.RequireAuth),
		RateLimitMiddleware(limiter, cfg.RateLimitRPS, cfg.RateLimitBurst, mLimited),
		CacheMiddleware(cache, cfg.CacheTTL, sf),
	)

	root := http.NewServeMux()
	root.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeGatewayJSON(w, http.StatusOK, map[string]any{
			"status":   "ok",
			"service":  "gateway-proxy",
			"mode":     mode,
			"upstream": cfg.UpstreamURL,
		})
	})
	root.Handle("GET /metrics", reg.Handler())
	root.HandleFunc("GET /playground", serveGatewayPlayground)

	root.HandleFunc("GET /_gateway/analytics", func(w http.ResponseWriter, _ *http.Request) {
		writeGatewayJSON(w, http.StatusOK, map[string]any{
			"mode":    mode,
			"cache":   cache.Stats(),
			"clients": analytics.Snapshot(),
		})
	})

	root.HandleFunc("POST /_gateway/cache/purge", func(w http.ResponseWriter, r *http.Request) {
		cache.Purge(r.Context())
		writeGatewayJSON(w, http.StatusOK, map[string]any{"purged": true})
	})

	root.HandleFunc("POST /_gateway/token", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Subject string `json:"sub"`
			Tier    string `json:"tier"`
			TTLSec  int64  `json:"ttl_seconds"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			writeGatewayJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON"})
			return
		}
		if body.Subject == "" {
			body.Subject = "client_demo"
		}
		if body.Tier == "" {
			body.Tier = "pro"
		}
		if body.TTLSec <= 0 {
			body.TTLSec = 3600
		}
		now := time.Now()
		tok, err := auth.SignHS256(auth.Claims{
			Subject:   body.Subject,
			Tier:      body.Tier,
			Issuer:    "go-edge-infra-gateway",
			IssuedAt:  now.Unix(),
			ExpiresAt: now.Add(time.Duration(body.TTLSec) * time.Second).Unix(),
		}, secretBytes)
		if err != nil {
			writeGatewayJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		writeGatewayJSON(w, http.StatusOK, map[string]any{
			"token":      tok,
			"sub":        body.Subject,
			"tier":       body.Tier,
			"expires_in": body.TTLSec,
		})
	})

	root.Handle("/", proxiedChain)

	return &Server{
		Handler:   root,
		Limiter:   limiter,
		Cache:     cache,
		Analytics: analytics,
		Metrics:   reg,
		Redis:     redisClient,
		Mode:      mode,
	}, nil
}
