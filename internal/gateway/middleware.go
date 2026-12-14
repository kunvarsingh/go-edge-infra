package gateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/kunvarsingh/go-edge-infra/internal/auth"
	"github.com/kunvarsingh/go-edge-infra/internal/observability"
)

// Middleware wraps an http.Handler with cross-cutting gateway behavior.
type Middleware func(http.Handler) http.Handler

// Chain composes middlewares in left-to-right execution order.
func Chain(h http.Handler, mws ...Middleware) http.Handler {
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}
	return h
}

type gwCtxKey struct{}

type reqMeta struct {
	requestID  string
	clientID   string
	tier       string
	cacheState string
}

func withReqMeta(ctx context.Context, m *reqMeta) context.Context {
	return context.WithValue(ctx, gwCtxKey{}, m)
}

func reqMetaFrom(ctx context.Context) *reqMeta {
	if m, ok := ctx.Value(gwCtxKey{}).(*reqMeta); ok {
		return m
	}
	return &reqMeta{clientID: "anonymous", tier: "free", cacheState: "BYPASS"}
}

type responseRecorder struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (r *responseRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *responseRecorder) Write(b []byte) (int, error) {
	n, err := r.ResponseWriter.Write(b)
	r.bytes += int64(n)
	return n, err
}

// RecoveryMiddleware catches handler panics and prevents process crashes.
func RecoveryMiddleware(logger *slog.Logger) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				if rec := recover(); rec != nil {
					if logger != nil {
						logger.Error("panic recovered", slog.Any("panic", rec), slog.String("path", r.URL.Path))
					}
					writeGatewayJSON(w, http.StatusInternalServerError, map[string]any{"error": "internal gateway error"})
				}
			}()
			next.ServeHTTP(w, r)
		})
	}
}

// ObservabilityMiddleware assigns X-Request-ID, logs via slog, records Prometheus metrics, and feeds per-client analytics.
func ObservabilityMiddleware(
	logger *slog.Logger,
	analytics *AnalyticsTracker,
	mReqs *observability.CounterVec,
	mDur *observability.HistogramVec,
) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			reqID := r.Header.Get("X-Request-ID")
			if reqID == "" {
				reqID = newRequestID()
			}
			meta := &reqMeta{
				requestID:  reqID,
				clientID:   clientIP(r),
				tier:       "free",
				cacheState: "BYPASS",
			}
			ctx := withReqMeta(observability.WithRequestID(r.Context(), reqID), meta)
			w.Header().Set("X-Request-ID", reqID)

			rec := &responseRecorder{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(rec, r.WithContext(ctx))

			dur := time.Since(start)
			if analytics != nil {
				analytics.RecordEvent(meta.clientID, meta.tier, rec.status, meta.cacheState, rec.bytes, dur)
			}
			if mReqs != nil {
				mReqs.Inc(r.Method, strconv.Itoa(rec.status), meta.cacheState)
			}
			if mDur != nil {
				mDur.Observe(dur.Seconds(), r.Method, meta.cacheState)
			}
			if logger != nil {
				logger.Info("gateway request",
					slog.String("request_id", reqID),
					slog.String("client_id", meta.clientID),
					slog.String("tier", meta.tier),
					slog.String("method", r.Method),
					slog.String("path", r.URL.Path),
					slog.Int("status", rec.status),
					slog.String("cache", meta.cacheState),
					slog.Duration("latency", dur),
				)
			}
		})
	}
}

// JWTAuthMiddleware validates HS256 Bearer tokens and extracts client identity & tier.
func JWTAuthMiddleware(secret []byte, requireAuth bool) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			meta := reqMetaFrom(r.Context())

			if apiKey := strings.TrimSpace(r.Header.Get("X-API-Key")); apiKey != "" {
				meta.clientID = "key:" + apiKey
				if strings.HasPrefix(apiKey, "ent_") {
					meta.tier = "enterprise"
				} else if strings.HasPrefix(apiKey, "pro_") {
					meta.tier = "pro"
				}
			}

			authHeader := r.Header.Get("Authorization")
			if authHeader == "" {
				if requireAuth && meta.clientID == clientIP(r) {
					w.Header().Set("WWW-Authenticate", `Bearer realm="gateway"`)
					writeGatewayJSON(w, http.StatusUnauthorized, map[string]any{"error": "missing authorization bearer token"})
					return
				}
				next.ServeHTTP(w, r)
				return
			}

			const prefix = "Bearer "
			if !strings.HasPrefix(authHeader, prefix) {
				writeGatewayJSON(w, http.StatusUnauthorized, map[string]any{"error": "authorization header must use Bearer scheme"})
				return
			}
			token := strings.TrimSpace(strings.TrimPrefix(authHeader, prefix))
			claims, err := auth.VerifyHS256(token, secret, time.Now())
			if err != nil {
				writeGatewayJSON(w, http.StatusUnauthorized, map[string]any{"error": err.Error()})
				return
			}

			if claims.Subject != "" {
				meta.clientID = claims.Subject
			}
			if claims.Tier != "" {
				meta.tier = strings.ToLower(claims.Tier)
			}
			r.Header.Set("X-Gateway-Client", meta.clientID)
			r.Header.Set("X-Gateway-Tier", meta.tier)
			next.ServeHTTP(w, r)
		})
	}
}

// RateLimitMiddleware enforces per-client token-bucket limits scaled by client tier.
func RateLimitMiddleware(
	limiter RateLimiter,
	baseRPS float64,
	baseBurst int,
	mLimited *observability.CounterVec,
) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			meta := reqMetaFrom(r.Context())
			rps, burst := scaleLimitsForTier(meta.tier, baseRPS, baseBurst)

			res, err := limiter.Allow(r.Context(), meta.clientID, rps, burst)
			if err != nil {
				// Fail open on unexpected error while still forwarding upstream.
				next.ServeHTTP(w, r)
				return
			}

			w.Header().Set("X-RateLimit-Limit", strconv.Itoa(res.Limit))
			w.Header().Set("X-RateLimit-Remaining", strconv.Itoa(max(0, res.Remaining)))
			w.Header().Set("X-RateLimit-Reset", fmt.Sprintf("%.2f", res.ResetAfter.Seconds()))

			if !res.Allowed {
				retrySec := int(res.RetryAfter.Seconds())
				if retrySec < 1 {
					retrySec = 1
				}
				w.Header().Set("Retry-After", strconv.Itoa(retrySec))
				if mLimited != nil {
					mLimited.Inc(meta.tier)
				}
				writeGatewayJSON(w, http.StatusTooManyRequests, map[string]any{
					"error":          "rate limit exceeded",
					"client_id":      meta.clientID,
					"tier":           meta.tier,
					"retry_after_ms": res.RetryAfter.Milliseconds(),
				})
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

type captureResponseWriter struct {
	header http.Header
	status int
	buf    bytes.Buffer
}

func (c *captureResponseWriter) Header() http.Header         { return c.header }
func (c *captureResponseWriter) WriteHeader(code int)        { c.status = code }
func (c *captureResponseWriter) Write(b []byte) (int, error) { return c.buf.Write(b) }

// CacheMiddleware caches GET/HEAD 200 responses with singleflight stampede protection.
func CacheMiddleware(cache ResponseCache, ttl time.Duration, sf *Singleflight) Middleware {
	if sf == nil {
		sf = &Singleflight{}
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			meta := reqMetaFrom(r.Context())
			if !isCacheableRequest(r) || ttl <= 0 {
				meta.cacheState = "BYPASS"
				w.Header().Set("X-Cache", "BYPASS")
				next.ServeHTTP(w, r)
				return
			}

			key := r.Method + ":" + r.URL.RequestURI()
			if cached, ok := cache.Get(r.Context(), key); ok {
				meta.cacheState = "HIT"
				writeCachedResponse(w, cached, "HIT")
				return
			}

			val, err, shared := sf.Do(key, func() (CachedResponse, error) {
				if cached, ok := cache.Get(r.Context(), key); ok {
					return cached, nil
				}
				cw := &captureResponseWriter{
					header: make(http.Header),
					status: http.StatusOK,
				}
				next.ServeHTTP(cw, r)

				resp := CachedResponse{
					StatusCode: cw.status,
					Headers:    cloneHeaders(cw.header),
					Body:       append([]byte(nil), cw.buf.Bytes()...),
				}
				if isCacheableResponse(cw.status, cw.header) {
					cache.Set(r.Context(), key, resp, ttl)
				}
				return resp, nil
			})
			if err != nil {
				writeGatewayJSON(w, http.StatusBadGateway, map[string]any{"error": err.Error()})
				return
			}

			if shared {
				meta.cacheState = "HIT"
				writeCachedResponse(w, val, "HIT")
				return
			}

			meta.cacheState = "MISS"
			writeCachedResponse(w, val, "MISS")
		})
	}
}

func writeCachedResponse(w http.ResponseWriter, resp CachedResponse, cacheHeader string) {
	for k, vals := range resp.Headers {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.Header().Set("X-Cache", cacheHeader)
	if cacheHeader == "HIT" && !resp.CachedAt.IsZero() {
		age := int(time.Since(resp.CachedAt).Seconds())
		if age < 0 {
			age = 0
		}
		w.Header().Set("Age", strconv.Itoa(age))
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(resp.Body)
}

func cloneHeaders(src http.Header) map[string][]string {
	dst := make(map[string][]string, len(src))
	for k, vals := range src {
		if strings.EqualFold(k, "Connection") || strings.EqualFold(k, "Transfer-Encoding") {
			continue
		}
		cp := make([]string, len(vals))
		copy(cp, vals)
		dst[k] = cp
	}
	return dst
}

func scaleLimitsForTier(tier string, baseRPS float64, baseBurst int) (float64, int) {
	switch tier {
	case "enterprise":
		return baseRPS * 5, baseBurst * 5
	case "pro":
		return baseRPS * 2, baseBurst * 2
	default:
		return baseRPS, baseBurst
	}
}

func clientIP(r *http.Request) string {
	if xff := r.Header.Get("X-Forwarded-For"); xff != "" {
		if parts := strings.Split(xff, ","); len(parts) > 0 {
			return strings.TrimSpace(parts[0])
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil && host != "" {
		return host
	}
	return r.RemoteAddr
}

func newRequestID() string {
	var b [6]byte
	_, _ = rand.Read(b[:])
	return "req_" + hex.EncodeToString(b[:])
}

func writeGatewayJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}
