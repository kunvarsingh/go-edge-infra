package gateway

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kunvarsingh/go-edge-infra/internal/auth"
	"github.com/kunvarsingh/go-edge-infra/internal/observability"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func handlerTransport(h http.Handler) http.RoundTripper {
	return roundTripFunc(func(r *http.Request) (*http.Response, error) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		return rec.Result(), nil
	})
}

func TestGatewayJWTAuthRateLimitSingleflightCacheAndAnalytics(t *testing.T) {
	var upstreamCalls atomic.Int32
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := upstreamCalls.Add(1)
		time.Sleep(15 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"upstream_call": n,
			"client":        r.Header.Get("X-Gateway-Client"),
			"tier":          r.Header.Get("X-Gateway-Tier"),
		})
	})

	cfg := DefaultConfig()
	cfg.UpstreamURL = "http://upstream.local"
	cfg.JWTSecret = "test_gateway_secret"
	cfg.RequireAuth = true
	cfg.RateLimitRPS = 2
	cfg.RateLimitBurst = 5
	cfg.CacheTTL = 5 * time.Second
	cfg.Transport = handlerTransport(upstream)

	srv, err := NewServer(cfg, observability.NewLogger("test-gw", "text", io.Discard), observability.NewRegistry())
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}

	// 1. Unauthenticated request must return 401.
	req := httptest.NewRequest(http.MethodGet, "/api/v1/rates", nil)
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without JWT, got %d", rec.Code)
	}

	// Mint valid "free" tier token.
	tok, err := auth.SignHS256(auth.Claims{
		Subject:   "fintech_app",
		Tier:      "free",
		ExpiresAt: time.Now().Add(time.Hour).Unix(),
	}, []byte(cfg.JWTSecret))
	if err != nil {
		t.Fatal(err)
	}

	// 2. Concurrent identical cache misses must coalesce via singleflight into 1 upstream call.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := httptest.NewRequest(http.MethodGet, "/api/v1/rates", nil)
			r.Header.Set("Authorization", "Bearer "+tok)
			w := httptest.NewRecorder()
			srv.Handler.ServeHTTP(w, r)
			if w.Code != http.StatusOK {
				t.Errorf("expected 200 OK, got %d", w.Code)
			}
		}()
	}
	wg.Wait()

	if calls := upstreamCalls.Load(); calls != 1 {
		t.Fatalf("expected singleflight to coalesce into 1 upstream call, got %d", calls)
	}

	// 3. Subsequent request must be served as X-Cache: HIT without touching upstream.
	hitReq := httptest.NewRequest(http.MethodGet, "/api/v1/rates", nil)
	hitReq.Header.Set("Authorization", "Bearer "+tok)
	hitRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(hitRec, hitReq)
	if hitRec.Header().Get("X-Cache") != "HIT" {
		t.Fatalf("expected X-Cache: HIT, got %q", hitRec.Header().Get("X-Cache"))
	}
	if upstreamCalls.Load() != 1 {
		t.Fatalf("cache HIT should not call upstream, calls=%d", upstreamCalls.Load())
	}

	// 4. Exhaust remaining burst (we used 5 tokens out of burst=5) -> 6th request must 429.
	rlReq := httptest.NewRequest(http.MethodGet, "/api/v1/rates", nil)
	rlReq.Header.Set("Authorization", "Bearer "+tok)
	rlRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rlRec, rlReq)
	if rlRec.Code != http.StatusTooManyRequests {
		t.Fatalf("expected 429 Too Many Requests after burst exhaustion, got %d", rlRec.Code)
	}
	if rlRec.Header().Get("Retry-After") == "" {
		t.Fatal("expected Retry-After header on 429")
	}

	// 5. Verify analytics & /metrics endpoints.
	aReq := httptest.NewRequest(http.MethodGet, "/_gateway/analytics", nil)
	aRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(aRec, aReq)
	if aRec.Code != http.StatusOK || !strings.Contains(aRec.Body.String(), "fintech_app") {
		t.Fatalf("unexpected analytics output: %s", aRec.Body.String())
	}

	mReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	mRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(mRec, mReq)
	if !strings.Contains(mRec.Body.String(), "gateway_requests_total") {
		t.Fatalf("expected gateway_requests_total in /metrics")
	}
}

func TestShardedTokenBucketRefillAndCleanup(t *testing.T) {
	now := time.Unix(1700000000, 0)
	tb := NewShardedTokenBucket()
	tb.nowFn = func() time.Time { return now }

	res, err := tb.Allow(context.Background(), "c1", 10, 2)
	if err != nil || !res.Allowed || res.Remaining != 1 {
		t.Fatalf("unexpected first result: %+v err=%v", res, err)
	}
	res, _ = tb.Allow(context.Background(), "c1", 10, 2)
	if !res.Allowed || res.Remaining != 0 {
		t.Fatalf("unexpected second result: %+v", res)
	}
	res, _ = tb.Allow(context.Background(), "c1", 10, 2)
	if res.Allowed {
		t.Fatalf("expected 3rd request to be rate-limited: %+v", res)
	}

	// Advance clock by 200ms -> +2 tokens refilled at 10 RPS.
	now = now.Add(200 * time.Millisecond)
	res, _ = tb.Allow(context.Background(), "c1", 10, 2)
	if !res.Allowed {
		t.Fatalf("expected refill after 200ms, got %+v", res)
	}

	// Cleanup stale entries.
	now = now.Add(10 * time.Minute)
	if evicted := tb.Cleanup(5 * time.Minute); evicted != 1 {
		t.Fatalf("expected 1 evicted bucket, got %d", evicted)
	}
}

func BenchmarkShardedTokenBucketParallel(b *testing.B) {
	tb := NewShardedTokenBucket()
	keys := []string{"client_a", "client_b", "client_c", "client_d", "client_e", "client_f", "client_g", "client_h"}
	ctx := context.Background()

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			_, _ = tb.Allow(ctx, keys[i&7], 100000, 100000)
			i++
		}
	})
}

func BenchmarkGatewayCacheHit(b *testing.B) {
	upstream := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})

	cfg := DefaultConfig()
	cfg.UpstreamURL = "http://upstream.local"
	cfg.RateLimitRPS = 1_000_000
	cfg.RateLimitBurst = 1_000_000
	cfg.CacheTTL = time.Minute
	cfg.Transport = handlerTransport(upstream)

	srv, err := NewServer(cfg, observability.NewLogger("bench", "text", io.Discard), observability.NewRegistry())
	if err != nil {
		b.Fatal(err)
	}

	// Warm cache.
	warmReq := httptest.NewRequest(http.MethodGet, "/api/bench", nil)
	warmRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(warmRec, warmReq)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodGet, "/api/bench", nil)
		rec := httptest.NewRecorder()
		srv.Handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("unexpected status %d", rec.Code)
		}
	}
}
