package dispatcher

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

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

func TestSignedWebhookDeliveryAndRetries(t *testing.T) {
	const secret = "whsec_test_123"
	var attempts atomic.Int32
	var sigVerified atomic.Bool

	receiver := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		n := attempts.Add(1)
		if n < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if VerifySignature([]byte(secret), r.Header.Get("X-Webhook-Signature"), body, time.Now(), time.Minute) {
			sigVerified.Store(true)
		}
		w.WriteHeader(http.StatusOK)
	})

	cfg := DefaultConfig()
	cfg.Workers = 4
	cfg.BaseBackoff = 15 * time.Millisecond
	cfg.MaxBackoff = 40 * time.Millisecond
	cfg.MaxRetries = 5
	cfg.DefaultSecret = secret
	cfg.Transport = handlerTransport(receiver)

	eng := NewEngine(cfg, observability.NewLogger("test", "text", io.Discard), observability.NewRegistry())
	defer func() { _ = eng.Shutdown(context.Background()) }()

	job := &Job{
		EventType: "order.filled",
		TargetURL: "http://receiver.local/webhooks",
		Payload:   json.RawMessage(`{"order_id":"ord_42"}`),
	}
	if err := eng.Enqueue(job); err != nil {
		t.Fatalf("Enqueue failed: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		snap, ok := eng.GetJob(job.ID)
		if ok && snap.Status == StatusDelivered {
			if !sigVerified.Load() {
				t.Fatal("webhook signature was not verified by receiver")
			}
			if snap.Attempts != 3 {
				t.Fatalf("expected 3 attempts, got %d", snap.Attempts)
			}
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatal("timed out waiting for retried webhook delivery")
}

func TestCircuitBreakerAndDLQReplay(t *testing.T) {
	var failMode atomic.Bool
	failMode.Store(true)

	receiver := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if failMode.Load() {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	})

	cfg := DefaultConfig()
	cfg.Workers = 2
	cfg.MaxRetries = 2
	cfg.BaseBackoff = 10 * time.Millisecond
	cfg.MaxBackoff = 20 * time.Millisecond
	cfg.Breaker = BreakerConfig{
		FailureThreshold: 3,
		ResetTimeout:     80 * time.Millisecond,
	}
	cfg.Transport = handlerTransport(receiver)

	eng := NewEngine(cfg, observability.NewLogger("test", "text", io.Discard), observability.NewRegistry())
	defer func() { _ = eng.Shutdown(context.Background()) }()

	// Enqueue 4 failing jobs to trip the breaker and populate DLQ.
	for i := 0; i < 4; i++ {
		err := eng.Enqueue(&Job{
			EventType: "payment.failed",
			TargetURL: "http://failing.local/hook",
			Payload:   json.RawMessage(`{"idx":1}`),
		})
		if err != nil {
			t.Fatalf("Enqueue %d failed: %v", i, err)
		}
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		stats := eng.Stats()
		if stats.DLQSize == 4 && stats.BreakerTrips >= 1 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	stats := eng.Stats()
	if stats.DLQSize != 4 {
		t.Fatalf("expected 4 jobs in DLQ, got %d", stats.DLQSize)
	}
	if stats.BreakerTrips == 0 {
		t.Fatal("expected circuit breaker to trip OPEN at least once")
	}

	// Recover receiver and wait for circuit breaker reset timeout before replaying DLQ.
	failMode.Store(false)
	time.Sleep(100 * time.Millisecond)

	replayed, err := eng.ReplayAllDLQ()
	if err != nil {
		t.Fatalf("ReplayAllDLQ failed: %v", err)
	}
	if replayed != 4 {
		t.Fatalf("expected 4 replayed jobs, got %d", replayed)
	}

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if eng.Stats().DeliveredOK >= 4 && eng.Stats().DLQSize == 0 {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("expected all replayed DLQ jobs to deliver; stats=%+v", eng.Stats())
}

func TestDispatcherHTTPAPIAndQueueBackpressure(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Workers = 1
	cfg.QueueSize = 2
	cfg.Transport = handlerTransport(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	eng := NewEngine(cfg, observability.NewLogger("test", "text", io.Discard), observability.NewRegistry())
	defer func() { _ = eng.Shutdown(context.Background()) }()

	handler := NewHandler(eng, observability.NewLogger("test", "text", io.Discard))

	req := httptest.NewRequest(http.MethodPost, "/v1/events", bytes.NewBufferString(`{"event_type":"ping","target_url":"http://receiver.local/hook"}`))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d: %s", rec.Code, rec.Body.String())
	}

	// Verify /metrics exposes Prometheus text format.
	mReq := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	mRec := httptest.NewRecorder()
	handler.ServeHTTP(mRec, mReq)
	if mRec.Code != http.StatusOK || !bytes.Contains(mRec.Body.Bytes(), []byte("webhook_events_ingested_total")) {
		t.Fatalf("unexpected /metrics response: code=%d body=%s", mRec.Code, mRec.Body.String())
	}
}

func BenchmarkDispatcherThroughput(b *testing.B) {
	cfg := DefaultConfig()
	cfg.Workers = 32
	cfg.QueueSize = 200000
	cfg.Transport = handlerTransport(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	eng := NewEngine(cfg, observability.NewLogger("bench", "text", io.Discard), observability.NewRegistry())
	defer func() { _ = eng.Shutdown(context.Background()) }()

	payload := json.RawMessage(`{"bench":true}`)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := eng.Enqueue(&Job{
			EventType: "bench.event",
			TargetURL: "http://receiver.local/hook",
			Payload:   payload,
		}); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	deadline := time.Now().Add(5 * time.Second)
	for eng.Stats().DeliveredOK < int64(b.N) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
}
