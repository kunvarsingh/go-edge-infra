package dispatcher

import (
	"bytes"
	"container/heap"
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	mrand "math/rand/v2"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kunvarsingh/go-edge-infra/internal/observability"
)

var (
	ErrQueueFull    = errors.New("dispatcher queue is full")
	ErrEngineClosed = errors.New("dispatcher is shutting down")
)

// Config tunes worker concurrency, retries, backoff, and circuit breaking.
type Config struct {
	Workers        int
	QueueSize      int
	MaxRetries     int
	BaseBackoff    time.Duration
	MaxBackoff     time.Duration
	RequestTimeout time.Duration
	DefaultSecret  string
	Breaker        BreakerConfig
	DLQMaxSize     int
	Transport      http.RoundTripper
}

// DefaultConfig returns production-ready defaults for high-throughput delivery.
func DefaultConfig() Config {
	return Config{
		Workers:        32,
		QueueSize:      10000,
		MaxRetries:     5,
		BaseBackoff:    100 * time.Millisecond,
		MaxBackoff:     10 * time.Second,
		RequestTimeout: 5 * time.Second,
		DefaultSecret:  "whsec_dev_super_secret_key",
		Breaker: BreakerConfig{
			FailureThreshold: 5,
			ResetTimeout:     10 * time.Second,
		},
		DLQMaxSize: 5000,
	}
}

// StatsSnapshot provides real-time telemetry for /v1/stats and /playground.
type StatsSnapshot struct {
	Workers       int               `json:"workers"`
	QueueDepth    int               `json:"queue_depth"`
	QueueCapacity int               `json:"queue_capacity"`
	RetryingCount int               `json:"retrying_count"`
	DLQSize       int               `json:"dlq_size"`
	IngestedTotal int64             `json:"ingested_total"`
	DeliveredOK   int64             `json:"delivered_ok_total"`
	RetriedTotal  int64             `json:"retried_total"`
	DLQTotal      int64             `json:"dlq_total"`
	BreakerTrips  int64             `json:"breaker_trips_total"`
	Breakers      []BreakerSnapshot `json:"breakers"`
}

// Engine coordinates high-concurrency event ingestion, worker pools, retries, circuit breakers, and DLQ.
type Engine struct {
	cfg      Config
	logger   *slog.Logger
	client   *http.Client
	breakers *BreakerRegistry
	dlq      *DeadLetterQueue
	metrics  *observability.Registry

	queue   chan *Job
	retryCh chan struct{}
	retryMu sync.Mutex
	retries retryHeap

	mu     sync.RWMutex
	closed bool
	stopCh chan struct{}
	wg     sync.WaitGroup

	jobsMu   sync.RWMutex
	jobs     map[string]*Job
	jobOrder []string

	// Counters for fast stats API alongside Prometheus metrics.
	ingestedTotal atomic.Int64
	deliveredOK   atomic.Int64
	retriedTotal  atomic.Int64
	dlqTotal      atomic.Int64
	breakerTrips  atomic.Int64

	mIngested *observability.CounterVec
	mDelivery *observability.CounterVec
	mDuration *observability.HistogramVec
	mQueue    *observability.GaugeVec
	mDLQ      *observability.GaugeVec
	mTrips    *observability.CounterVec
}

// NewEngine constructs and starts the webhook dispatcher worker pool and retry scheduler.
func NewEngine(cfg Config, logger *slog.Logger, reg *observability.Registry) *Engine {
	if cfg.Workers <= 0 {
		cfg.Workers = 32
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 10000
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 100 * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 10 * time.Second
	}
	if cfg.RequestTimeout <= 0 {
		cfg.RequestTimeout = 5 * time.Second
	}
	if logger == nil {
		logger = observability.NewLogger("webhook-dispatcher", "json", nil)
	}
	if reg == nil {
		reg = observability.NewRegistry()
	}

	var transport http.RoundTripper = &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   3 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:        512,
		MaxIdleConnsPerHost: 64,
		IdleConnTimeout:     90 * time.Second,
	}
	if cfg.Transport != nil {
		transport = cfg.Transport
	}

	e := &Engine{
		cfg:      cfg,
		logger:   logger,
		client:   &http.Client{Transport: transport, Timeout: cfg.RequestTimeout},
		breakers: NewBreakerRegistry(cfg.Breaker),
		dlq:      NewDeadLetterQueue(cfg.DLQMaxSize),
		metrics:  reg,
		queue:    make(chan *Job, cfg.QueueSize),
		retryCh:  make(chan struct{}, 1),
		stopCh:   make(chan struct{}),
		jobs:     make(map[string]*Job),
		mIngested: reg.Counter(
			"webhook_events_ingested_total",
			"Total webhook events received by ingestion outcome.",
			"status",
		),
		mDelivery: reg.Counter(
			"webhook_deliveries_total",
			"Total webhook delivery attempts by outcome.",
			"outcome",
		),
		mDuration: reg.Histogram(
			"webhook_delivery_duration_seconds",
			"HTTP delivery latency distribution in seconds.",
			[]float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
			"outcome",
		),
		mQueue: reg.Gauge("webhook_queue_depth", "Current number of jobs waiting in the worker queue."),
		mDLQ:   reg.Gauge("webhook_dlq_size", "Current number of jobs in the dead-letter queue."),
		mTrips: reg.Counter("webhook_circuit_breaker_trips_total", "Total times a destination circuit breaker opened."),
	}

	heap.Init(&e.retries)

	for i := 0; i < cfg.Workers; i++ {
		e.wg.Add(1)
		go e.worker(i)
	}
	e.wg.Add(1)
	go e.retryLoop()

	return e
}

// Enqueue validates and places a job into the bounded worker queue with non-blocking backpressure.
func (e *Engine) Enqueue(job *Job) error {
	e.mu.RLock()
	defer e.mu.RUnlock()

	if e.closed {
		return ErrEngineClosed
	}

	if job.ID == "" {
		job.ID = generateJobID()
	}
	if job.MaxRetries <= 0 {
		job.MaxRetries = e.cfg.MaxRetries
	}
	if job.Secret == "" {
		job.Secret = e.cfg.DefaultSecret
	}
	if job.CreatedAt.IsZero() {
		job.CreatedAt = time.Now().UTC()
	}

	e.jobsMu.Lock()
	job.Status = StatusQueued
	e.storeJobLocked(job)
	e.jobsMu.Unlock()

	select {
	case e.queue <- job:
		e.ingestedTotal.Add(1)
		e.mIngested.Inc("accepted")
		e.mQueue.Set(int64(len(e.queue)))
		return nil
	default:
		e.mIngested.Inc("rejected_full")
		return ErrQueueFull
	}
}

func (e *Engine) storeJobLocked(job *Job) {
	if _, exists := e.jobs[job.ID]; !exists {
		if len(e.jobOrder) >= 10000 {
			oldest := e.jobOrder[0]
			e.jobOrder = e.jobOrder[1:]
			delete(e.jobs, oldest)
		}
		e.jobOrder = append(e.jobOrder, job.ID)
	}
	e.jobs[job.ID] = job
}

// GetJob returns a race-free snapshot of a job by ID.
func (e *Engine) GetJob(id string) (Job, bool) {
	e.jobsMu.RLock()
	defer e.jobsMu.RUnlock()
	j, ok := e.jobs[id]
	if !ok {
		return Job{}, false
	}
	return cloneJob(j), true
}

func cloneJob(j *Job) Job {
	cp := *j
	if j.Headers != nil {
		cp.Headers = make(map[string]string, len(j.Headers))
		for k, v := range j.Headers {
			cp.Headers[k] = v
		}
	}
	if j.CompletedAt != nil {
		t := *j.CompletedAt
		cp.CompletedAt = &t
	}
	return cp
}

// ReplayDLQ moves a single job from the DLQ back into the active delivery queue.
func (e *Engine) ReplayDLQ(id string) error {
	entry, ok := e.dlq.Pop(id)
	if !ok {
		return errors.New("job not found in dead-letter queue")
	}
	e.mDLQ.Set(int64(e.dlq.Len()))
	job := entry.Job
	e.jobsMu.Lock()
	job.Attempts = 0
	job.LastError = ""
	job.LastStatus = 0
	job.CompletedAt = nil
	e.jobsMu.Unlock()
	return e.Enqueue(job)
}

// ReplayAllDLQ re-enqueues every job currently in the DLQ and returns how many were replayed.
func (e *Engine) ReplayAllDLQ() (int, error) {
	entries := e.dlq.PopAll()
	e.mDLQ.Set(int64(e.dlq.Len()))
	replayed := 0
	for i, entry := range entries {
		job := entry.Job
		e.jobsMu.Lock()
		job.Attempts = 0
		job.LastError = ""
		job.LastStatus = 0
		job.CompletedAt = nil
		e.jobsMu.Unlock()
		if err := e.Enqueue(job); err != nil {
			// Push remaining back so nothing is lost on queue saturation.
			for j := i; j < len(entries); j++ {
				e.dlq.Push(entries[j].Job, entries[j].Reason, entries[j].FailedAt)
			}
			e.mDLQ.Set(int64(e.dlq.Len()))
			return replayed, err
		}
		replayed++
	}
	return replayed, nil
}

// Stats returns a point-in-time snapshot of engine queues, counters, and circuit breakers.
func (e *Engine) Stats() StatsSnapshot {
	e.retryMu.Lock()
	retrying := len(e.retries)
	e.retryMu.Unlock()

	return StatsSnapshot{
		Workers:       e.cfg.Workers,
		QueueDepth:    len(e.queue),
		QueueCapacity: cap(e.queue),
		RetryingCount: retrying,
		DLQSize:       e.dlq.Len(),
		IngestedTotal: e.ingestedTotal.Load(),
		DeliveredOK:   e.deliveredOK.Load(),
		RetriedTotal:  e.retriedTotal.Load(),
		DLQTotal:      e.dlqTotal.Load(),
		BreakerTrips:  e.breakerTrips.Load(),
		Breakers:      e.breakers.Snapshots(),
	}
}

// Shutdown gracefully drains the worker pool and flushes pending retries until ctx expires.
func (e *Engine) Shutdown(ctx context.Context) error {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return nil
	}
	e.closed = true
	close(e.stopCh)
	close(e.queue)
	e.mu.Unlock()

	done := make(chan struct{})
	go func() {
		e.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		e.client.CloseIdleConnections()
		return nil
	case <-ctx.Done():
		e.client.CloseIdleConnections()
		return ctx.Err()
	}
}

func (e *Engine) worker(_ int) {
	defer e.wg.Done()
	for job := range e.queue {
		e.mQueue.Set(int64(len(e.queue)))
		e.processJob(job)
	}
}

func (e *Engine) processJob(job *Job) {
	now := time.Now().UTC()

	// Check circuit breaker before attempting network I/O.
	if !e.breakers.Allow(job.TargetURL, now) {
		e.jobsMu.Lock()
		job.Attempts++
		e.jobsMu.Unlock()
		e.mDelivery.Inc("circuit_open")
		e.scheduleRetryOrDLQ(job, 0, "circuit breaker open for target")
		return
	}

	e.jobsMu.Lock()
	job.Status = StatusDelivering
	job.Attempts++
	attempt := job.Attempts
	e.jobsMu.Unlock()

	start := time.Now()
	statusCode, err := e.deliverHTTP(job, attempt, now)
	elapsed := time.Since(start).Seconds()

	if err == nil && statusCode >= 200 && statusCode < 300 {
		e.breakers.RecordSuccess(job.TargetURL)
		doneAt := time.Now().UTC()
		e.jobsMu.Lock()
		job.Status = StatusDelivered
		job.LastStatus = statusCode
		job.LastError = ""
		job.CompletedAt = &doneAt
		e.jobsMu.Unlock()

		e.deliveredOK.Add(1)
		e.mDelivery.Inc("success")
		e.mDuration.Observe(elapsed, "success")
		return
	}

	reason := ""
	if err != nil {
		reason = err.Error()
	} else {
		reason = fmt.Sprintf("upstream returned HTTP %d", statusCode)
	}

	// Non-retryable 4xx (except 408 Request Timeout and 429 Too Many Requests) go straight to DLQ.
	if err == nil && statusCode >= 400 && statusCode < 500 && statusCode != http.StatusTooManyRequests && statusCode != http.StatusRequestTimeout {
		e.mDuration.Observe(elapsed, "dlq")
		e.sendToDLQ(job, statusCode, reason)
		return
	}

	if tripped := e.breakers.RecordFailure(job.TargetURL, time.Now().UTC()); tripped {
		e.breakerTrips.Add(1)
		e.mTrips.Inc()
		e.logger.Warn("circuit breaker tripped OPEN",
			slog.String("target_url", job.TargetURL),
			slog.String("job_id", job.ID),
		)
	}
	e.mDuration.Observe(elapsed, "failure")
	e.scheduleRetryOrDLQ(job, statusCode, reason)
}

func (e *Engine) deliverHTTP(job *Job, attempt int, now time.Time) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), e.cfg.RequestTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, job.TargetURL, bytes.NewReader(job.Payload))
	if err != nil {
		return 0, err
	}

	sig := SignPayload([]byte(job.Secret), now, job.Payload)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "go-edge-infra-dispatcher/1.0")
	req.Header.Set("X-Webhook-ID", job.ID)
	req.Header.Set("X-Webhook-Event", job.EventType)
	req.Header.Set("X-Webhook-Attempt", fmt.Sprintf("%d", attempt))
	req.Header.Set("X-Webhook-Signature", sig)
	for k, v := range job.Headers {
		req.Header.Set(k, v)
	}

	resp, err := e.client.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

func (e *Engine) scheduleRetryOrDLQ(job *Job, statusCode int, reason string) {
	e.jobsMu.RLock()
	attempts := job.Attempts
	maxRetries := job.MaxRetries
	e.jobsMu.RUnlock()

	if attempts >= maxRetries {
		e.sendToDLQ(job, statusCode, reason)
		return
	}

	// Exponential backoff with full jitter: [0, min(maxBackoff, base * 2^(attempt-1))].
	shift := max(0, min(attempts-1, 20))
	exp := e.cfg.BaseBackoff << shift
	if exp > e.cfg.MaxBackoff || exp <= 0 {
		exp = e.cfg.MaxBackoff
	}
	jitter := time.Duration(mrand.Int64N(int64(exp) + 1))
	if jitter < e.cfg.BaseBackoff/2 {
		jitter = e.cfg.BaseBackoff / 2
	}
	nextAt := time.Now().UTC().Add(jitter)

	e.jobsMu.Lock()
	job.Status = StatusRetrying
	job.LastStatus = statusCode
	job.LastError = reason
	job.NextAttemptAt = nextAt
	e.jobsMu.Unlock()

	e.retriedTotal.Add(1)
	e.mDelivery.Inc("retry")

	e.mu.RLock()
	closed := e.closed
	e.mu.RUnlock()
	if closed {
		e.sendToDLQ(job, statusCode, "engine shutting down before retry")
		return
	}

	e.retryMu.Lock()
	heap.Push(&e.retries, retryItem{job: job, runAt: nextAt})
	e.retryMu.Unlock()

	select {
	case e.retryCh <- struct{}{}:
	default:
	}
}

func (e *Engine) sendToDLQ(job *Job, statusCode int, reason string) {
	now := time.Now().UTC()
	e.jobsMu.Lock()
	job.Status = StatusDeadLetter
	job.LastStatus = statusCode
	job.LastError = reason
	job.CompletedAt = &now
	snap := cloneJob(job)
	e.jobsMu.Unlock()

	e.dlq.Push(&snap, reason, now)
	e.dlqTotal.Add(1)
	e.mDelivery.Inc("dlq")
	e.mDLQ.Set(int64(e.dlq.Len()))
}

func (e *Engine) retryLoop() {
	defer e.wg.Done()
	var timer *time.Timer
	stopTimer := func() {
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		}
	}

	for {
		e.retryMu.Lock()
		var wait time.Duration
		hasItem := len(e.retries) > 0
		if hasItem {
			wait = time.Until(e.retries[0].runAt)
			if wait < 0 {
				wait = 0
			}
		}
		e.retryMu.Unlock()

		if !hasItem {
			select {
			case <-e.stopCh:
				e.drainRetriesToDLQ()
				return
			case <-e.retryCh:
				continue
			}
		}

		stopTimer()
		timer = time.NewTimer(wait)
		select {
		case <-e.stopCh:
			stopTimer()
			e.drainRetriesToDLQ()
			return
		case <-e.retryCh:
			continue
		case <-timer.C:
			e.flushDueRetries()
		}
	}
}

func (e *Engine) flushDueRetries() {
	now := time.Now().UTC()
	for {
		e.retryMu.Lock()
		if len(e.retries) == 0 || e.retries[0].runAt.After(now) {
			e.retryMu.Unlock()
			return
		}
		item := heap.Pop(&e.retries).(retryItem)
		e.retryMu.Unlock()

		e.mu.RLock()
		if e.closed {
			e.mu.RUnlock()
			e.sendToDLQ(item.job, item.job.LastStatus, "engine shutting down")
			continue
		}
		select {
		case e.queue <- item.job:
			e.mQueue.Set(int64(len(e.queue)))
		default:
			e.sendToDLQ(item.job, item.job.LastStatus, ErrQueueFull.Error())
		}
		e.mu.RUnlock()
	}
}

func (e *Engine) drainRetriesToDLQ() {
	e.retryMu.Lock()
	defer e.retryMu.Unlock()
	for len(e.retries) > 0 {
		item := heap.Pop(&e.retries).(retryItem)
		e.sendToDLQ(item.job, item.job.LastStatus, "engine shutting down during retry backoff")
	}
}

type retryItem struct {
	job   *Job
	runAt time.Time
}

type retryHeap []retryItem

func (h retryHeap) Len() int           { return len(h) }
func (h retryHeap) Less(i, j int) bool { return h[i].runAt.Before(h[j].runAt) }
func (h retryHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *retryHeap) Push(x any)        { *h = append(*h, x.(retryItem)) }
func (h *retryHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

func generateJobID() string {
	var b [8]byte
	_, _ = crand.Read(b[:])
	return "evt_" + hex.EncodeToString(b[:])
}
