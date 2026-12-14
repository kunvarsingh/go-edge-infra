package dispatcher

import (
	"sync"
	"time"
)

// BreakerState represents the state of a per-destination circuit breaker.
type BreakerState string

const (
	StateClosed   BreakerState = "closed"
	StateOpen     BreakerState = "open"
	StateHalfOpen BreakerState = "half_open"
)

// BreakerConfig configures circuit breaker thresholds and recovery timing.
type BreakerConfig struct {
	FailureThreshold int
	ResetTimeout     time.Duration
}

// BreakerSnapshot captures a point-in-time view of a destination breaker.
type BreakerSnapshot struct {
	Target              string       `json:"target"`
	State               BreakerState `json:"state"`
	ConsecutiveFailures int          `json:"consecutive_failures"`
	TotalTrips          int64        `json:"total_trips"`
	OpenedAt            *time.Time   `json:"opened_at,omitempty"`
}

type breaker struct {
	mu                  sync.Mutex
	target              string
	state               BreakerState
	consecutiveFailures int
	totalTrips          int64
	openedAt            time.Time
	halfOpenInFlight    bool
	cfg                 BreakerConfig
}

func (b *breaker) allow(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	switch b.state {
	case StateClosed:
		return true
	case StateOpen:
		if now.Sub(b.openedAt) >= b.cfg.ResetTimeout {
			b.state = StateHalfOpen
			b.halfOpenInFlight = true
			return true
		}
		return false
	case StateHalfOpen:
		if !b.halfOpenInFlight {
			b.halfOpenInFlight = true
			return true
		}
		return false
	default:
		return true
	}
}

// recordSuccess resets consecutive failures and closes any half-open circuit.
func (b *breaker) recordSuccess() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.consecutiveFailures = 0
	b.state = StateClosed
	b.halfOpenInFlight = false
}

// recordFailure increments failures and returns true if this failure tripped the circuit to OPEN.
func (b *breaker) recordFailure(now time.Time) (tripped bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state == StateHalfOpen {
		b.state = StateOpen
		b.openedAt = now
		b.halfOpenInFlight = false
		b.totalTrips++
		return true
	}

	b.consecutiveFailures++
	if b.consecutiveFailures >= b.cfg.FailureThreshold && b.state == StateClosed {
		b.state = StateOpen
		b.openedAt = now
		b.totalTrips++
		return true
	}
	return false
}

func (b *breaker) snapshot() BreakerSnapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	snap := BreakerSnapshot{
		Target:              b.target,
		State:               b.state,
		ConsecutiveFailures: b.consecutiveFailures,
		TotalTrips:          b.totalTrips,
	}
	if !b.openedAt.IsZero() && b.state != StateClosed {
		t := b.openedAt
		snap.OpenedAt = &t
	}
	return snap
}

// BreakerRegistry manages per-destination circuit breakers.
type BreakerRegistry struct {
	mu       sync.RWMutex
	cfg      BreakerConfig
	breakers map[string]*breaker
}

// NewBreakerRegistry initializes a registry with sensible defaults.
func NewBreakerRegistry(cfg BreakerConfig) *BreakerRegistry {
	if cfg.FailureThreshold <= 0 {
		cfg.FailureThreshold = 5
	}
	if cfg.ResetTimeout <= 0 {
		cfg.ResetTimeout = 10 * time.Second
	}
	return &BreakerRegistry{
		cfg:      cfg,
		breakers: make(map[string]*breaker),
	}
}

func (r *BreakerRegistry) get(target string) *breaker {
	r.mu.RLock()
	b, ok := r.breakers[target]
	r.mu.RUnlock()
	if ok {
		return b
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if b, ok = r.breakers[target]; ok {
		return b
	}
	b = &breaker{
		target: target,
		state:  StateClosed,
		cfg:    r.cfg,
	}
	r.breakers[target] = b
	return b
}

// Allow checks if a request to target may proceed.
func (r *BreakerRegistry) Allow(target string, now time.Time) bool {
	return r.get(target).allow(now)
}

// RecordSuccess marks a delivery to target as succeeded.
func (r *BreakerRegistry) RecordSuccess(target string) {
	r.get(target).recordSuccess()
}

// RecordFailure marks a delivery to target as failed. Returns true if the breaker tripped OPEN.
func (r *BreakerRegistry) RecordFailure(target string, now time.Time) bool {
	return r.get(target).recordFailure(now)
}

// Snapshots returns all tracked breakers sorted by insertion/map iteration.
func (r *BreakerRegistry) Snapshots() []BreakerSnapshot {
	r.mu.RLock()
	out := make([]BreakerSnapshot, 0, len(r.breakers))
	for _, b := range r.breakers {
		out = append(out, b.snapshot())
	}
	r.mu.RUnlock()
	return out
}
