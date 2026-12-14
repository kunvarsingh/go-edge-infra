package dispatcher

import (
	"encoding/json"
	"sync"
	"time"
)

// JobStatus tracks the lifecycle state of a webhook job.
type JobStatus string

const (
	StatusQueued     JobStatus = "queued"
	StatusDelivering JobStatus = "delivering"
	StatusRetrying   JobStatus = "retrying"
	StatusDelivered  JobStatus = "delivered"
	StatusDeadLetter JobStatus = "dead_letter"
)

// Job represents a queued webhook delivery task.
type Job struct {
	ID            string            `json:"id"`
	EventType     string            `json:"event_type"`
	TargetURL     string            `json:"target_url"`
	Payload       json.RawMessage   `json:"payload"`
	Headers       map[string]string `json:"headers,omitempty"`
	Secret        string            `json:"-"`
	Attempts      int               `json:"attempts"`
	MaxRetries    int               `json:"max_retries"`
	Status        JobStatus         `json:"status"`
	LastError     string            `json:"last_error,omitempty"`
	LastStatus    int               `json:"last_status_code,omitempty"`
	CreatedAt     time.Time         `json:"created_at"`
	NextAttemptAt time.Time         `json:"next_attempt_at,omitempty"`
	CompletedAt   *time.Time        `json:"completed_at,omitempty"`
}

// DLQEntry stores a permanently failed job with diagnostic metadata.
type DLQEntry struct {
	Job      *Job      `json:"job"`
	Reason   string    `json:"reason"`
	FailedAt time.Time `json:"failed_at"`
}

// DeadLetterQueue provides a thread-safe, bounded store for exhausted webhook deliveries.
type DeadLetterQueue struct {
	mu      sync.RWMutex
	maxSize int
	entries map[string]DLQEntry
	order   []string
}

// NewDeadLetterQueue creates a DLQ storing up to maxSize entries (evicting oldest if exceeded).
func NewDeadLetterQueue(maxSize int) *DeadLetterQueue {
	if maxSize <= 0 {
		maxSize = 5000
	}
	return &DeadLetterQueue{
		maxSize: maxSize,
		entries: make(map[string]DLQEntry),
	}
}

// Push inserts or updates a failed job in the DLQ.
func (q *DeadLetterQueue) Push(job *Job, reason string, now time.Time) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if _, exists := q.entries[job.ID]; !exists {
		if len(q.order) >= q.maxSize {
			oldest := q.order[0]
			q.order = q.order[1:]
			delete(q.entries, oldest)
		}
		q.order = append(q.order, job.ID)
	}
	q.entries[job.ID] = DLQEntry{
		Job:      job,
		Reason:   reason,
		FailedAt: now,
	}
}

// Pop removes and returns a DLQ entry by job ID.
func (q *DeadLetterQueue) Pop(id string) (DLQEntry, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	entry, ok := q.entries[id]
	if !ok {
		return DLQEntry{}, false
	}
	delete(q.entries, id)
	for i, oid := range q.order {
		if oid == id {
			q.order = append(q.order[:i], q.order[i+1:]...)
			break
		}
	}
	return entry, true
}

// PopAll removes and returns all DLQ entries in insertion order.
func (q *DeadLetterQueue) PopAll() []DLQEntry {
	q.mu.Lock()
	defer q.mu.Unlock()

	out := make([]DLQEntry, 0, len(q.order))
	for _, id := range q.order {
		if e, ok := q.entries[id]; ok {
			out = append(out, e)
		}
	}
	q.entries = make(map[string]DLQEntry)
	q.order = nil
	return out
}

// List returns a snapshot of DLQ entries (newest first).
func (q *DeadLetterQueue) List(limit int) []DLQEntry {
	q.mu.RLock()
	defer q.mu.RUnlock()

	if limit <= 0 || limit > len(q.order) {
		limit = len(q.order)
	}
	out := make([]DLQEntry, 0, limit)
	for i := len(q.order) - 1; i >= 0 && len(out) < limit; i-- {
		if e, ok := q.entries[q.order[i]]; ok {
			out = append(out, e)
		}
	}
	return out
}

// Len returns the current number of entries in the DLQ.
func (q *DeadLetterQueue) Len() int {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return len(q.entries)
}
