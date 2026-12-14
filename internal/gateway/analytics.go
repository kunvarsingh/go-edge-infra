package gateway

import (
	"sort"
	"sync"
	"time"
)

// ClientUsage captures per-client usage, caching, rate-limiting, and latency analytics.
type ClientUsage struct {
	ClientID       string    `json:"client_id"`
	Tier           string    `json:"tier"`
	RequestsTotal  int64     `json:"requests_total"`
	Allowed        int64     `json:"allowed"`
	RateLimited    int64     `json:"rate_limited_429"`
	Unauthorized   int64     `json:"unauthorized_401"`
	CacheHits      int64     `json:"cache_hits"`
	CacheMisses    int64     `json:"cache_misses"`
	UpstreamErrors int64     `json:"upstream_errors"`
	BytesSent      int64     `json:"bytes_sent"`
	AvgLatencyMs   float64   `json:"avg_latency_ms"`
	LastSeen       time.Time `json:"last_seen"`
}

type clientRecord struct {
	mu           sync.Mutex
	usage        ClientUsage
	totalLatency time.Duration
}

// AnalyticsTracker aggregates per-client API usage metrics concurrently.
type AnalyticsTracker struct {
	mu      sync.RWMutex
	clients map[string]*clientRecord
}

// NewAnalyticsTracker creates a new per-client usage tracker.
func NewAnalyticsTracker() *AnalyticsTracker {
	return &AnalyticsTracker{
		clients: make(map[string]*clientRecord),
	}
}

func (t *AnalyticsTracker) getOrCreate(clientID, tier string) *clientRecord {
	t.mu.RLock()
	rec, ok := t.clients[clientID]
	t.mu.RUnlock()
	if ok {
		return rec
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	if rec, ok = t.clients[clientID]; ok {
		return rec
	}
	rec = &clientRecord{
		usage: ClientUsage{
			ClientID: clientID,
			Tier:     tier,
		},
	}
	t.clients[clientID] = rec
	return rec
}

// RecordEvent records the outcome of a single gateway request for a client.
func (t *AnalyticsTracker) RecordEvent(
	clientID, tier string,
	status int,
	cacheState string,
	bytesSent int64,
	latency time.Duration,
) {
	if clientID == "" {
		clientID = "anonymous"
	}
	if tier == "" {
		tier = "free"
	}
	rec := t.getOrCreate(clientID, tier)
	rec.mu.Lock()
	defer rec.mu.Unlock()

	rec.usage.Tier = tier
	rec.usage.RequestsTotal++
	rec.usage.BytesSent += bytesSent
	rec.usage.LastSeen = time.Now().UTC()
	rec.totalLatency += latency
	rec.usage.AvgLatencyMs = float64(rec.totalLatency.Microseconds()) / 1000.0 / float64(rec.usage.RequestsTotal)

	switch {
	case status == 401 || status == 403:
		rec.usage.Unauthorized++
	case status == 429:
		rec.usage.RateLimited++
	case status >= 502:
		rec.usage.UpstreamErrors++
		rec.usage.Allowed++
	default:
		rec.usage.Allowed++
	}

	switch cacheState {
	case "HIT":
		rec.usage.CacheHits++
	case "MISS":
		rec.usage.CacheMisses++
	}
}

// Snapshot returns all tracked client records sorted by request volume descending.
func (t *AnalyticsTracker) Snapshot() []ClientUsage {
	t.mu.RLock()
	recs := make([]*clientRecord, 0, len(t.clients))
	for _, r := range t.clients {
		recs = append(recs, r)
	}
	t.mu.RUnlock()

	out := make([]ClientUsage, 0, len(recs))
	for _, r := range recs {
		r.mu.Lock()
		out = append(out, r.usage)
		r.mu.Unlock()
	}

	sort.Slice(out, func(i, j int) bool {
		return out[i].RequestsTotal > out[j].RequestsTotal
	})
	return out
}
