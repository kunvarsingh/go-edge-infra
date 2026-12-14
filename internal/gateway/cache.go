package gateway

import (
	"container/list"
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kunvarsingh/go-edge-infra/internal/redis"
)

// CachedResponse represents a serializable HTTP response stored in cache.
type CachedResponse struct {
	StatusCode int                 `json:"status_code"`
	Headers    map[string][]string `json:"headers"`
	Body       []byte              `json:"body"`
	CachedAt   time.Time           `json:"cached_at"`
	ExpiresAt  time.Time           `json:"expires_at"`
}

// CacheStats captures hit/miss telemetry.
type CacheStats struct {
	Entries int   `json:"entries"`
	Hits    int64 `json:"hits"`
	Misses  int64 `json:"misses"`
}

// ResponseCache stores and retrieves cacheable HTTP GET/HEAD responses.
type ResponseCache interface {
	Get(ctx context.Context, key string) (CachedResponse, bool)
	Set(ctx context.Context, key string, resp CachedResponse, ttl time.Duration)
	Purge(ctx context.Context)
	Stats() CacheStats
}

type lruEntry struct {
	key  string
	resp CachedResponse
}

// MemoryCache is a concurrency-safe bounded LRU + TTL cache.
type MemoryCache struct {
	mu         sync.Mutex
	maxEntries int
	items      map[string]*list.Element
	order      *list.List
	hits       atomic.Int64
	misses     atomic.Int64
}

// NewMemoryCache builds a bounded LRU response cache.
func NewMemoryCache(maxEntries int) *MemoryCache {
	if maxEntries <= 0 {
		maxEntries = 2048
	}
	return &MemoryCache{
		maxEntries: maxEntries,
		items:      make(map[string]*list.Element, maxEntries),
		order:      list.New(),
	}
}

// Get retrieves an unexpired entry from cache and promotes it as most recently used.
func (c *MemoryCache) Get(_ context.Context, key string) (CachedResponse, bool) {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()

	elem, ok := c.items[key]
	if !ok {
		c.misses.Add(1)
		return CachedResponse{}, false
	}
	entry := elem.Value.(*lruEntry)
	if now.After(entry.resp.ExpiresAt) {
		c.order.Remove(elem)
		delete(c.items, key)
		c.misses.Add(1)
		return CachedResponse{}, false
	}
	c.order.MoveToFront(elem)
	c.hits.Add(1)
	return entry.resp, true
}

// Set stores a response in the LRU cache with expiration.
func (c *MemoryCache) Set(_ context.Context, key string, resp CachedResponse, ttl time.Duration) {
	if ttl <= 0 {
		return
	}
	now := time.Now()
	resp.CachedAt = now
	resp.ExpiresAt = now.Add(ttl)

	c.mu.Lock()
	defer c.mu.Unlock()

	if elem, ok := c.items[key]; ok {
		elem.Value.(*lruEntry).resp = resp
		c.order.MoveToFront(elem)
		return
	}
	if c.order.Len() >= c.maxEntries {
		back := c.order.Back()
		if back != nil {
			evicted := c.order.Remove(back).(*lruEntry)
			delete(c.items, evicted.key)
		}
	}
	elem := c.order.PushFront(&lruEntry{key: key, resp: resp})
	c.items[key] = elem
}

// Purge clears all cached entries.
func (c *MemoryCache) Purge(_ context.Context) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.items = make(map[string]*list.Element, c.maxEntries)
	c.order.Init()
}

// Stats returns cache size and hit/miss counts.
func (c *MemoryCache) Stats() CacheStats {
	c.mu.Lock()
	n := len(c.items)
	c.mu.Unlock()
	return CacheStats{
		Entries: n,
		Hits:    c.hits.Load(),
		Misses:  c.misses.Load(),
	}
}

// RedisCache stores cached HTTP responses in Redis with automatic fallback to local LRU.
type RedisCache struct {
	client   *redis.Client
	prefix   string
	fallback *MemoryCache
	hits     atomic.Int64
	misses   atomic.Int64
}

// NewRedisCache creates a Redis-backed response cache.
func NewRedisCache(client *redis.Client, prefix string, fallbackEntries int) *RedisCache {
	if prefix == "" {
		prefix = "gw:cache:"
	}
	return &RedisCache{
		client:   client,
		prefix:   prefix,
		fallback: NewMemoryCache(fallbackEntries),
	}
}

// Get fetches a cached response from Redis (or local fallback if Redis errors).
func (r *RedisCache) Get(ctx context.Context, key string) (CachedResponse, bool) {
	raw, err := r.client.Get(ctx, r.prefix+key)
	if err != nil {
		if resp, ok := r.fallback.Get(ctx, key); ok {
			r.hits.Add(1)
			return resp, true
		}
		r.misses.Add(1)
		return CachedResponse{}, false
	}
	var resp CachedResponse
	if err := json.Unmarshal(raw, &resp); err != nil {
		r.misses.Add(1)
		return CachedResponse{}, false
	}
	r.hits.Add(1)
	return resp, true
}

// Set writes a response to Redis with TTL and mirrors it to local fallback.
func (r *RedisCache) Set(ctx context.Context, key string, resp CachedResponse, ttl time.Duration) {
	now := time.Now()
	resp.CachedAt = now
	resp.ExpiresAt = now.Add(ttl)
	r.fallback.Set(ctx, key, resp, ttl)
	if data, err := json.Marshal(resp); err == nil {
		_ = r.client.SetEx(ctx, r.prefix+key, data, ttl)
	}
}

// Purge clears the local cache layer.
func (r *RedisCache) Purge(ctx context.Context) {
	r.fallback.Purge(ctx)
}

// Stats returns cache telemetry.
func (r *RedisCache) Stats() CacheStats {
	fb := r.fallback.Stats()
	return CacheStats{
		Entries: fb.Entries,
		Hits:    r.hits.Load(),
		Misses:  r.misses.Load(),
	}
}

// Singleflight coalesces concurrent identical cache misses into a single upstream call.
type Singleflight struct {
	mu    sync.Mutex
	calls map[string]*sfCall
}

type sfCall struct {
	wg  sync.WaitGroup
	val CachedResponse
	err error
}

// Do executes fn once for concurrent callers sharing the same key.
func (g *Singleflight) Do(key string, fn func() (CachedResponse, error)) (CachedResponse, error, bool) {
	g.mu.Lock()
	if g.calls == nil {
		g.calls = make(map[string]*sfCall)
	}
	if c, ok := g.calls[key]; ok {
		g.mu.Unlock()
		c.wg.Wait()
		return c.val, c.err, true
	}
	c := &sfCall{}
	c.wg.Add(1)
	g.calls[key] = c
	g.mu.Unlock()

	c.val, c.err = fn()
	c.wg.Done()

	g.mu.Lock()
	delete(g.calls, key)
	g.mu.Unlock()

	return c.val, c.err, false
}

func isCacheableRequest(r *http.Request) bool {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		return false
	}
	cc := r.Header.Get("Cache-Control")
	if cc != "" && (containsToken(cc, "no-store") || containsToken(cc, "no-cache")) {
		return false
	}
	return true
}

func isCacheableResponse(status int, hdr http.Header) bool {
	if status != http.StatusOK {
		return false
	}
	cc := hdr.Get("Cache-Control")
	if cc != "" && (containsToken(cc, "no-store") || containsToken(cc, "private")) {
		return false
	}
	return true
}

func containsToken(headerVal, token string) bool {
	for i := 0; i <= len(headerVal)-len(token); i++ {
		match := true
		for j := 0; j < len(token); j++ {
			a := headerVal[i+j]
			b := token[j]
			if a >= 'A' && a <= 'Z' {
				a += 'a' - 'A'
			}
			if a != b {
				match = false
				break
			}
		}
		if match {
			return true
		}
	}
	return false
}
