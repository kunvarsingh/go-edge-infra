package gateway

import (
	"context"
	"fmt"
	"hash/fnv"
	"math"
	"sync"
	"time"

	"github.com/kunvarsingh/go-edge-infra/internal/redis"
)

// LimitResult describes the outcome of a token-bucket rate-limit check.
type LimitResult struct {
	Allowed    bool
	Limit      int
	Remaining  int
	ResetAfter time.Duration
	RetryAfter time.Duration
}

// RateLimiter evaluates per-client token-bucket limits.
type RateLimiter interface {
	Allow(ctx context.Context, key string, rps float64, burst int) (LimitResult, error)
}

const numShards = 64

type bucket struct {
	tokens     float64
	lastRefill time.Time
}

type bucketShard struct {
	mu      sync.Mutex
	buckets map[string]*bucket
}

// ShardedTokenBucket is a lock-striped, zero-dependency in-memory token-bucket limiter.
type ShardedTokenBucket struct {
	shards [numShards]bucketShard
	nowFn  func() time.Time
}

// NewShardedTokenBucket constructs a 64-shard in-memory token bucket limiter.
func NewShardedTokenBucket() *ShardedTokenBucket {
	s := &ShardedTokenBucket{
		nowFn: time.Now,
	}
	for i := range s.shards {
		s.shards[i].buckets = make(map[string]*bucket)
	}
	return s
}

func (s *ShardedTokenBucket) shardFor(key string) *bucketShard {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return &s.shards[h.Sum32()&(numShards-1)]
}

// Allow consumes 1 token for key if available under the given rps and burst capacity.
func (s *ShardedTokenBucket) Allow(_ context.Context, key string, rps float64, burst int) (LimitResult, error) {
	if rps <= 0 {
		rps = 10
	}
	if burst <= 0 {
		burst = 1
	}

	now := s.nowFn()
	shard := s.shardFor(key)
	shard.mu.Lock()
	b, ok := shard.buckets[key]
	if !ok {
		b = &bucket{
			tokens:     float64(burst),
			lastRefill: now,
		}
		shard.buckets[key] = b
	} else {
		elapsed := now.Sub(b.lastRefill).Seconds()
		if elapsed > 0 {
			b.tokens = math.Min(float64(burst), b.tokens+elapsed*rps)
			b.lastRefill = now
		}
	}

	allowed := false
	if b.tokens >= 1.0 {
		b.tokens -= 1.0
		allowed = true
	}
	remaining := int(math.Floor(b.tokens))
	var retryAfter time.Duration
	if !allowed {
		deficit := 1.0 - b.tokens
		retryAfter = time.Duration((deficit / rps) * float64(time.Second))
		if retryAfter < time.Millisecond {
			retryAfter = time.Millisecond
		}
	}
	resetSec := (float64(burst) - b.tokens) / rps
	if resetSec < 0 {
		resetSec = 0
	}
	shard.mu.Unlock()

	return LimitResult{
		Allowed:    allowed,
		Limit:      burst,
		Remaining:  remaining,
		ResetAfter: time.Duration(resetSec * float64(time.Second)),
		RetryAfter: retryAfter,
	}, nil
}

// Cleanup evicts idle buckets older than maxIdle to keep memory bounded.
func (s *ShardedTokenBucket) Cleanup(maxIdle time.Duration) int {
	cutoff := s.nowFn().Add(-maxIdle)
	evicted := 0
	for i := range s.shards {
		shard := &s.shards[i]
		shard.mu.Lock()
		for k, b := range shard.buckets {
			if b.lastRefill.Before(cutoff) {
				delete(shard.buckets, k)
				evicted++
			}
		}
		shard.mu.Unlock()
	}
	return evicted
}

// Atomic Redis Lua script implementing a distributed token bucket.
// KEYS[1] = bucket hash key
// ARGV[1] = rps (tokens per second)
// ARGV[2] = burst (max tokens)
// ARGV[3] = now_ms (epoch milliseconds)
// ARGV[4] = ttl_ms
// Returns: {allowed (1|0), remaining_int, retry_after_ms}
const redisTokenBucketLua = `
local key = KEYS[1]
local rps = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local now_ms = tonumber(ARGV[3])
local ttl_ms = tonumber(ARGV[4])

local data = redis.call("HMGET", key, "tokens", "ts")
local tokens = tonumber(data[1])
local last_ts = tonumber(data[2])

if tokens == nil then
  tokens = burst
  last_ts = now_ms
else
  local elapsed_sec = math.max(0, (now_ms - last_ts) / 1000.0)
  tokens = math.min(burst, tokens + elapsed_sec * rps)
  last_ts = now_ms
end

local allowed = 0
local retry_ms = 0
if tokens >= 1.0 then
  tokens = tokens - 1.0
  allowed = 1
else
  local deficit = 1.0 - tokens
  retry_ms = math.ceil((deficit / rps) * 1000.0)
end

redis.call("HMSET", key, "tokens", tostring(tokens), "ts", tostring(last_ts))
redis.call("PEXPIRE", key, ttl_ms)

return {allowed, math.floor(tokens), retry_ms}
`

// RedisTokenBucket enforces distributed token-bucket limits via atomic Redis Lua scripts,
// falling back seamlessly to a local ShardedTokenBucket if Redis is temporarily unreachable.
type RedisTokenBucket struct {
	client   *redis.Client
	prefix   string
	fallback *ShardedTokenBucket
}

// NewRedisTokenBucket constructs a Redis-backed limiter with an in-memory fail-open fallback.
func NewRedisTokenBucket(client *redis.Client, prefix string) *RedisTokenBucket {
	if prefix == "" {
		prefix = "gw:rl:"
	}
	return &RedisTokenBucket{
		client:   client,
		prefix:   prefix,
		fallback: NewShardedTokenBucket(),
	}
}

// Allow executes the atomic Redis Lua token bucket for key.
func (r *RedisTokenBucket) Allow(ctx context.Context, key string, rps float64, burst int) (LimitResult, error) {
	if rps <= 0 {
		rps = 10
	}
	if burst <= 0 {
		burst = 1
	}

	nowMs := time.Now().UnixMilli()
	ttlMs := int64(math.Ceil(float64(burst)/rps)*1000*2) + 5000
	res, err := r.client.Eval(
		ctx,
		redisTokenBucketLua,
		[]string{r.prefix + key},
		rps,
		burst,
		nowMs,
		ttlMs,
	)
	if err != nil {
		// Fail-open to local sharded limiter so transient Redis blips don't drop API traffic.
		return r.fallback.Allow(ctx, key, rps, burst)
	}

	arr, ok := res.([]any)
	if !ok || len(arr) < 3 {
		return r.fallback.Allow(ctx, key, rps, burst)
	}

	allowedInt := toInt64(arr[0])
	remaining := int(toInt64(arr[1]))
	retryMs := toInt64(arr[2])

	resetSec := float64(burst-remaining) / rps
	if resetSec < 0 {
		resetSec = 0
	}

	return LimitResult{
		Allowed:    allowedInt == 1,
		Limit:      burst,
		Remaining:  remaining,
		ResetAfter: time.Duration(resetSec * float64(time.Second)),
		RetryAfter: time.Duration(retryMs) * time.Millisecond,
	}, nil
}

func toInt64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case []byte:
		var n int64
		_, _ = fmt.Sscan(string(x), &n)
		return n
	default:
		return 0
	}
}
