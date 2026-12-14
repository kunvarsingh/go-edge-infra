<div align="center">

# ⚡ Go Edge Infra

**High-Concurrency Webhook Dispatcher & Rate-Limited API Gateway in Pure Go**

*Zero External Dependencies · Sub-Millisecond Latency · 6.7 MB Static Binaries · Dual-Driver (Memory / Redis) · Built-In Live Playgrounds*

<p>
  <img src="https://img.shields.io/badge/Go-1.24%2B-00ADD8?style=for-the-badge&logo=go&logoColor=white" alt="Go 1.24+" />
  <img src="https://img.shields.io/badge/Dependencies-Zero%20(Stdlib)-10B981?style=for-the-badge" alt="Zero Dependencies" />
  <img src="https://img.shields.io/badge/Docker-Scratch%20~9MB-2496ED?style=for-the-badge&logo=docker&logoColor=white" alt="Docker Scratch" />
  <img src="https://img.shields.io/badge/Metrics-Prometheus%20%2Fmetrics-E6522C?style=for-the-badge&logo=prometheus&logoColor=white" alt="Prometheus" />
  <img src="https://img.shields.io/badge/Logging-log%2Fslog%20JSON-6366F1?style=for-the-badge" alt="Structured Logging" />
  <img src="https://img.shields.io/badge/Race%20Tested--race%20clean-22C55E?style=for-the-badge" alt="Race Clean" />
</p>

[Architecture](#-system-architecture) · [Webhook Dispatcher](#-1-high-concurrency-webhook--job-dispatcher) · [API Gateway](#-2-api-gateway-rate-limiter--reverse-proxy) · [Interactive Playgrounds](#-interactive-live-playgrounds) · [Benchmarks](#-verified-go-benchmarks) · [Quickstart](#-60-second-quickstart)

</div>

---

## 🎯 Why Go Edge Infra?

Designed for **fintech, scraping/aggregation, and DevOps** workloads where tail latency, predictable memory usage, and zero dropped events matter:

| Service | What It Solves | Client Value |
| :--- | :--- | :--- |
| **⚡ Webhook & Job Dispatcher** (`:8081`) | Bounded worker pools, HMAC-SHA256 signing, exponential backoff + jitter, per-target circuit breakers, Dead-Letter Queue replay, Prometheus `/metrics`, graceful shutdown | *"When Node/Python costs too much on cloud servers or drops events under load, I build Go services that handle 10x traffic on a $5 VM."* |
| **🛡 API Gateway & Reverse Proxy** (`:8080`) | `net/http` reverse proxy, 64-shard / Redis Lua token-bucket rate limiting, HS256 JWT validation, singleflight response caching, per-client usage analytics | *"I can protect your APIs from abuse, meter usage for your API customers, and reduce third-party API costs with smart caching."* |

> [!TIP]
> **Zero-Dependency Engineering:** Both services compile with **pure Go stdlib** (`go.mod` has zero third-party imports) — no `node_modules`, no supply-chain bloat, instant offline builds, and **6.7–6.8 MB** static binaries (`CGO_ENABLED=0`) that run inside a `FROM scratch` Docker container.

---

## 🏗 System Architecture

```mermaid
flowchart LR
    Clients["API & Webhook Producers<br/>(HTTP / JSON / Bearer JWT)"]

    subgraph Gateway["🛡 gateway-proxy (:8080)"]
        direction TB
        MW["Middleware Chain<br/>Recovery → RequestID + slog → JWT HS256<br/>→ Token Bucket → Singleflight Cache"]
        RP["httputil.ReverseProxy<br/>Connection-Pooled Transport"]
        MW --> RP
    end

    subgraph Dispatcher["⚡ webhook-dispatcher (:8081)"]
        direction TB
        Ingest["POST /v1/events & /batch<br/>Bounded Channel Backpressure"]
        Pool["Worker Pool (32 Goroutines)<br/>HMAC-SHA256 + Min-Heap Retry"]
        CB["Per-Target Circuit Breaker<br/>& Dead-Letter Queue (/v1/dlq)"]
        Ingest --> Pool --> CB
    end

    subgraph State["Dual-Driver State & Telemetry"]
        Mem["Zero-Infra Memory Mode<br/>64-Shard Limiter + LRU Cache"]
        Redis[("Redis 7 (Optional)<br/>Atomic Lua EVAL + Cache")]
        Prom["Prometheus /metrics<br/>+ Live /playground UIs"]
    end

    Clients -->|"Proxied API Traffic"| Gateway
    Clients -->|"Event Ingestion"| Dispatcher
    Gateway -->|"Rate Limit & Cache"| Mem
    Gateway -.->|"REDIS_ADDR set"| Redis
    Gateway --> Prom
    Dispatcher --> Prom
```

<details>
<summary><strong>📁 Repository Layout (Click to expand workspace structure)</strong></summary>

```text
go-edge-infra/
├── cmd/
│   ├── webhook-dispatcher/main.go   # Webhook & Job Dispatcher entrypoint (:8081)
│   ├── gateway-proxy/main.go        # API Gateway & Reverse Proxy entrypoint (:8080)
│   └── demo-stack/main.go           # All-in-one local stack (Upstream + Sink + Gateway + Dispatcher)
├── internal/
│   ├── auth/
│   │   ├── jwt.go                   # Constant-time HS256 JWT signer & verifier
│   │   └── jwt_test.go              # Unit tests + BenchmarkVerifyHS256
│   ├── dispatcher/
│   │   ├── engine.go                # Bounded worker pool, min-heap retry scheduler, graceful shutdown
│   │   ├── breaker.go               # Per-destination Circuit Breaker (CLOSED / OPEN / HALF-OPEN)
│   │   ├── dlq.go                   # Bounded Dead-Letter Queue with single & bulk replay
│   │   ├── signer.go                # Stripe-style HMAC-SHA256 webhook signature (t=...,v1=...)
│   │   ├── server.go                # REST API (/v1/events, /v1/dlq, /v1/breakers, /v1/stats, /metrics)
│   │   ├── playground.go            # Embedded interactive Webhook Console (/playground)
│   │   └── engine_test.go           # Integration tests + BenchmarkDispatcherThroughput
│   ├── gateway/
│   │   ├── middleware.go            # Functional middleware chain (Recovery, Auth, RateLimit, Cache)
│   │   ├── ratelimit.go             # 64-shard in-memory token bucket + atomic Redis Lua token bucket
│   │   ├── cache.go                 # Bounded LRU/Redis cache + Singleflight stampede protection
│   │   ├── analytics.go             # Per-client usage, 429s, cache hits & latency tracking
│   │   ├── proxy.go                 # Reverse proxy + control endpoints (/_gateway/analytics, /token)
│   │   ├── playground.go            # Embedded interactive Gateway Console (/playground)
│   │   └── gateway_test.go          # Integration tests + parallel token bucket & cache benchmarks
│   ├── observability/
│   │   ├── logger.go                # Structured JSON / text logging via log/slog
│   │   └── metrics.go               # Concurrency-safe Prometheus /metrics exposition registry
│   └── redis/
│       ├── client.go                # Lightweight pooled RESP2 Redis client (PING, GET, SET, EVAL)
│       └── client_test.go           # In-memory net.Pipe RESP2 protocol tests
├── Dockerfile                       # Multi-stage build -> FROM scratch static image
├── docker-compose.yml               # Redis 7 + webhook-dispatcher + gateway-proxy
├── Makefile                         # build, test, race, bench, run-demo, docker-build
└── .env.example                     # Tunable environment variables for both services
```

</details>

---

## ⚡ 1. High-Concurrency Webhook & Job Dispatcher

Engineered to ingest bursts of thousands of events/sec without spawning unbounded goroutines or dropping deliveries on deploy.

### Key Engineering Features
- **Bounded Worker Pool + Backpressure**: Fixed pool of `N` goroutines reading from a bounded channel (`DISPATCHER_QUEUE_SIZE`). When saturated, ingestion immediately returns `429 Too Many Requests` with `Retry-After` instead of OOMing.
- **HMAC-SHA256 Signed Deliveries**: Every webhook carries `X-Webhook-Signature: t=<unix>,v1=<hex>`, `X-Webhook-ID`, `X-Webhook-Event`, and `X-Webhook-Attempt` headers, verified with constant-time `hmac.Equal`.
- **Min-Heap Exponential Backoff**: Failed `5xx`/network/timeout deliveries are scheduled on a single-goroutine `container/heap` retry timer with full jitter—zero timer leaks and zero per-retry goroutines.
- **Per-Destination Circuit Breaker**: Automatically isolates failing webhook endpoints so slow downstream servers cannot starve healthy destinations.
- **Dead-Letter Queue & Replay**: Exhausted jobs and non-retryable `4xx` responses land in `/v1/dlq` with full error metadata and one-click replay (`POST /v1/dlq/{id}/replay` or `/v1/dlq/replay-all`).
- **Graceful Shutdown**: `signal.NotifyContext` drains HTTP connections first, waits for in-flight deliveries to finish, and preserves any pending retries cleanly.

```mermaid
stateDiagram-v2
    [*] --> Queued: POST /v1/events (202 Accepted)
    Queued --> Delivering: Worker picks up job
    Delivering --> Delivered: HTTP 2xx + Breaker Reset
    Delivering --> RetryWait: 5xx / Timeout / 429<br/>(Exp Backoff + Jitter)
    RetryWait --> Queued: Min-heap timer fires
    Delivering --> DeadLetter: Non-retryable 4xx or MaxRetries reached
    Delivering --> BreakerOpen: Consecutive Failures >= Threshold
    BreakerOpen --> HalfOpen: ResetTimeout elapsed
    HalfOpen --> Delivered: Probe succeeds (Closes circuit)
    DeadLetter --> Queued: POST /v1/dlq/{id}/replay
```

<details>
<summary><strong>📡 Dispatcher API Endpoints & Curl Walkthrough (Click to expand)</strong></summary>

| Method & Path | Description |
| :--- | :--- |
| `POST /v1/events` | Ingest and queue a single signed webhook job (`202 Accepted` or `429` backpressure) |
| `POST /v1/events/batch` | Ingest up to 1,000 events in one JSON array |
| `GET /v1/jobs/{id}` | Inspect delivery status, attempt count, and last HTTP status/error |
| `GET /v1/dlq` | List dead-lettered jobs (`?limit=50`) |
| `POST /v1/dlq/{id}/replay` | Replay a specific dead-letter job |
| `POST /v1/dlq/replay-all` | Replay every job in the DLQ |
| `GET /v1/breakers` | Inspect per-destination circuit breaker states (`closed` / `open` / `half_open`) |
| `GET /v1/stats` | Real-time JSON snapshot of queue depth, deliveries, retries, and DLQ size |
| `GET /metrics` | Prometheus metrics (`webhook_events_ingested_total`, `webhook_delivery_duration_seconds`, `go_memstats_alloc_bytes`) |
| `GET /playground` | Interactive browser console for testing bursts, failures, and DLQ replays |

```bash
# 1. Dispatch a signed webhook event
curl -s -X POST http://localhost:8081/v1/events \
  -H "Content-Type: application/json" \
  -d '{
    "event_type": "invoice.paid",
    "target_url": "http://localhost:9091/webhooks",
    "payload": {"customer_id": "cus_991", "amount_cents": 4900}
  }' | jq .

# 2. Inspect engine stats, circuit breakers & DLQ
curl -s http://localhost:8081/v1/stats | jq .
curl -s http://localhost:8081/v1/dlq | jq .

# 3. Replay all dead-lettered events
curl -s -X POST http://localhost:8081/v1/dlq/replay-all | jq .
```

</details>

---

## 🛡 2. API Gateway, Rate-Limiter & Reverse Proxy

Built directly on `net/http` and `httputil.ReverseProxy` with composable middleware chaining and zero-dependency concurrency patterns.

### Key Engineering Features
- **Composable Middleware Chain**: `Recovery` → `Observability (RequestID + slog + Analytics + Prometheus)` → `JWTAuth` → `RateLimit` → `SingleflightCache` → `ReverseProxy`.
- **Dual-Driver Token-Bucket Rate Limiter**:
  - **Memory Mode**: 64-shard FNV-1a lock-striped token bucket (`108.7 ns/op`, `0 allocs/op` under parallel contention).
  - **Redis Mode**: Atomic Lua `EVAL` script (`HMGET` + refill + `HMSET` + `PEXPIRE`) via our pooled RESP2 client with automatic fail-open fallback.
- **Tiered JWT Validation**: Constant-time HS256 JWT verification extracting `sub` and plan `tier` (`free` 1x, `pro` 2x, `enterprise` 5x RPS/burst) and forwarding `X-Gateway-Client` & `X-Gateway-Tier` headers upstream.
- **Singleflight Response Caching**: Caches `GET`/`HEAD` `200 OK` responses (respecting `Cache-Control`) and coalesces concurrent cache misses so 1,000 simultaneous requests trigger **only 1 upstream call**, returning `X-Cache: HIT | MISS | BYPASS` and `Age`.
- **Per-Client Usage Analytics**: Live per-client breakdown of requests, `429` blocks, cache hit ratios, bytes transferred, and average latency at `/_gateway/analytics`.

<details>
<summary><strong>🔌 Gateway Endpoints & Curl Walkthrough (Click to expand)</strong></summary>

| Method & Path | Description |
| :--- | :--- |
| `ANY /*` | Reverse-proxied upstream routes protected by JWT, token-bucket rate limiting, and caching |
| `POST /_gateway/token` | Mint a signed HS256 JWT (`sub`, `tier`, `ttl_seconds`) for local testing |
| `GET /_gateway/analytics` | Per-client usage metering, `429` counts, cache hits/misses, and average latency |
| `POST /_gateway/cache/purge` | Purge cached responses immediately |
| `GET /metrics` | Prometheus metrics (`gateway_requests_total`, `gateway_rate_limited_total`, `gateway_request_duration_seconds`) |
| `GET /playground` | Interactive browser console for JWT minting, burst testing, and live client analytics |

```bash
# 1. Mint a Pro-tier JWT token
TOKEN=$(curl -s -X POST http://localhost:8080/_gateway/token \
  -H "Content-Type: application/json" \
  -d '{"sub":"acme_fintech","tier":"pro"}' | jq -r .token)

# 2. First request -> X-Cache: MISS (hits upstream)
curl -i -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/v1/rates

# 3. Second request -> X-Cache: HIT (served from memory/Redis in microseconds)
curl -i -H "Authorization: Bearer $TOKEN" http://localhost:8080/api/v1/rates

# 4. Inspect per-client usage metering & cache hit ratio
curl -s http://localhost:8080/_gateway/analytics | jq .
```

</details>

---

## 🧪 Interactive Live Playgrounds

Run `make run-demo` to start the entire stack (Mock Upstream API `:9090` + Signed Webhook Sink `:9091` + Gateway `:8080` + Dispatcher `:8081`) and open either built-in web console in your browser:

- **🛡 API Gateway Console**: `http://localhost:8080/playground` — Mint `free` / `pro` / `enterprise` JWTs, send single or 30-request bursts, watch `X-Cache: HIT` vs `MISS` & `429` headers, and inspect live per-client metering.
- **⚡ Webhook Dispatcher Console**: `http://localhost:8081/playground` — Dispatch signed events or 50-event batches, simulate a dead endpoint to watch the circuit breaker trip `OPEN`, inspect the DLQ, and replay failed jobs.

---

## 📊 Verified Go Benchmarks

Measured directly on **Apple M3 (`darwin/arm64`, Go 1.27.3)** via `go test -bench=. -benchmem -run='^$' ./...`:

| Benchmark | Ops / Throughput | Latency (`ns/op`) | Allocations |
| :--- | :---: | :---: | :---: |
| `BenchmarkShardedTokenBucketParallel-8` | **~9.2M ops/sec** | `108.7 ns/op` | `0 B/op · 0 allocs/op` |
| `BenchmarkVerifyHS256-8` | **~448k ops/sec** | `2,229 ns/op` | `1,041 B/op · 14 allocs/op` |
| `BenchmarkDispatcherThroughput-8` | **~139k deliveries/sec** | `7,169 ns/op` | `4,851 B/op · 74 allocs/op` |
| `BenchmarkGatewayCacheHit-8` | **~110k req/sec** | `9,015 ns/op` | `7,771 B/op · 63 allocs/op` |

**Static Binary Footprint (`make build` with `CGO_ENABLED=0 -trimpath -ldflags="-s -w"`):**
- `bin/webhook-dispatcher`: **6.7 MB**
- `bin/gateway-proxy`: **6.8 MB**

---

## 🚀 60-Second Quickstart

### Option A: Zero-Infra Local Demo (No Redis or Docker Required)
```bash
git clone https://github.com/kunvarsingh/go-edge-infra.git
cd go-edge-infra

# Start mock upstream (:9090), webhook sink (:9091), gateway (:8080), and dispatcher (:8081)
make run-demo
```

### Option B: Run Tests, Race Detector & Benchmarks
```bash
make test    # Run all unit & integration tests
make race    # Verify zero data races with -race
make bench   # Reproduce micro-benchmarks with -benchmem
make build   # Build ~6.7MB static binaries in ./bin
```

### Option C: Full Stack with Redis 7 via Docker Compose
```bash
docker compose up --build
```

<details>
<summary><strong>⚙️ Environment Variables Reference (Click to expand)</strong></summary>

See [`.env.example`](.env.example) for all configuration knobs:

| Variable | Default | Description |
| :--- | :--- | :--- |
| `DISPATCHER_ADDR` | `:8081` | Listen address for Webhook Dispatcher |
| `DISPATCHER_WORKERS` | `32` | Number of concurrent delivery goroutines |
| `DISPATCHER_QUEUE_SIZE` | `10000` | Bounded channel capacity before `429` backpressure |
| `DISPATCHER_MAX_RETRIES` | `5` | Max delivery attempts before moving job to DLQ |
| `DISPATCHER_CB_FAILURE_THRESHOLD` | `5` | Consecutive failures to trip circuit breaker `OPEN` |
| `DISPATCHER_CB_RESET_TIMEOUT` | `10s` | Cooldown before `HALF-OPEN` recovery probe |
| `GATEWAY_ADDR` | `:8080` | Listen address for API Gateway |
| `GATEWAY_UPSTREAM_URL` | `http://localhost:9090` | Target upstream origin URL |
| `GATEWAY_REQUIRE_AUTH` | `false` | Require `Authorization: Bearer <jwt>` on proxied routes |
| `GATEWAY_RATE_LIMIT_RPS` | `50` | Base refill rate (tokens/sec) for `free` tier |
| `GATEWAY_RATE_LIMIT_BURST` | `100` | Base burst bucket capacity for `free` tier |
| `GATEWAY_CACHE_TTL` | `30s` | TTL for cached `GET`/`HEAD` `200 OK` responses |
| `REDIS_ADDR` | *(empty)* | Set to `localhost:6379` to switch rate limiter & cache to Redis |

</details>
