# Durable Webhook Orchestrator (`Go 1.23`)

[![CI](https://github.com/alabahri/durable-webhook-orchestrator/actions/workflows/ci.yml/badge.svg)](https://github.com/alabahri/durable-webhook-orchestrator/actions/workflows/ci.yml)
![Go 1.23](https://img.shields.io/badge/Go-1.23-00ADD8?style=flat-square&logo=go&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-SKIP_LOCKED-4169E1?style=flat-square&logo=postgresql&logoColor=white)
![License: MIT](https://img.shields.io/badge/License-MIT-1E293B?style=flat-square)

High-throughput **Go 1.23** distributed webhook delivery control plane built around a **PostgreSQL `FOR UPDATE SKIP LOCKED` Transactional Outbox (`pgx/v5`)**, **bounded concurrent worker pool**, **per-host zero-allocation token bucket rate limiting**, **exponential backoff with jitter**, **SSRF IP filtering (`net/netip`)**, **HMAC-SHA256 replay-protected signatures**, **crash-recovery supervisor**, **Dead-Letter Queue (DLQ) replay**, and **Prometheus `/metrics`**.

> **Dual Outbox Store (`pgx/v5` + Memory):** Runs directly against **PostgreSQL `FOR UPDATE SKIP LOCKED`** when `DATABASE_URL` is configured (verified in CI against `postgres:16-alpine` under 10-worker concurrent claim contention), or uses the deterministic in-memory transactional store when omitted.

---

## Core Engineering Highlights

- **PostgreSQL `FOR UPDATE SKIP LOCKED` Outbox (`internal/outbox/postgres_store.go`):** Multi-pod safe atomic batch claims with zero lock contention across competing orchestrator replicas plus [`migrations/001_outbox_schema.sql`](migrations/001_outbox_schema.sql).
- **Zero-Loss Crash Recovery & HTTP Load Verified:** `TestWorkerPoolCrashAndRestartZeroLoss` proves mid-flight worker termination + `RecoverStaleDeliveries` delivers `40/40` queued webhooks cleanly; `TestHTTPEnqueueEndToEndLoad` drives `200` concurrent `POST /v1/webhooks/enqueue` requests with 0 drops.
- **Idempotent Transactional Outbox:** Enqueue mutations require `(tenant_id, idempotency_key)` + canonical SHA-256 payload hashing—safe replays return the original event while mismatched payloads return HTTP `409 Conflict`.
- **Per-Host Zero-Allocation Token Bucket (`62.17 ns/op`, `0 B/op`, `0 allocs/op`):** Prevents thundering-herd exhaustion against downstream customer webhook receivers while allowing independent per-destination burst windows.
- **Strict SSRF Guard (`net/netip` + Custom `DialContext`):** Validates schemes (`https` in prod) and blocks loopback, RFC1918 private networks, AWS/GCP link-local metadata (`169.254.169.254/32`), CGNAT (`100.64.0.0/10`), and IPv6 ULA ranges before opening sockets.
- **HMAC-SHA256 Signed Delivery (`X-Webhook-Signature`):** Stamps every outbound HTTP payload with `t=<unix>,v1=<hex_hmac>` verified in constant time (`hmac.Equal`) inside a configurable anti-replay window.
- **Exponential Backoff & Dead-Letter Queue Replay:** Retries `429` / `5xx` / network timeouts (`base * 2^attempt` + deterministic jitter), parks terminal `4xx` / max-attempt failures in the DLQ, and exposes `POST /v1/dlq/{id}/replay` for one-click recovery.

---

## Architecture Flow

```mermaid
flowchart LR
    APP["POST /v1/webhooks/enqueue\n(Idempotency Key + Payload)"] --> GUARD["net/netip SSRF Validator\n(Blocks Private / 169.254.x)"]
    GUARD --> OBX["Transactional Outbox Store\n(SKIP LOCKED Claim Batch)"]
    OBX --> POOL["Bounded Go Worker Pool\n(Goroutine Fan-Out)"]
    POOL --> TB{"Per-Host Token Bucket\n(62.17 ns/op · 0 allocs)"}
    TB -- "Throttled" --> REQUEUE["Requeue w/ Retry Delay"]
    TB -- "Allowed" --> SIGN["HMAC-SHA256 Signer\nt=unix,v1=hex + HTTP POST"]
    SIGN -- "2xx" --> ACK["MARK DELIVERED"]
    SIGN -- "429 / 5xx" --> BACKOFF["Exponential Backoff + Jitter"]
    SIGN -- "4xx / Exhausted" --> DLQ["Dead-Letter Queue\n(POST /v1/dlq/{id}/replay)"]
```

---

## Verified Tests & Microbenchmarks

Measured inside `golang:1.23-alpine` Linux container (`amd64` on 12-vCPU host; GitHub Actions runs full `go test -race -v ./...` on `ubuntu-latest`):

### 1. Package Verification (`go vet ./... && go test -v -count=1 ./...`)

| Package | Test Cases | Outcome | Duration |
|---|---|---|---|
| `internal/ratelimit` | `TestTokenBucketLimiterRefillAndBurst` | **PASS** | `0.005s` |
| `internal/security` | `TestHMACSignAndVerify`, `TestSSRFTargetValidation` | **PASS (2/2)** | `0.005s` |
| `internal/outbox` | `TestPostgresOutboxSkipLockedAndDLQLifecycle` *(runs in CI against `postgres:16-alpine`)* | **CI `postgres:16`** | — |
| `internal/worker` | `TestWorkerPoolRetryHMACAndDLQReplay`, `TestWorkerPoolConcurrentFanoutUnderRaceDetector`, `TestWorkerPoolCrashAndRestartZeroLoss`, `TestHTTPEnqueueEndToEndLoad` | **PASS (4/4)** | `0.357s` |
| `go vet ./...` | All packages static vet check | **PASS (0 warnings)** | — |
| `CGO_ENABLED=0 go build` | Static Linux binary (`./cmd/orchestrator`) | **`BUILD_OK`** | — |

### 2. Core Primitives Benchmark (`go test -bench=. -benchmem ./internal/worker`)

| Benchmark (`-benchmem`) | Iterations | Latency (`ns/op`) | Throughput Equiv. | Heap / Op | Allocs / Op |
|---|---|---|---|---|---|
| `BenchmarkTokenBucketAllow-12` | `18,931,986` | **`62.10 ns/op`** | ~`16.10M ops/sec` | **`0 B/op`** | **`0 allocs/op`** |
| `BenchmarkHMACSign-12` | `700,896` | **`1,545 ns/op`** | ~`647.2K ops/sec` | `808 B/op` | `15 allocs/op` |
| `BenchmarkOutboxEnqueueAndClaim-12` | `636,382` | **`1,851 ns/op`** | ~`540.2K ops/sec` | `1,474 B/op` | `14 allocs/op` |

---

## HTTP API Surface

| Method & Path | Description |
|---|---|
| `POST /v1/webhooks/enqueue` | Validates SSRF rules, enforces `(tenant_id, idempotency_key)`, and queues durable outbox event |
| `GET /v1/webhooks/{id}` | Inspects live status (`pending`, `processing`, `delivered`, `dlq`), attempt count, and last HTTP status |
| `GET /v1/dlq` | Lists all dead-lettered webhook deliveries for inspection |
| `POST /v1/dlq/{id}/replay` | Resets retry counters and re-enqueues a dead-lettered event into the active worker queue |
| `GET /metrics` | Exposes Prometheus metrics (`webhooks_enqueued_total`, `delivered`, `retried`, `dlq`, `rate_limited`, latency) |
| `GET /healthz` | Liveness & graceful shutdown readiness check |

---

## Quick Start

```bash
# 1. Run static vet, all unit/concurrency tests, benchmarks, and build in Docker
docker run --rm -v "${PWD}:/src" -w /src golang:1.23-alpine sh -c \
  "go vet ./... && go test -v -count=1 ./... && go test -bench=. -benchmem ./internal/worker && go build ./cmd/orchestrator"

# 2. Run with race detector on glibc Linux (CI parity)
go test -race -v ./...

# 3. Launch multi-container stack with PostgreSQL outbox schema
docker compose up --build
```

---

## Design Decisions & Tradeoffs

See [`docs/ADR-001-transactional-outbox-and-worker-pool.md`](docs/ADR-001-transactional-outbox-and-worker-pool.md) for why `FOR UPDATE SKIP LOCKED` + stdlib bounded worker pools + `net/netip` custom `DialContext` were chosen over external broker dependencies.

## License

[MIT](LICENSE)
