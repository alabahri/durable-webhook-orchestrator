# ADR-001: Transactional Outbox Pattern & Bounded Go Worker Pool with Per-Target Rate Limiting

- **Status:** Accepted
- **Date:** 2026-12-18
- **Author:** Ala Bahri

---

## Context

Direct synchronous HTTP webhook dispatch inside application request handlers couples user-facing latency to third-party endpoint outages, loses events on process crashes, and easily triggers cascading retries or SSRF vulnerabilities.

---

## Decision

1. **PostgreSQL Transactional Outbox (`migrations/001_outbox_schema.sql` & `internal/outbox/store.go`):**
   - Incoming webhook dispatches enqueue idempotently (`idempotency_key` + SHA-256 payload hash conflict check) before returning `202 Accepted`.
   - Concurrent workers claim batches atomically (`FOR UPDATE SKIP LOCKED` semantics), preventing duplicate deliveries even under heavy multi-goroutine fan-out.

2. **Bounded Worker Pool, Per-Host Token Bucket & Exponential Backoff (`internal/worker/pool.go`):**
   - A fixed pool of goroutines pulls claimed jobs from a bounded buffered channel and gracefully drains in-flight deliveries on `SIGINT` / `SIGTERM`.
   - Transient failures (`5xx`, `429`, timeouts) reschedule with capped exponential backoff (`base * 2^(attempt-1)`), while permanent `4xx` errors or exhausted attempts route cleanly to the Dead-Letter Queue (`dead_lettered`) with `/v1/dlq/{id}/replay` support.

3. **SSRF & HMAC-SHA256 Receiver Verification (`internal/security/signer.go`):**
   - Rejects non-HTTP(S), `localhost`, `.internal`, RFC1918, `169.254.0.0/16` metadata, CGNAT, and unmapped IPv4-mapped IPv6 targets via `net/netip`.
   - Signs every delivery with `t=<unix>,v1=<hex>` verified via constant-time `hmac.Equal`.
