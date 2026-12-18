package worker_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/alabahri/durable-webhook-orchestrator/internal/domain"
	"github.com/alabahri/durable-webhook-orchestrator/internal/outbox"
	"github.com/alabahri/durable-webhook-orchestrator/internal/ratelimit"
	"github.com/alabahri/durable-webhook-orchestrator/internal/security"
)

func BenchmarkOutboxEnqueueAndClaim(b *testing.B) {
	store := outbox.NewMemoryOutboxStore(time.Now)
	payload := []byte(`{"orderId":"ord_999","amount":4200}`)

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i > 0 && i%1024 == 0 {
			b.StopTimer()
			store = outbox.NewMemoryOutboxStore(time.Now)
			b.StartTimer()
		}
		_, _, err := store.Enqueue(domain.EnqueueRequest{
			IdempotencyKey: fmt.Sprintf("bench-%d", i),
			TargetURL:      "https://hooks.slack.com/services/T0/B0/X",
			TenantID:       "tenant-bench",
			EventType:      "invoice.paid",
			Payload:        payload,
		})
		if err != nil {
			b.Fatal(err)
		}
		if i%32 == 31 {
			_ = store.ClaimBatch(32, time.Now())
		}
	}
}

func BenchmarkTokenBucketAllow(b *testing.B) {
	lim := ratelimit.NewTokenBucketLimiter(1e12, 1e12, time.Now)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !lim.Allow("hooks.slack.com") {
			b.Fatal("unexpected limit")
		}
	}
}

func BenchmarkHMACSign(b *testing.B) {
	body := []byte(`{"event":"webhook.test","tenant":"acme"}`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = security.SignPayload("whsec_bench_secret_12345", body, 1700000000)
	}
}
