package outbox_test

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/alabahri/durable-webhook-orchestrator/internal/domain"
	"github.com/alabahri/durable-webhook-orchestrator/internal/outbox"
)

func TestPostgresOutboxSkipLockedAndDLQLifecycle(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping PostgreSQL integration suite")
	}

	ctx := context.Background()
	store, err := outbox.NewPostgresOutboxStore(ctx, dsn, time.Now)
	if err != nil {
		t.Fatalf("connect postgres outbox: %v", err)
	}
	defer store.Close()

	if err := store.EnsureSchema(ctx); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}

	// Idempotent enqueue + payload conflict check
	ev1, replayed, err := store.Enqueue(domain.EnqueueRequest{
		IdempotencyKey: fmt.Sprintf("pg-idem-%d", time.Now().UnixNano()),
		TargetURL:      "https://hooks.example.com/events",
		TenantID:       "tenant-pg",
		EventType:      "invoice.paid",
		Payload:        []byte(`{"amount":9900}`),
		MaxAttempts:    3,
	})
	if err != nil || replayed {
		t.Fatalf("expected fresh enqueue, got replayed=%v err=%v", replayed, err)
	}

	same, replayed2, err := store.Enqueue(domain.EnqueueRequest{
		IdempotencyKey: ev1.IdempotencyKey,
		TargetURL:      "https://hooks.example.com/events",
		TenantID:       "tenant-pg",
		EventType:      "invoice.paid",
		Payload:        []byte(`{"amount":9900}`),
	})
	if err != nil || !replayed2 || same.ID != ev1.ID {
		t.Fatalf("expected idempotent replay of %s, got replayed=%v err=%v", ev1.ID, replayed2, err)
	}

	_, _, conflictErr := store.Enqueue(domain.EnqueueRequest{
		IdempotencyKey: ev1.IdempotencyKey,
		TargetURL:      "https://hooks.example.com/events",
		TenantID:       "tenant-pg",
		EventType:      "invoice.paid",
		Payload:        []byte(`{"amount":100}`),
	})
	if conflictErr != domain.ErrIdempotencyConflict {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", conflictErr)
	}

	// Mark ev1 delivered, then seed 50 events to test FOR UPDATE SKIP LOCKED under 10 concurrent claimers
	if err := store.MarkDelivered(ev1.ID, domain.DeliveryAttempt{
		EventID:     ev1.ID,
		AttemptNum:  1,
		HTTPStatus:  200,
		DurationUs:  420,
		AttemptedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("mark delivered: %v", err)
	}

	const totalBatch = 50
	seededIDs := make(map[string]bool, totalBatch)
	for i := 0; i < totalBatch; i++ {
		ev, _, err := store.Enqueue(domain.EnqueueRequest{
			IdempotencyKey: fmt.Sprintf("pg-skip-%d-%d", time.Now().UnixNano(), i),
			TargetURL:      "https://hooks.example.com/batch",
			TenantID:       "tenant-pg",
			EventType:      "order.created",
			Payload:        []byte(fmt.Sprintf(`{"seq":%d}`, i)),
		})
		if err != nil {
			t.Fatalf("seed enqueue %d: %v", i, err)
		}
		seededIDs[ev.ID] = true
	}

	var mu sync.Mutex
	claimedCounts := make(map[string]int, totalBatch)
	var wg sync.WaitGroup
	for w := 0; w < 10; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				batch := store.ClaimBatch(5, time.Now().Add(time.Second))
				if len(batch) == 0 {
					return
				}
				mu.Lock()
				for _, item := range batch {
					claimedCounts[item.ID]++
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	for id := range seededIDs {
		if claimedCounts[id] != 1 {
			t.Fatalf("SKIP LOCKED violation for %s: claimed %d times (expected 1)", id, claimedCounts[id])
		}
	}

	// Verify stale recovery + DLQ + Replay
	recovered := store.RecoverStaleDeliveries(time.Now().Add(time.Hour))
	if recovered < totalBatch {
		t.Fatalf("expected >= %d stale deliveries recovered, got %d", totalBatch, recovered)
	}

	dlqEv, _, err := store.Enqueue(domain.EnqueueRequest{
		IdempotencyKey: fmt.Sprintf("pg-dlq-%d", time.Now().UnixNano()),
		TargetURL:      "https://hooks.example.com/fail",
		TenantID:       "tenant-pg",
		EventType:      "bad.event",
		Payload:        []byte(`{"bad":true}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = store.ClaimBatch(100, time.Now().Add(time.Second))
	if err := store.MoveToDLQ(dlqEv.ID, domain.DeliveryAttempt{
		EventID:     dlqEv.ID,
		AttemptNum:  1,
		HTTPStatus:  400,
		Error:       "bad request",
		AttemptedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("move to DLQ: %v", err)
	}

	dlqList := store.ListDLQ()
	if len(dlqList) == 0 {
		t.Fatal("expected event in Postgres DLQ")
	}
	replayedEv, err := store.ReplayDLQ(dlqEv.ID, time.Now())
	if err != nil || replayedEv.Status != domain.StatusPending {
		t.Fatalf("expected replayed pending event, got %+v err=%v", replayedEv, err)
	}
}
