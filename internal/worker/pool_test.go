package worker_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alabahri/durable-webhook-orchestrator/internal/api"
	"github.com/alabahri/durable-webhook-orchestrator/internal/domain"
	"github.com/alabahri/durable-webhook-orchestrator/internal/observability"
	"github.com/alabahri/durable-webhook-orchestrator/internal/outbox"
	"github.com/alabahri/durable-webhook-orchestrator/internal/ratelimit"
	"github.com/alabahri/durable-webhook-orchestrator/internal/security"
	"github.com/alabahri/durable-webhook-orchestrator/internal/worker"
)

func TestWorkerPoolRetryHMACAndDLQReplay(t *testing.T) {
	const secret = "whsec_pool_test_secret"
	var callNum atomic.Int32

	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !security.VerifySignature(secret, body, r.Header.Get("X-Webhook-Signature"), time.Now(), 60*time.Second) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		n := callNum.Add(1)
		if n <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()

	store := outbox.NewMemoryOutboxStore(time.Now)
	metrics := &observability.Metrics{}
	pool := worker.NewPool(store, nil, metrics, nil, worker.Config{
		NumWorkers:    2,
		BatchSize:     8,
		PollInterval:  10 * time.Millisecond,
		BaseBackoff:   15 * time.Millisecond,
		MaxBackoff:    60 * time.Millisecond,
		HTTPTimeout:   2 * time.Second,
		SigningSecret: secret,
	})

	ctx, cancel := context.WithCancel(context.Background())
	pool.Start(ctx)
	defer func() {
		cancel()
		pool.Wait()
	}()

	// Event 1: fails twice with 503 then succeeds on attempt 3
	ev, _, err := store.Enqueue(domain.EnqueueRequest{
		IdempotencyKey: "k-retry-1",
		TargetURL:      receiver.URL,
		TenantID:       "tenant-1",
		EventType:      "invoice.paid",
		Payload:        []byte(`{"amount":4900}`),
		MaxAttempts:    4,
	})
	if err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		got, _ := store.GetEvent(ev.ID)
		if got.Status == domain.StatusDelivered {
			if got.Attempts != 3 {
				t.Fatalf("expected 3 attempts, got %d", got.Attempts)
			}
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if got, _ := store.GetEvent(ev.ID); got.Status != domain.StatusDelivered {
		t.Fatalf("expected delivered, got %s", got.Status)
	}

	// Event 2: permanent 400 -> goes straight to DLQ -> replay via REST API
	perm400 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer perm400.Close()

	ev2, _, _ := store.Enqueue(domain.EnqueueRequest{
		IdempotencyKey: "k-dlq-1",
		TargetURL:      perm400.URL,
		TenantID:       "tenant-1",
		EventType:      "bad.payload",
		Payload:        []byte(`{"bad":true}`),
		MaxAttempts:    3,
	})

	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		got, _ := store.GetEvent(ev2.ID)
		if got.Status == domain.StatusDeadLetter {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if len(store.ListDLQ()) != 1 {
		t.Fatalf("expected 1 DLQ item, got %d", len(store.ListDLQ()))
	}

	// Verify API Server DLQ replay & metrics endpoints
	apiSrv := api.NewServer(store, metrics, true)
	req := httptest.NewRequest(http.MethodPost, "/v1/dlq/"+ev2.ID+"/replay", nil)
	rec := httptest.NewRecorder()
	apiSrv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on DLQ replay, got %d: %s", rec.Code, rec.Body.String())
	}
}

func TestWorkerPoolConcurrentFanoutUnderRaceDetector(t *testing.T) {
	var seen sync.Map
	var totalDelivered atomic.Int32

	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Webhook-Id")
		if _, dup := seen.LoadOrStore(id, true); dup {
			t.Errorf("duplicate delivery detected for %s", id)
		}
		totalDelivered.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer receiver.Close()

	store := outbox.NewMemoryOutboxStore(time.Now)
	limiter := ratelimit.NewTokenBucketLimiter(5000.0, 5000, time.Now)
	metrics := &observability.Metrics{}
	pool := worker.NewPool(store, limiter, metrics, nil, worker.Config{
		NumWorkers:    8,
		BatchSize:     25,
		PollInterval:  5 * time.Millisecond,
		BaseBackoff:   10 * time.Millisecond,
		MaxBackoff:    100 * time.Millisecond,
		HTTPTimeout:   2 * time.Second,
		SigningSecret: "race-secret",
	})

	ctx, cancel := context.WithCancel(context.Background())
	pool.Start(ctx)

	const total = 100
	for i := 0; i < total; i++ {
		payload, _ := json.Marshal(map[string]int{"seq": i})
		_, _, err := store.Enqueue(domain.EnqueueRequest{
			IdempotencyKey: fmt.Sprintf("race-idem-%d", i),
			TargetURL:      receiver.URL,
			TenantID:       "tenant-race",
			EventType:      "order.created",
			Payload:        payload,
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if totalDelivered.Load() == total {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	cancel()
	pool.Wait()

	if totalDelivered.Load() != total {
		t.Fatalf("expected %d unique deliveries, got %d", total, totalDelivered.Load())
	}
}
