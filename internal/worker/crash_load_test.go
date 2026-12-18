package worker_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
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
	"github.com/alabahri/durable-webhook-orchestrator/internal/worker"
)

func TestWorkerPoolCrashAndRestartZeroLoss(t *testing.T) {
	var delivered atomic.Int32
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(10 * time.Millisecond)
		delivered.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()

	store := outbox.NewMemoryOutboxStore(time.Now)
	metrics := &observability.Metrics{}

	const total = 40
	ids := make([]string, 0, total)
	for i := 0; i < total; i++ {
		ev, _, err := store.Enqueue(domain.EnqueueRequest{
			IdempotencyKey: fmt.Sprintf("crash-%d", i),
			TargetURL:      receiver.URL,
			TenantID:       "tenant-crash",
			EventType:      "payment.succeeded",
			Payload:        []byte(`{"ok":true}`),
		})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, ev.ID)
	}

	// Simulate worker pool #1 dying abruptly shortly after claiming batches
	ctx1, cancel1 := context.WithCancel(context.Background())
	pool1 := worker.NewPool(store, nil, metrics, nil, worker.Config{
		NumWorkers:    2,
		BatchSize:     8,
		PollInterval:  5 * time.Millisecond,
		SigningSecret: "whsec_crash_test",
	})
	pool1.Start(ctx1)
	time.Sleep(25 * time.Millisecond)
	cancel1()
	pool1.Wait()

	// Supervisor recovers any deliveries stuck in StatusDelivering after the crash
	store.RecoverStaleDeliveries(time.Now().Add(time.Minute))

	// Worker pool #2 resumes the shared outbox until all 40 events deliver
	ctx2, cancel2 := context.WithCancel(context.Background())
	pool2 := worker.NewPool(store, nil, metrics, nil, worker.Config{
		NumWorkers:    4,
		BatchSize:     16,
		PollInterval:  5 * time.Millisecond,
		SigningSecret: "whsec_crash_test",
	})
	pool2.Start(ctx2)
	defer func() {
		cancel2()
		pool2.Wait()
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		doneCount := 0
		for _, id := range ids {
			ev, _ := store.GetEvent(id)
			if ev != nil && ev.Status == domain.StatusDelivered {
				doneCount++
			}
		}
		if doneCount == total {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("expected all %d events delivered after crash recovery, got %d HTTP deliveries", total, delivered.Load())
}

func TestHTTPEnqueueEndToEndLoad(t *testing.T) {
	var received atomic.Int32
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		received.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()

	store := outbox.NewMemoryOutboxStore(time.Now)
	metrics := &observability.Metrics{}
	limiter := ratelimit.NewTokenBucketLimiter(5000, 1000, time.Now)

	ctx, cancel := context.WithCancel(context.Background())
	pool := worker.NewPool(store, limiter, metrics, nil, worker.Config{
		NumWorkers:    8,
		BatchSize:     32,
		PollInterval:  5 * time.Millisecond,
		SigningSecret: "whsec_load_test",
	})
	pool.Start(ctx)
	defer func() {
		cancel()
		pool.Wait()
	}()

	apiSrv := httptest.NewServer(api.NewServer(store, metrics, true).Handler())
	defer apiSrv.Close()

	const totalReq = 200
	const clients = 10
	perClient := totalReq / clients
	var wg sync.WaitGroup
	var errCount atomic.Int32

	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(cid int) {
			defer wg.Done()
			httpClient := &http.Client{Timeout: 3 * time.Second}
			for j := 0; j < perClient; j++ {
				body, _ := json.Marshal(map[string]any{
					"idempotency_key": fmt.Sprintf("e2e-%d-%d", cid, j),
					"target_url":      receiver.URL,
					"tenant_id":       "tenant-load",
					"event_type":      "usage.recorded",
					"payload":         map[string]int{"c": cid, "j": j},
				})
				resp, err := httpClient.Post(apiSrv.URL+"/v1/webhooks/enqueue", "application/json", bytes.NewReader(body))
				if err != nil {
					errCount.Add(1)
					continue
				}
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusAccepted {
					errCount.Add(1)
				}
			}
		}(c)
	}
	wg.Wait()

	if errCount.Load() > 0 {
		t.Fatalf("expected 0 HTTP enqueue errors, got %d", errCount.Load())
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if received.Load() == totalReq {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("expected %d end-to-end deliveries, got %d", totalReq, received.Load())
}
