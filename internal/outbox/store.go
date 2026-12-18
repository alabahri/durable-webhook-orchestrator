package outbox

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alabahri/durable-webhook-orchestrator/internal/domain"
)

type Store interface {
	Enqueue(req domain.EnqueueRequest) (*domain.WebhookEvent, bool, error)
	ClaimBatch(limit int, now time.Time) []*domain.WebhookEvent
	MarkDelivered(eventID string, attempt domain.DeliveryAttempt) error
	ScheduleRetry(eventID string, nextAttemptAt time.Time, attempt domain.DeliveryAttempt) error
	MoveToDLQ(eventID string, attempt domain.DeliveryAttempt) error
	GetEvent(eventID string) (*domain.WebhookEvent, error)
	ListDLQ() []*domain.WebhookEvent
	ReplayDLQ(eventID string, now time.Time) (*domain.WebhookEvent, error)
}

// RecoveryStore allows worker supervisors to reset stale in-flight deliveries after crashes.
type RecoveryStore interface {
	RecoverStaleDeliveries(staleBefore time.Time) int
}

type MemoryOutboxStore struct {
	mu          sync.Mutex
	events      map[string]*domain.WebhookEvent
	byIdemKey   map[string]string
	attempts    map[string][]domain.DeliveryAttempt
	seq         atomic.Uint64
	nowFn       func() time.Time
}

func NewMemoryOutboxStore(nowFn func() time.Time) *MemoryOutboxStore {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &MemoryOutboxStore{
		events:    make(map[string]*domain.WebhookEvent),
		byIdemKey: make(map[string]string),
		attempts:  make(map[string][]domain.DeliveryAttempt),
		nowFn:     nowFn,
	}
}

func hashEnqueue(req domain.EnqueueRequest) string {
	h := sha256.New()
	h.Write([]byte(req.TargetURL))
	h.Write([]byte("|"))
	h.Write([]byte(req.TenantID))
	h.Write([]byte("|"))
	h.Write([]byte(req.EventType))
	h.Write([]byte("|"))
	h.Write(req.Payload)
	return hex.EncodeToString(h.Sum(nil))
}

func cloneEvent(ev *domain.WebhookEvent) *domain.WebhookEvent {
	cp := *ev
	cp.Payload = append([]byte(nil), ev.Payload...)
	if ev.DeliveredAt != nil {
		t := *ev.DeliveredAt
		cp.DeliveredAt = &t
	}
	return &cp
}

func (s *MemoryOutboxStore) Enqueue(req domain.EnqueueRequest) (*domain.WebhookEvent, bool, error) {
	pHash := hashEnqueue(req)
	maxAttempts := req.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 5
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if req.IdempotencyKey != "" {
		if existingID, ok := s.byIdemKey[req.IdempotencyKey]; ok {
			ev := s.events[existingID]
			if ev.PayloadHash != pHash {
				return nil, false, domain.ErrIdempotencyConflict
			}
			return cloneEvent(ev), true, nil
		}
	}

	id := fmt.Sprintf("evt_%08d", s.seq.Add(1))
	now := s.nowFn().UTC()
	ev := &domain.WebhookEvent{
		ID:             id,
		IdempotencyKey: req.IdempotencyKey,
		PayloadHash:    pHash,
		TargetURL:      req.TargetURL,
		TenantID:       req.TenantID,
		EventType:      req.EventType,
		Payload:        append([]byte(nil), req.Payload...),
		Status:         domain.StatusPending,
		Attempts:       0,
		MaxAttempts:    maxAttempts,
		NextAttemptAt:  now,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	s.events[id] = ev
	if req.IdempotencyKey != "" {
		s.byIdemKey[req.IdempotencyKey] = id
	}
	return cloneEvent(ev), false, nil
}

// ClaimBatch atomically claims up to limit eligible events (FOR UPDATE SKIP LOCKED semantics).
func (s *MemoryOutboxStore) ClaimBatch(limit int, now time.Time) []*domain.WebhookEvent {
	s.mu.Lock()
	defer s.mu.Unlock()

	var candidates []*domain.WebhookEvent
	for _, ev := range s.events {
		if (ev.Status == domain.StatusPending || ev.Status == domain.StatusRetrying) &&
			!ev.NextAttemptAt.After(now) {
			candidates = append(candidates, ev)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].NextAttemptAt.Before(candidates[j].NextAttemptAt)
	})
	if len(candidates) > limit {
		candidates = candidates[:limit]
	}

	claimed := make([]*domain.WebhookEvent, 0, len(candidates))
	for _, ev := range candidates {
		ev.Status = domain.StatusDelivering
		ev.UpdatedAt = now.UTC()
		claimed = append(claimed, cloneEvent(ev))
	}
	return claimed
}

func (s *MemoryOutboxStore) MarkDelivered(eventID string, attempt domain.DeliveryAttempt) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	ev, ok := s.events[eventID]
	if !ok {
		return domain.ErrNotFound
	}
	now := s.nowFn().UTC()
	ev.Status = domain.StatusDelivered
	ev.Attempts = attempt.AttemptNum
	ev.LastHTTPStatus = attempt.HTTPStatus
	ev.LastError = ""
	ev.UpdatedAt = now
	ev.DeliveredAt = &now
	s.attempts[eventID] = append(s.attempts[eventID], attempt)
	return nil
}

func (s *MemoryOutboxStore) ScheduleRetry(eventID string, nextAttemptAt time.Time, attempt domain.DeliveryAttempt) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	ev, ok := s.events[eventID]
	if !ok {
		return domain.ErrNotFound
	}
	ev.Status = domain.StatusRetrying
	ev.Attempts = attempt.AttemptNum
	ev.LastHTTPStatus = attempt.HTTPStatus
	ev.LastError = attempt.Error
	ev.NextAttemptAt = nextAttemptAt.UTC()
	ev.UpdatedAt = s.nowFn().UTC()
	s.attempts[eventID] = append(s.attempts[eventID], attempt)
	return nil
}

func (s *MemoryOutboxStore) MoveToDLQ(eventID string, attempt domain.DeliveryAttempt) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	ev, ok := s.events[eventID]
	if !ok {
		return domain.ErrNotFound
	}
	ev.Status = domain.StatusDeadLetter
	ev.Attempts = attempt.AttemptNum
	ev.LastHTTPStatus = attempt.HTTPStatus
	ev.LastError = attempt.Error
	ev.UpdatedAt = s.nowFn().UTC()
	s.attempts[eventID] = append(s.attempts[eventID], attempt)
	return nil
}

func (s *MemoryOutboxStore) GetEvent(eventID string) (*domain.WebhookEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	ev, ok := s.events[eventID]
	if !ok {
		return nil, domain.ErrNotFound
	}
	return cloneEvent(ev), nil
}

func (s *MemoryOutboxStore) ListDLQ() []*domain.WebhookEvent {
	s.mu.Lock()
	defer s.mu.Unlock()

	var dlq []*domain.WebhookEvent
	for _, ev := range s.events {
		if ev.Status == domain.StatusDeadLetter {
			dlq = append(dlq, cloneEvent(ev))
		}
	}
	sort.Slice(dlq, func(i, j int) bool {
		return dlq[i].UpdatedAt.After(dlq[j].UpdatedAt)
	})
	return dlq
}

func (s *MemoryOutboxStore) ReplayDLQ(eventID string, now time.Time) (*domain.WebhookEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	ev, ok := s.events[eventID]
	if !ok {
		return nil, domain.ErrNotFound
	}
	if ev.Status != domain.StatusDeadLetter {
		return nil, domain.ErrNotDeadLettered
	}
	ev.Status = domain.StatusPending
	ev.Attempts = 0
	ev.LastError = ""
	ev.NextAttemptAt = now.UTC()
	ev.UpdatedAt = now.UTC()
	return cloneEvent(ev), nil
}

func (s *MemoryOutboxStore) RecoverStaleDeliveries(staleBefore time.Time) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.nowFn().UTC()
	recovered := 0
	for _, ev := range s.events {
		if ev.Status == domain.StatusDelivering && ev.UpdatedAt.Before(staleBefore) {
			ev.Status = domain.StatusRetrying
			ev.NextAttemptAt = now
			ev.UpdatedAt = now
			ev.LastError = "recovered after stale delivery timeout"
			recovered++
		}
	}
	return recovered
}
