package outbox

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"github.com/alabahri/durable-webhook-orchestrator/internal/domain"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const pgSchemaSQL = `
CREATE TABLE IF NOT EXISTS webhook_events (
  id TEXT PRIMARY KEY,
  idempotency_key TEXT UNIQUE,
  payload_hash TEXT NOT NULL,
  target_url TEXT NOT NULL,
  tenant_id TEXT NOT NULL,
  event_type TEXT NOT NULL,
  payload JSONB NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('pending', 'delivering', 'delivered', 'retrying', 'dead_lettered')),
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 5,
  next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  last_error TEXT,
  last_http_status INTEGER,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  delivered_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_eligible
  ON webhook_events (next_attempt_at ASC)
  WHERE status IN ('pending', 'retrying');

CREATE TABLE IF NOT EXISTS delivery_attempts (
  id BIGSERIAL PRIMARY KEY,
  event_id TEXT NOT NULL REFERENCES webhook_events(id) ON DELETE CASCADE,
  attempt_num INTEGER NOT NULL,
  http_status INTEGER,
  duration_us BIGINT NOT NULL,
  error TEXT,
  attempted_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
`

// PostgresOutboxStore implements Store backed by PostgreSQL FOR UPDATE SKIP LOCKED.
type PostgresOutboxStore struct {
	pool  *pgxpool.Pool
	nowFn func() time.Time
}

func NewPostgresOutboxStore(ctx context.Context, databaseURL string, nowFn func() time.Time) (*PostgresOutboxStore, error) {
	if nowFn == nil {
		nowFn = time.Now
	}
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}
	return &PostgresOutboxStore{pool: pool, nowFn: nowFn}, nil
}

func (s *PostgresOutboxStore) Close() {
	s.pool.Close()
}

func (s *PostgresOutboxStore) EnsureSchema(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, pgSchemaSQL)
	return err
}

func newEventID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("evt_%d", time.Now().UnixNano())
	}
	return "evt_" + hex.EncodeToString(b[:])
}

func scanEvent(row pgx.Row) (*domain.WebhookEvent, error) {
	var ev domain.WebhookEvent
	var idemKey sql.NullString
	var lastErr sql.NullString
	var lastHTTP sql.NullInt32
	var deliveredAt sql.NullTime

	err := row.Scan(
		&ev.ID,
		&idemKey,
		&ev.PayloadHash,
		&ev.TargetURL,
		&ev.TenantID,
		&ev.EventType,
		&ev.Payload,
		&ev.Status,
		&ev.Attempts,
		&ev.MaxAttempts,
		&ev.NextAttemptAt,
		&lastErr,
		&lastHTTP,
		&ev.CreatedAt,
		&ev.UpdatedAt,
		&deliveredAt,
	)
	if err != nil {
		return nil, err
	}
	if idemKey.Valid {
		ev.IdempotencyKey = idemKey.String
	}
	if lastErr.Valid {
		ev.LastError = lastErr.String
	}
	if lastHTTP.Valid {
		ev.LastHTTPStatus = int(lastHTTP.Int32)
	}
	if deliveredAt.Valid {
		t := deliveredAt.Time.UTC()
		ev.DeliveredAt = &t
	}
	return &ev, nil
}

const selectEventCols = `
  id, idempotency_key, payload_hash, target_url, tenant_id, event_type,
  payload, status, attempts, max_attempts, next_attempt_at, last_error,
  last_http_status, created_at, updated_at, delivered_at
`

func (s *PostgresOutboxStore) Enqueue(req domain.EnqueueRequest) (*domain.WebhookEvent, bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pHash := hashEnqueue(req)
	maxAttempts := req.MaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = 5
	}
	payload := req.Payload
	if len(payload) == 0 {
		payload = []byte("{}")
	}

	var idemParam any
	if req.IdempotencyKey != "" {
		idemParam = req.IdempotencyKey
	}

	id := newEventID()
	now := s.nowFn().UTC()

	const insertSQL = `
		INSERT INTO webhook_events (
			id, idempotency_key, payload_hash, target_url, tenant_id, event_type,
			payload, status, attempts, max_attempts, next_attempt_at, created_at, updated_at
		) VALUES (
			$1, $2, $3, $4, $5, $6,
			$7::jsonb, 'pending', 0, $8, $9, $9, $9
		)
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING ` + selectEventCols

	ev, err := scanEvent(s.pool.QueryRow(
		ctx, insertSQL, id, idemParam, pHash, req.TargetURL, req.TenantID, req.EventType, string(payload), maxAttempts, now,
	))
	if err == nil {
		return ev, false, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, false, err
	}

	const existingSQL = `SELECT ` + selectEventCols + ` FROM webhook_events WHERE idempotency_key = $1`
	existing, err := scanEvent(s.pool.QueryRow(ctx, existingSQL, req.IdempotencyKey))
	if err != nil {
		return nil, false, err
	}
	if existing.PayloadHash != pHash {
		return nil, false, domain.ErrIdempotencyConflict
	}
	return existing, true, nil
}

// ClaimBatch atomically claims up to limit eligible events using FOR UPDATE SKIP LOCKED.
func (s *PostgresOutboxStore) ClaimBatch(limit int, now time.Time) []*domain.WebhookEvent {
	if limit <= 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	const claimSQL = `
		WITH next_batch AS (
			SELECT id FROM webhook_events
			WHERE status IN ('pending', 'retrying') AND next_attempt_at <= $1
			ORDER BY next_attempt_at ASC
			FOR UPDATE SKIP LOCKED
			LIMIT $2
		)
		UPDATE webhook_events w
		SET status = 'delivering', updated_at = $1
		FROM next_batch
		WHERE w.id = next_batch.id
		RETURNING w.id, w.idempotency_key, w.payload_hash, w.target_url, w.tenant_id, w.event_type,
		          w.payload, w.status, w.attempts, w.max_attempts, w.next_attempt_at, w.last_error,
		          w.last_http_status, w.created_at, w.updated_at, w.delivered_at
	`

	rows, err := s.pool.Query(ctx, claimSQL, now.UTC(), limit)
	if err != nil {
		return nil
	}
	defer rows.Close()

	var claimed []*domain.WebhookEvent
	for rows.Next() {
		ev, scanErr := scanEvent(rows)
		if scanErr == nil {
			claimed = append(claimed, ev)
		}
	}
	return claimed
}

func (s *PostgresOutboxStore) recordAttemptAndUpdate(
	eventID string,
	status domain.DeliveryStatus,
	nextAttemptAt *time.Time,
	deliveredAt *time.Time,
	attempt domain.DeliveryAttempt,
) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	now := s.nowFn().UTC()
	var res pgx.Row
	switch status {
	case domain.StatusDelivered:
		tag, execErr := tx.Exec(ctx, `
			UPDATE webhook_events
			SET status = 'delivered', attempts = $2, last_http_status = $3,
			    last_error = '', updated_at = $4, delivered_at = $5
			WHERE id = $1
		`, eventID, attempt.AttemptNum, attempt.HTTPStatus, now, deliveredAt)
		if execErr != nil {
			return execErr
		}
		if tag.RowsAffected() == 0 {
			return domain.ErrNotFound
		}
	case domain.StatusRetrying:
		tag, execErr := tx.Exec(ctx, `
			UPDATE webhook_events
			SET status = 'retrying', attempts = $2, last_http_status = $3,
			    last_error = $4, next_attempt_at = $5, updated_at = $6
			WHERE id = $1
		`, eventID, attempt.AttemptNum, attempt.HTTPStatus, attempt.Error, nextAttemptAt.UTC(), now)
		if execErr != nil {
			return execErr
		}
		if tag.RowsAffected() == 0 {
			return domain.ErrNotFound
		}
	case domain.StatusDeadLetter:
		tag, execErr := tx.Exec(ctx, `
			UPDATE webhook_events
			SET status = 'dead_lettered', attempts = $2, last_http_status = $3,
			    last_error = $4, updated_at = $5
			WHERE id = $1
		`, eventID, attempt.AttemptNum, attempt.HTTPStatus, attempt.Error, now)
		if execErr != nil {
			return execErr
		}
		if tag.RowsAffected() == 0 {
			return domain.ErrNotFound
		}
	default:
		_ = res
	}

	_, err = tx.Exec(ctx, `
		INSERT INTO delivery_attempts (event_id, attempt_num, http_status, duration_us, error, attempted_at)
		VALUES ($1, $2, $3, $4, $5, $6)
	`, eventID, attempt.AttemptNum, attempt.HTTPStatus, attempt.DurationUs, attempt.Error, attempt.AttemptedAt.UTC())
	if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (s *PostgresOutboxStore) MarkDelivered(eventID string, attempt domain.DeliveryAttempt) error {
	now := s.nowFn().UTC()
	return s.recordAttemptAndUpdate(eventID, domain.StatusDelivered, nil, &now, attempt)
}

func (s *PostgresOutboxStore) ScheduleRetry(eventID string, nextAttemptAt time.Time, attempt domain.DeliveryAttempt) error {
	return s.recordAttemptAndUpdate(eventID, domain.StatusRetrying, &nextAttemptAt, nil, attempt)
}

func (s *PostgresOutboxStore) MoveToDLQ(eventID string, attempt domain.DeliveryAttempt) error {
	return s.recordAttemptAndUpdate(eventID, domain.StatusDeadLetter, nil, nil, attempt)
}

func (s *PostgresOutboxStore) GetEvent(eventID string) (*domain.WebhookEvent, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ev, err := scanEvent(s.pool.QueryRow(ctx, `SELECT `+selectEventCols+` FROM webhook_events WHERE id = $1`, eventID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, domain.ErrNotFound
	}
	return ev, err
}

func (s *PostgresOutboxStore) ListDLQ() []*domain.WebhookEvent {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rows, err := s.pool.Query(ctx, `
		SELECT `+selectEventCols+` FROM webhook_events
		WHERE status = 'dead_lettered'
		ORDER BY updated_at DESC
	`)
	if err != nil {
		return nil
	}
	defer rows.Close()

	var dlq []*domain.WebhookEvent
	for rows.Next() {
		ev, scanErr := scanEvent(rows)
		if scanErr == nil {
			dlq = append(dlq, ev)
		}
	}
	return dlq
}

func (s *PostgresOutboxStore) ReplayDLQ(eventID string, now time.Time) (*domain.WebhookEvent, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ev, err := scanEvent(s.pool.QueryRow(ctx, `
		UPDATE webhook_events
		SET status = 'pending', attempts = 0, last_error = '',
		    next_attempt_at = $2, updated_at = $2
		WHERE id = $1 AND status = 'dead_lettered'
		RETURNING `+selectEventCols, eventID, now.UTC()))
	if err == nil {
		return ev, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	if _, getErr := s.GetEvent(eventID); errors.Is(getErr, domain.ErrNotFound) {
		return nil, domain.ErrNotFound
	}
	return nil, domain.ErrNotDeadLettered
}

func (s *PostgresOutboxStore) RecoverStaleDeliveries(staleBefore time.Time) int {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	now := s.nowFn().UTC()
	tag, err := s.pool.Exec(ctx, `
		UPDATE webhook_events
		SET status = 'retrying', next_attempt_at = $2, updated_at = $2,
		    last_error = 'recovered after stale delivery timeout'
		WHERE status = 'delivering' AND updated_at < $1
	`, staleBefore.UTC(), now)
	if err != nil {
		return 0
	}
	return int(tag.RowsAffected())
}
