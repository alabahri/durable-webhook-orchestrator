package domain

import (
	"errors"
	"time"
)

type DeliveryStatus string

const (
	StatusPending     DeliveryStatus = "pending"
	StatusDelivering  DeliveryStatus = "delivering"
	StatusDelivered   DeliveryStatus = "delivered"
	StatusRetrying    DeliveryStatus = "retrying"
	StatusDeadLetter  DeliveryStatus = "dead_lettered"
)

var (
	ErrNotFound            = errors.New("webhook event not found")
	ErrIdempotencyConflict = errors.New("idempotency key bound to different payload")
	ErrRateLimited         = errors.New("target rate limit exceeded")
	ErrInvalidTargetURL    = errors.New("target URL failed SSRF policy")
	ErrNotDeadLettered     = errors.New("event is not in dead_lettered state")
)

type WebhookEvent struct {
	ID             string         `json:"id"`
	IdempotencyKey string         `json:"idempotency_key"`
	PayloadHash    string         `json:"payload_hash"`
	TargetURL      string         `json:"target_url"`
	TenantID       string         `json:"tenant_id"`
	EventType      string         `json:"event_type"`
	Payload        []byte         `json:"payload"`
	Status         DeliveryStatus `json:"status"`
	Attempts       int            `json:"attempts"`
	MaxAttempts    int            `json:"max_attempts"`
	NextAttemptAt  time.Time      `json:"next_attempt_at"`
	LastError      string         `json:"last_error,omitempty"`
	LastHTTPStatus int            `json:"last_http_status,omitempty"`
	CreatedAt      time.Time      `json:"created_at"`
	UpdatedAt      time.Time      `json:"updated_at"`
	DeliveredAt    *time.Time     `json:"delivered_at,omitempty"`
}

type DeliveryAttempt struct {
	EventID    string    `json:"event_id"`
	AttemptNum int       `json:"attempt_num"`
	HTTPStatus int       `json:"http_status"`
	DurationUs int64     `json:"duration_us"`
	Error      string    `json:"error,omitempty"`
	AttemptedAt time.Time `json:"attempted_at"`
}

type EnqueueRequest struct {
	IdempotencyKey string `json:"idempotency_key"`
	TargetURL      string `json:"target_url"`
	TenantID       string `json:"tenant_id"`
	EventType      string `json:"event_type"`
	Payload        []byte `json:"payload"`
	MaxAttempts    int    `json:"max_attempts"`
}
