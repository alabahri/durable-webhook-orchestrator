package worker

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/alabahri/durable-webhook-orchestrator/internal/domain"
	"github.com/alabahri/durable-webhook-orchestrator/internal/observability"
	"github.com/alabahri/durable-webhook-orchestrator/internal/outbox"
	"github.com/alabahri/durable-webhook-orchestrator/internal/ratelimit"
	"github.com/alabahri/durable-webhook-orchestrator/internal/security"
)

type Config struct {
	NumWorkers    int
	BatchSize     int
	PollInterval  time.Duration
	BaseBackoff   time.Duration
	MaxBackoff    time.Duration
	HTTPTimeout   time.Duration
	SigningSecret string
}

type Pool struct {
	store   outbox.Store
	limiter *ratelimit.TokenBucketLimiter
	metrics *observability.Metrics
	logger  *slog.Logger
	client  *http.Client
	cfg     Config

	jobs chan *domain.WebhookEvent
	wg   sync.WaitGroup
}

func NewPool(
	store outbox.Store,
	limiter *ratelimit.TokenBucketLimiter,
	metrics *observability.Metrics,
	logger *slog.Logger,
	cfg Config,
) *Pool {
	if cfg.NumWorkers <= 0 {
		cfg.NumWorkers = 4
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 32
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 25 * time.Millisecond
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 50 * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 5 * time.Second
	}
	if cfg.HTTPTimeout <= 0 {
		cfg.HTTPTimeout = 5 * time.Second
	}
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &Pool{
		store:   store,
		limiter: limiter,
		metrics: metrics,
		logger:  logger,
		client:  &http.Client{Timeout: cfg.HTTPTimeout},
		cfg:     cfg,
		jobs:    make(chan *domain.WebhookEvent, cfg.BatchSize*2),
	}
}

func (p *Pool) Start(ctx context.Context) {
	for i := 0; i < p.cfg.NumWorkers; i++ {
		p.wg.Add(1)
		go p.workerLoop(i)
	}

	p.wg.Add(1)
	go p.pollerLoop(ctx)
}

func (p *Pool) Wait() {
	p.wg.Wait()
}

func (p *Pool) pollerLoop(ctx context.Context) {
	defer p.wg.Done()
	defer close(p.jobs)

	ticker := time.NewTicker(p.cfg.PollInterval)
	defer ticker.Stop()

	for {
		batch := p.store.ClaimBatch(p.cfg.BatchSize, time.Now())
		for _, ev := range batch {
			select {
			case p.jobs <- ev:
			case <-ctx.Done():
				return
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (p *Pool) workerLoop(workerID int) {
	defer p.wg.Done()
	for ev := range p.jobs {
		p.deliverOne(workerID, ev)
	}
}

func hostFromURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return raw
	}
	return u.Host
}

func (p *Pool) computeBackoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	shift := attempt - 1
	if shift > 10 {
		shift = 10
	}
	d := p.cfg.BaseBackoff << shift
	if d > p.cfg.MaxBackoff {
		d = p.cfg.MaxBackoff
	}
	return d
}

func isRetryableStatus(code int) bool {
	return code == http.StatusTooManyRequests || code >= 500
}

func (p *Pool) deliverOne(workerID int, ev *domain.WebhookEvent) {
	host := hostFromURL(ev.TargetURL)
	if p.limiter != nil && !p.limiter.Allow(host) {
		p.metrics.RateLimitedTotal.Add(1)
		_ = p.store.ScheduleRetry(ev.ID, time.Now().Add(p.cfg.BaseBackoff), domain.DeliveryAttempt{
			EventID:     ev.ID,
			AttemptNum:  ev.Attempts,
			Error:       domain.ErrRateLimited.Error(),
			AttemptedAt: time.Now().UTC(),
		})
		return
	}

	attemptNum := ev.Attempts + 1
	start := time.Now()
	req, err := http.NewRequest(http.MethodPost, ev.TargetURL, bytes.NewReader(ev.Payload))
	if err != nil {
		_ = p.store.MoveToDLQ(ev.ID, domain.DeliveryAttempt{
			EventID:     ev.ID,
			AttemptNum:  attemptNum,
			Error:       err.Error(),
			AttemptedAt: time.Now().UTC(),
		})
		p.metrics.FailedTotal.Add(1)
		p.metrics.DLQTotal.Add(1)
		return
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Webhook-Id", ev.ID)
	req.Header.Set("X-Webhook-Event-Type", ev.EventType)
	req.Header.Set("X-Webhook-Signature", security.SignPayload(p.cfg.SigningSecret, ev.Payload, start.Unix()))

	resp, err := p.client.Do(req)
	elapsedUs := time.Since(start).Microseconds()
	if elapsedUs < 0 {
		elapsedUs = 0
	}
	p.metrics.LatencyUsSum.Add(uint64(elapsedUs))

	statusCode := 0
	var errMsg string
	retryable := false

	if err != nil {
		errMsg = err.Error()
		retryable = true
	} else {
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		statusCode = resp.StatusCode
		if statusCode >= 200 && statusCode < 300 {
			_ = p.store.MarkDelivered(ev.ID, domain.DeliveryAttempt{
				EventID:     ev.ID,
				AttemptNum:  attemptNum,
				HTTPStatus:  statusCode,
				DurationUs:  elapsedUs,
				AttemptedAt: time.Now().UTC(),
			})
			p.metrics.DeliveredTotal.Add(1)
			return
		}
		errMsg = fmt.Sprintf("HTTP %d", statusCode)
		retryable = isRetryableStatus(statusCode)
	}

	attempt := domain.DeliveryAttempt{
		EventID:     ev.ID,
		AttemptNum:  attemptNum,
		HTTPStatus:  statusCode,
		DurationUs:  elapsedUs,
		Error:       errMsg,
		AttemptedAt: time.Now().UTC(),
	}

	if retryable && attemptNum < ev.MaxAttempts {
		p.metrics.RetriesTotal.Add(1)
		delay := p.computeBackoff(attemptNum)
		_ = p.store.ScheduleRetry(ev.ID, time.Now().Add(delay), attempt)
		p.logger.Warn("Scheduled webhook retry", "worker", workerID, "event_id", ev.ID, "attempt", attemptNum, "delay_ms", delay.Milliseconds())
		return
	}

	p.metrics.FailedTotal.Add(1)
	p.metrics.DLQTotal.Add(1)
	_ = p.store.MoveToDLQ(ev.ID, attempt)
	p.logger.Error("Moved webhook event to DLQ", "worker", workerID, "event_id", ev.ID, "attempt", attemptNum, "reason", errMsg)
}
