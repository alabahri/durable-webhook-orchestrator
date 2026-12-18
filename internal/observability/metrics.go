package observability

import (
	"fmt"
	"strings"
	"sync/atomic"
)

type Metrics struct {
	EnqueuedTotal     atomic.Uint64
	DeliveredTotal    atomic.Uint64
	FailedTotal       atomic.Uint64
	RetriesTotal      atomic.Uint64
	DLQTotal          atomic.Uint64
	RateLimitedTotal  atomic.Uint64
	LatencyUsSum      atomic.Uint64
}

func (m *Metrics) RenderPrometheusText() string {
	var b strings.Builder
	b.WriteString("# HELP webhook_events_enqueued_total Total webhook events accepted into outbox.\n")
	b.WriteString("# TYPE webhook_events_enqueued_total counter\n")
	fmt.Fprintf(&b, "webhook_events_enqueued_total %d\n", m.EnqueuedTotal.Load())

	b.WriteString("# HELP webhook_deliveries_total Total completed webhook delivery outcomes.\n")
	b.WriteString("# TYPE webhook_deliveries_total counter\n")
	fmt.Fprintf(&b, "webhook_deliveries_total{status=\"delivered\"} %d\n", m.DeliveredTotal.Load())
	fmt.Fprintf(&b, "webhook_deliveries_total{status=\"failed\"} %d\n", m.FailedTotal.Load())

	b.WriteString("# HELP webhook_retries_total Total retry attempts scheduled.\n")
	b.WriteString("# TYPE webhook_retries_total counter\n")
	fmt.Fprintf(&b, "webhook_retries_total %d\n", m.RetriesTotal.Load())

	b.WriteString("# HELP webhook_dlq_total Total events moved to Dead-Letter Queue.\n")
	b.WriteString("# TYPE webhook_dlq_total counter\n")
	fmt.Fprintf(&b, "webhook_dlq_total %d\n", m.DLQTotal.Load())

	b.WriteString("# HELP webhook_rate_limited_total Total delivery cycles deferred by per-host token bucket.\n")
	b.WriteString("# TYPE webhook_rate_limited_total counter\n")
	fmt.Fprintf(&b, "webhook_rate_limited_total %d\n", m.RateLimitedTotal.Load())

	b.WriteString("# HELP webhook_delivery_latency_us_sum Cumulative HTTP webhook dispatch duration in microseconds.\n")
	b.WriteString("# TYPE webhook_delivery_latency_us_sum counter\n")
	fmt.Fprintf(&b, "webhook_delivery_latency_us_sum %d\n", m.LatencyUsSum.Load())
	return b.String()
}
