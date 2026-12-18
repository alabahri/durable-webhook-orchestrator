package ratelimit

import (
	"testing"
	"time"
)

func TestTokenBucketLimiterRefillAndBurst(t *testing.T) {
	now := time.Unix(1700000000, 0)
	lim := NewTokenBucketLimiter(2.0, 2, func() time.Time { return now })

	if !lim.Allow("hooks.slack.com") {
		t.Fatal("expected burst slot 1 allowed")
	}
	if !lim.Allow("hooks.slack.com") {
		t.Fatal("expected burst slot 2 allowed")
	}
	if lim.Allow("hooks.slack.com") {
		t.Fatal("expected 3rd call in same instant rate-limited")
	}

	// Advance 600ms => 1.2 tokens added => 1 request allowed
	now = now.Add(600 * time.Millisecond)
	if !lim.Allow("hooks.slack.com") {
		t.Fatal("expected refill after 600ms to allow 1 call")
	}
	if lim.Allow("hooks.slack.com") {
		t.Fatal("expected second immediate call blocked")
	}
}
