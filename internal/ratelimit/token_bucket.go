package ratelimit

import (
	"sync"
	"time"
)

type bucket struct {
	tokens     float64
	lastRefill time.Time
}

type TokenBucketLimiter struct {
	mu           sync.Mutex
	ratePerSec   float64
	burst        float64
	buckets      map[string]*bucket
	nowFn        func() time.Time
}

func NewTokenBucketLimiter(ratePerSec float64, burst int, nowFn func() time.Time) *TokenBucketLimiter {
	if nowFn == nil {
		nowFn = time.Now
	}
	return &TokenBucketLimiter{
		ratePerSec: ratePerSec,
		burst:      float64(burst),
		buckets:    make(map[string]*bucket),
		nowFn:      nowFn,
	}
}

func (l *TokenBucketLimiter) Allow(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.nowFn()
	b, exists := l.buckets[key]
	if !exists {
		b = &bucket{tokens: l.burst, lastRefill: now}
		l.buckets[key] = b
	}

	elapsed := now.Sub(b.lastRefill).Seconds()
	if elapsed > 0 {
		b.tokens += elapsed * l.ratePerSec
		if b.tokens > l.burst {
			b.tokens = l.burst
		}
		b.lastRefill = now
	}

	if b.tokens < 1.0 {
		return false
	}
	b.tokens -= 1.0
	return true
}
