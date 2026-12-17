package gateway

import (
	"context"
	"sync"
	"time"
)

// IdentifyLimiter spaces logins: one per interval in each rate-limit bucket,
// where the bucket is shard_id % max_concurrency.
type IdentifyLimiter struct {
	maxConcurrency int
	interval       time.Duration

	mu   sync.Mutex
	next map[int]time.Time
}

// NewIdentifyLimiter creates a limiter. Discord's interval is 5 seconds.
func NewIdentifyLimiter(maxConcurrency int, interval time.Duration) *IdentifyLimiter {
	if maxConcurrency < 1 {
		maxConcurrency = 1
	}
	return &IdentifyLimiter{maxConcurrency: maxConcurrency, interval: interval, next: map[int]time.Time{}}
}

// Wait blocks until the shard may log in.
func (l *IdentifyLimiter) Wait(ctx context.Context, shardID int) error {
	bucket := shardID % l.maxConcurrency
	l.mu.Lock()
	now := time.Now()
	at := l.next[bucket]
	if at.Before(now) {
		at = now
	}
	l.next[bucket] = at.Add(l.interval)
	l.mu.Unlock()

	wait := time.Until(at)
	if wait <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(wait)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
