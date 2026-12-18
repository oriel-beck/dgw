package gateway

import (
	"context"
	"sync"
	"time"
)

// IdentifyLimiter spaces logins: one per interval in each rate-limit bucket,
// where the bucket is shard_id % max_concurrency.
//
// Discord counts the interval between identifies as they arrive, so a
// permit holds its bucket until the identify is sent (or the attempt
// fails), and the next login in that bucket waits a full interval from
// then. Counting from when the permit was handed out instead let
// connections that opened slowly bunch up behind faster ones. The wait is
// 5% longer than the interval, so uneven network delays cannot bring two
// identifies closer than the interval when they reach Discord.
type IdentifyLimiter struct {
	maxConcurrency int
	interval       time.Duration

	mu      sync.Mutex
	buckets map[int]*bucket
	hold    time.Time // no bucket's login before this
}

type bucket struct {
	slot chan struct{} // holds one token: the bucket is free
	next time.Time     // guarded by IdentifyLimiter.mu
}

// NewIdentifyLimiter creates a limiter. Discord's interval is 5 seconds.
func NewIdentifyLimiter(maxConcurrency int, interval time.Duration) *IdentifyLimiter {
	if maxConcurrency < 1 {
		maxConcurrency = 1
	}
	return &IdentifyLimiter{maxConcurrency: maxConcurrency, interval: interval, buckets: map[int]*bucket{}}
}

// Wait blocks until the shard may log in. The caller must call done once
// the identify is sent or the attempt failed.
func (l *IdentifyLimiter) Wait(ctx context.Context, shardID int) (done func(), err error) {
	b := l.bucket(shardID % l.maxConcurrency)
	select {
	case <-b.slot:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	l.mu.Lock()
	wait := time.Until(b.next)
	if h := time.Until(l.hold); h > wait {
		wait = h
	}
	l.mu.Unlock()
	if wait > 0 {
		t := time.NewTimer(wait)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			b.slot <- struct{}{}
			return nil, ctx.Err()
		}
	}
	return sync.OnceFunc(func() {
		l.mu.Lock()
		b.next = time.Now().Add(l.interval + l.interval/20)
		l.mu.Unlock()
		b.slot <- struct{}{}
	}), nil
}

// HoldUntil keeps every bucket closed until one interval (plus the
// margin) after last, a login whose bucket is unknown (made by the
// previous run).
func (l *IdentifyLimiter) HoldUntil(last time.Time) {
	if last.IsZero() {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if t := last.Add(l.interval + l.interval/20); t.After(l.hold) {
		l.hold = t
	}
}

func (l *IdentifyLimiter) bucket(id int) *bucket {
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.buckets[id]
	if b == nil {
		b = &bucket{slot: make(chan struct{}, 1)}
		b.slot <- struct{}{}
		l.buckets[id] = b
	}
	return b
}
