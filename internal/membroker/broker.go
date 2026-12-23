// Package membroker keeps bots' event queues in dgw's own memory, for
// TRANSPORT=gateway: the same exchanges, queues, bindings and consumer
// rules as RabbitMQ, without RabbitMQ.
//
// Memory does not survive a restart, so an event is confirmed only once
// every queue it went to is done with it: a consumer acknowledged it, or
// it expired or was dropped by a limit. The shard's confirmed sequence, and
// so the point a restarted dgw resumes from, never passes an event that is
// still waiting here: Discord replays it.
package membroker

import (
	"cmp"
	"context"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Config configures a Broker.
type Config struct {
	// MaxBytes bounds the event bodies held for all bots together. Beyond
	// it the largest queues lose their oldest events, so one bot whose
	// consumer is stuck does not cost the others theirs. Default 256 MB.
	MaxBytes int64
	// MaxQueueBytes caps every queue, whatever size its service asked
	// for. Default 32 MB.
	MaxQueueBytes int64
	// SweepInterval is how often expired events and unused queues are
	// removed. Default 500ms.
	SweepInterval time.Duration
	Logger        *slog.Logger
}

// Broker holds one Space per bot.
type Broker struct {
	cfg Config
	log *slog.Logger

	mu     sync.RWMutex
	spaces map[string]*Space

	bytes    atomic.Int64 // bodies held, each counted once
	evicting atomic.Bool
	warned   time.Time // guarded by evicting
	evicted  int       // since warned, guarded by evicting
}

// New creates a broker; Run must run for events to expire.
func New(cfg Config) *Broker {
	if cfg.MaxBytes <= 0 {
		cfg.MaxBytes = 256 << 20
	}
	if cfg.MaxQueueBytes <= 0 {
		cfg.MaxQueueBytes = 32 << 20
	}
	if cfg.SweepInterval <= 0 {
		cfg.SweepInterval = 500 * time.Millisecond
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Broker{cfg: cfg, log: cfg.Logger.With("component", "membroker"), spaces: map[string]*Space{}}
}

// Space returns the space of a namespace, creating it if needed. Names in
// one space are never visible in another.
func (b *Broker) Space(namespace string) *Space {
	b.mu.Lock()
	defer b.mu.Unlock()
	s := b.spaces[namespace]
	if s == nil {
		s = &Space{b: b, name: namespace, exchanges: map[string]*exchange{}, queues: map[string]*queue{}}
		b.spaces[namespace] = s
	}
	return s
}

// Lookup returns a namespace's space, or nil.
func (b *Broker) Lookup(namespace string) *Space {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.spaces[namespace]
}

// Remove deletes a namespace with everything in it (the bot left).
func (b *Broker) Remove(namespace string) {
	b.mu.Lock()
	s := b.spaces[namespace]
	delete(b.spaces, namespace)
	b.mu.Unlock()
	if s != nil {
		s.removeAll()
	}
}

// Bytes is the size of the event bodies held.
func (b *Broker) Bytes() int64 { return b.bytes.Load() }

// Run removes expired events and unused queues until ctx is done.
func (b *Broker) Run(ctx context.Context) {
	t := time.NewTicker(b.cfg.SweepInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			for _, s := range b.list() {
				s.sweep(now)
			}
		}
	}
}

func (b *Broker) list() []*Space {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]*Space, 0, len(b.spaces))
	for _, s := range b.spaces {
		out = append(out, s)
	}
	return out
}

// evict brings the total back under MaxBytes, taking the oldest events of
// the largest queues. It is called without any space locked. It stops at
// 90%, so it does not run again for every event while memory is short.
func (b *Broker) evict() {
	if b.bytes.Load() <= b.cfg.MaxBytes || !b.evicting.CompareAndSwap(false, true) {
		return
	}
	defer b.evicting.Store(false)
	type load struct {
		s     *Space
		bytes int64
	}
	var loads []load
	for _, s := range b.list() {
		if n := s.readyBytes(); n > 0 {
			loads = append(loads, load{s, n})
		}
	}
	slices.SortFunc(loads, func(x, y load) int { return cmp.Compare(y.bytes, x.bytes) })
	target := b.cfg.MaxBytes / 10 * 9
	for i, l := range loads {
		over := b.bytes.Load() - target
		if over <= 0 {
			break
		}
		// Take the largest down to the size of the next one at most, then
		// both, and so on; the last pass takes what is still needed.
		next := int64(0)
		if i+1 < len(loads) {
			next = loads[i+1].bytes
		}
		want := max(min(over, l.bytes-next), min(over, l.bytes/2))
		b.evicted += l.s.drop(want)
	}
	if b.evicted > 0 && time.Since(b.warned) > 10*time.Second {
		b.log.Warn("memory for events is full (MEMORY_MAX_MB): dropped the oldest events of the largest backlogs",
			"events", b.evicted, "largest", loads[0].s.name, "held_bytes", b.bytes.Load())
		b.warned, b.evicted = time.Now(), 0
	}
}
