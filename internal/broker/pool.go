package broker

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// PoolGroup is how many consecutive shards share one publisher connection,
// and PoolMax the most connections a pool opens. RabbitMQ takes a
// connection's messages through one channel process, which caps one
// connection at roughly 10,000-20,000 messages per second on a small
// server; a bot with more shards gets more connections, so its events
// are not held back there. A shard always publishes on the same
// connection, which keeps its events in order.
const (
	PoolGroup = 50
	PoolMax   = 16
)

// Pool is a bot's publishers: one per group of PoolGroup shards (wrapping
// around at PoolMax), opened when a shard of the group first publishes.
// Bots under PoolGroup shards use one connection.
type Pool struct {
	cfg PublisherConfig

	mu     sync.Mutex
	pubs   [PoolMax]*Publisher
	closed bool
}

// NewPool makes a pool; cfg configures each publisher (each gets the whole
// MaxPendingBytes). The first publisher (shard 0's, also used for
// messages of no shard) connects at once.
func NewPool(cfg PublisherConfig) *Pool {
	p := &Pool{cfg: cfg}
	p.For(0)
	return p
}

// For returns the publisher for shard.
func (p *Pool) For(shard int) *Publisher {
	i := max(shard, 0) / PoolGroup % PoolMax
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pubs[i] == nil {
		cfg := p.cfg
		if i > 0 {
			name := cfg.ConnectionName
			if name == "" {
				name = "dgw"
			}
			cfg.ConnectionName = fmt.Sprintf("%s-%d", name, i)
		}
		p.pubs[i] = NewPublisher(cfg)
		if p.closed {
			_ = p.pubs[i].Close(context.Background())
		}
	}
	return p.pubs[i]
}

// Publish publishes a message of no particular shard (on shard 0's
// connection).
func (p *Pool) Publish(ctx context.Context, m Message) error { return p.For(0).Publish(ctx, m) }

func (p *Pool) open() []*Publisher {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []*Publisher
	for _, x := range p.pubs {
		if x != nil {
			out = append(out, x)
		}
	}
	return out
}

// Connected reports whether every open publisher is connected.
func (p *Pool) Connected() bool {
	for _, x := range p.open() {
		if !x.Connected() {
			return false
		}
	}
	return true
}

// PendingBytes sums the publishers' unconfirmed bytes.
func (p *Pool) PendingBytes() int {
	n := 0
	for _, x := range p.open() {
		n += x.PendingBytes()
	}
	return n
}

// Connections is how many publishers are open.
func (p *Pool) Connections() int { return len(p.open()) }

// Close closes every publisher (see Publisher.Close); publishers opened
// later are closed at once.
func (p *Pool) Close(ctx context.Context) error {
	p.mu.Lock()
	p.closed = true
	p.mu.Unlock()
	var errs []error
	for _, x := range p.open() {
		errs = append(errs, x.Close(ctx))
	}
	return errors.Join(errs...)
}
