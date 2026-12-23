package membroker

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
)

// ErrNoQueue means the queue to consume does not exist.
var ErrNoQueue = errors.New("membroker: no such queue")

// Space is one bot's exchanges and queues.
type Space struct {
	b    *Broker
	name string

	mu        sync.Mutex
	exchanges map[string]*exchange
	queues    map[string]*queue
	closed    bool // Close ran: nothing is accepted or delivered until Open
	inflight  int  // delivered and not acknowledged, in every queue
	idle      chan struct{}
	onStatus  map[int]func(Status)
	statusID  int
	dropped   uint64
}

// Status is a message published to an exchange no queue is bound to with a
// status subscriber present (see OnStatus).
type Status struct {
	Type string
	Body []byte
}

// message is one published message, shared by the queues it went to.
type message struct {
	key       string
	pub       amqp.Publishing
	refs      int // queues not done with it; guarded by Space.mu
	confirmed func()
}

type binding struct {
	key  string
	exch string // destination: an exchange or a queue
	q    string
}

// exchange routes by topic. Bindings are indexed by the key's first word
// (the event name), "*" and "#" under "".
type exchange struct {
	kind  string
	binds map[string][]binding
}

// effects are the confirm callbacks collected under the lock and run after
// it: they take the shard's locks. Deliveries are made under the lock,
// which keeps a queue's order whoever triggers them.
type effects struct{ confirms []func() }

func (e *effects) run() {
	for _, f := range e.confirms {
		f()
	}
}

// Open accepts messages (again) after Close.
func (s *Space) Open() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = false
}

// Close stops deliveries, waits until everything delivered is acknowledged
// or ctx ends, and forgets the rest without confirming it: Discord replays
// it when the bot's sessions resume. Queues, bindings and consumers stay
// for the next Open.
func (s *Space) Close(ctx context.Context) error {
	s.mu.Lock()
	s.closed = true
	if s.inflight > 0 {
		s.idle = make(chan struct{})
	}
	idle := s.idle
	s.mu.Unlock()
	var err error
	if idle != nil {
		select {
		case <-idle:
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.idle = nil
	for _, q := range s.queues {
		q.purge(nil)
	}
	return err
}

// Publish routes m to its queues. m.Confirmed is called once they are all
// done with it, or at once if no queue wants it.
func (s *Space) Publish(_ context.Context, m broker.Message) error {
	var fx effects
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return broker.ErrClosed
	}
	msg := &message{key: m.RoutingKey, pub: m.Publishing, confirmed: m.Confirmed}
	qs := s.route(m.Exchange, m.RoutingKey, nil, 0)
	if len(qs) == 0 {
		var subs []func(Status)
		if strings.HasSuffix(m.Exchange, ".status") {
			for _, f := range s.onStatus {
				subs = append(subs, f)
			}
		}
		s.mu.Unlock()
		for _, f := range subs {
			f(Status{Type: m.Publishing.Type, Body: m.Publishing.Body})
		}
		if m.Confirmed != nil {
			m.Confirmed()
		}
		return nil
	}
	msg.refs = len(qs)
	s.b.bytes.Add(int64(len(msg.pub.Body)))
	now := time.Now()
	for _, q := range qs {
		q.push(msg, now, &fx)
	}
	s.mu.Unlock()
	fx.run()
	s.b.evict()
	return nil
}

// OnStatus calls f, which must not block, for every status announcement
// until remove is called.
func (s *Space) OnStatus(f func(Status)) (remove func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.onStatus == nil {
		s.onStatus = map[int]func(Status){}
	}
	s.statusID++
	id := s.statusID
	s.onStatus[id] = f
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.onStatus, id)
	}
}

// route collects the queues bound to exchange ex for key, each once.
func (s *Space) route(ex, key string, out []*queue, depth int) []*queue {
	e := s.exchanges[ex]
	if e == nil || depth > 4 {
		return out
	}
	first, _, _ := strings.Cut(key, ".")
	for _, list := range [2][]binding{e.binds[first], e.binds[""]} {
		for _, b := range list {
			if !matches(b.key, key) {
				continue
			}
			if b.exch != "" {
				out = s.route(b.exch, key, out, depth+1)
			} else if q := s.queues[b.q]; q != nil && !slices.Contains(out, q) {
				out = append(out, q)
			}
		}
	}
	return out
}

// matches reports whether a topic binding key matches a routing key: "*"
// is one word, "#" any number of words.
func matches(pattern, key string) bool {
	for {
		if pattern == "#" {
			return true
		}
		p, prest, pmore := strings.Cut(pattern, ".")
		if p == "#" {
			for {
				if matches(prest, key) {
					return true
				}
				_, rest, more := strings.Cut(key, ".")
				if !more {
					return false
				}
				key = rest
			}
		}
		k, krest, kmore := strings.Cut(key, ".")
		if p != "*" && p != k {
			return false
		}
		if !pmore || !kmore {
			return pmore == kmore || pmore && prest == "#"
		}
		pattern, key = prest, krest
	}
}

func index(key string) string {
	first, _, _ := strings.Cut(key, ".")
	if first == "*" || first == "#" {
		return ""
	}
	return first
}

func (s *Space) bind(source string, b binding) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.exchanges[source]
	if e == nil {
		return notFound("exchange", source)
	}
	if b.exch != "" && s.exchanges[b.exch] == nil {
		return notFound("exchange", b.exch)
	}
	if b.q != "" && s.queues[b.q] == nil {
		return notFound("queue", b.q)
	}
	i := index(b.key)
	if !slices.Contains(e.binds[i], b) {
		e.binds[i] = append(e.binds[i], b)
	}
	return nil
}

func (s *Space) unbind(source string, b binding) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.exchanges[source]; e != nil {
		i := index(b.key)
		e.binds[i] = slices.DeleteFunc(e.binds[i], func(x binding) bool { return x == b })
	}
}

// dropBindings removes every binding to an exchange or queue.
func (s *Space) dropBindings(gone func(binding) bool) {
	for _, e := range s.exchanges {
		for i := range e.binds {
			e.binds[i] = slices.DeleteFunc(e.binds[i], gone)
		}
	}
}

// deleteQueue ends the queue's consumers; its messages are done with.
func (s *Space) deleteQueue(name string, fx *effects) int {
	q := s.queues[name]
	if q == nil {
		return 0
	}
	n := q.ready.len()
	q.purge(fx)
	for _, c := range q.consumers {
		c.gone = true
	}
	q.consumers, q.active = nil, nil
	delete(s.queues, name)
	s.dropBindings(func(b binding) bool { return b.q == name })
	return n
}

func (s *Space) removeAll() {
	var fx effects
	s.mu.Lock()
	for name := range s.queues {
		s.deleteQueue(name, &fx)
	}
	s.exchanges = map[string]*exchange{}
	s.closed = true
	s.mu.Unlock()
	fx.run()
}

func (s *Space) sweep(now time.Time) {
	var fx effects
	s.mu.Lock()
	for name, q := range s.queues {
		q.expireReady(now, &fx)
		if q.expires > 0 && len(q.consumers) == 0 && now.Sub(q.unusedSince) > q.expires {
			s.deleteQueue(name, &fx)
		}
	}
	s.mu.Unlock()
	fx.run()
}

func (s *Space) readyBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for _, q := range s.queues {
		n += q.readyBytes
	}
	return n
}

// drop removes the oldest waiting events, about want bytes, from the
// space's queues, the largest first.
func (s *Space) drop(want int64) (events int) {
	var fx effects
	s.mu.Lock()
	for want > 0 {
		var big *queue
		for _, q := range s.queues {
			if q.ready.len() > 0 && (big == nil || q.readyBytes > big.readyBytes) {
				big = q
			}
		}
		if big == nil {
			break
		}
		want -= int64(big.dropHead(&fx))
		events++
	}
	s.mu.Unlock()
	fx.run()
	return events
}

// Stats describes a space.
type Stats struct {
	Queues, Ready, Unacked int
	Dropped                uint64 // by size limits, not by age
}

// Stats counts the space's messages.
func (s *Space) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := Stats{Queues: len(s.queues), Unacked: s.inflight, Dropped: s.dropped}
	for _, q := range s.queues {
		st.Ready += q.ready.len()
	}
	return st
}

// Connected and PendingBytes make a Space usable where a publisher pool
// is: memory is always there, and it bounds itself.
func (s *Space) Connected() bool { return true }

// PendingBytes is what the space's queues hold.
func (s *Space) PendingBytes() int { return int(s.readyBytes()) }

func notFound(kind, name string) error {
	return &amqp.Error{Code: amqp.NotFound, Reason: fmt.Sprintf("no %s %q", kind, name)}
}
