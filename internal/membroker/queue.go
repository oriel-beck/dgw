package membroker

import (
	"slices"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Delivery is a message handed to a consumer.
type Delivery struct {
	// Tag identifies the delivery to Consumer.Ack.
	Tag         uint64
	RoutingKey  string
	Redelivered bool
	Publishing  amqp.Publishing
}

// Consumer receives a queue's messages.
type Consumer struct {
	s        *Space
	q        *queue
	prefetch int
	deliver  func(Delivery)
	// Guarded by Space.mu.
	unacked map[uint64]*item
	gone    bool // cancelled, or the queue was deleted
}

// item is a message's place in one queue.
type item struct {
	msg         *message
	n           uint64 // order in the queue, kept when it comes back
	at          time.Time
	redelivered bool
}

// queue is guarded by its Space's mu.
type queue struct {
	s        *Space
	name     string
	ttl      time.Duration
	maxBytes int64
	expires  time.Duration // deleted after this long without a consumer
	single   bool          // one active consumer at a time

	ready       fifo
	readyBytes  int64
	next        uint64
	consumers   []*Consumer // in the order they came
	active      *Consumer   // with single
	turn        int         // round robin without it
	unusedSince time.Time
}

func (q *queue) push(m *message, now time.Time, fx *effects) {
	q.next++
	q.ready.push(&item{msg: m, n: q.next, at: now})
	q.readyBytes += int64(len(m.pub.Body))
	q.dispatch(now, fx)
	for q.readyBytes > q.maxBytes && q.ready.len() > 0 {
		q.dropHead(fx)
	}
}

// dispatch hands waiting messages to consumers with room.
func (q *queue) dispatch(now time.Time, fx *effects) {
	if q.s.closed {
		return
	}
	for q.ready.len() > 0 {
		if q.expired(q.ready.head(), now) {
			q.done(q.take(), fx)
			continue
		}
		c := q.pick()
		if c == nil {
			return
		}
		it := q.take()
		c.unacked[it.n] = it
		q.s.inflight++
		c.deliver(Delivery{Tag: it.n, RoutingKey: it.msg.key, Redelivered: it.redelivered, Publishing: it.msg.pub})
	}
}

// pick returns the consumer for the next message, or nil.
func (q *queue) pick() *Consumer {
	if q.single {
		if q.active == nil && len(q.consumers) > 0 {
			q.active = q.consumers[0]
		}
		if c := q.active; c != nil && len(c.unacked) < c.prefetch {
			return c
		}
		return nil
	}
	for i := range q.consumers {
		j := (q.turn + i) % len(q.consumers)
		if c := q.consumers[j]; len(c.unacked) < c.prefetch {
			q.turn = j + 1
			return c
		}
	}
	return nil
}

// take removes the oldest waiting message.
func (q *queue) take() *item {
	it := q.ready.pop()
	q.readyBytes -= int64(len(it.msg.pub.Body))
	return it
}

// done ends this queue's part in the message. With the last queue's, the
// message is confirmed and its memory given back.
func (q *queue) done(it *item, fx *effects) {
	m := it.msg
	if m.refs--; m.refs > 0 {
		return
	}
	q.s.b.bytes.Add(-int64(len(m.pub.Body)))
	if fx != nil && m.confirmed != nil {
		fx.confirms = append(fx.confirms, m.confirmed)
	}
}

func (q *queue) expired(it *item, now time.Time) bool { return q.ttl > 0 && now.Sub(it.at) > q.ttl }

// expireReady removes expired messages from the front. Messages that came
// back keep their first time, so the front is always the oldest.
func (q *queue) expireReady(now time.Time, fx *effects) {
	for q.ready.len() > 0 && q.expired(q.ready.head(), now) {
		q.done(q.take(), fx)
	}
}

// dropHead drops the oldest waiting message for space and returns its size.
func (q *queue) dropHead(fx *effects) int {
	it := q.take()
	q.done(it, fx)
	q.s.dropped++
	return len(it.msg.pub.Body)
}

// purge empties the queue. With a nil fx nothing is confirmed (Close). What
// consumers still hold is forgotten: their acknowledgements do nothing.
func (q *queue) purge(fx *effects) {
	for q.ready.len() > 0 {
		q.done(q.take(), fx)
	}
	for _, c := range q.consumers {
		q.s.settled(len(c.unacked))
		for _, it := range c.unacked {
			q.done(it, fx)
		}
		clear(c.unacked)
	}
}

// settled counts n deliveries as over.
func (s *Space) settled(n int) {
	s.inflight -= n
	if s.inflight == 0 && s.idle != nil {
		close(s.idle)
		s.idle = nil
	}
}

// Consume starts a consumer that holds at most prefetch unacknowledged
// messages. deliver is called in the queue's order; it must neither block
// nor call the broker.
func (s *Space) Consume(name string, prefetch int, deliver func(Delivery)) (*Consumer, error) {
	var fx effects
	defer fx.run()
	s.mu.Lock()
	defer s.mu.Unlock()
	q := s.queues[name]
	if q == nil {
		return nil, ErrNoQueue
	}
	c := &Consumer{s: s, q: q, prefetch: max(prefetch, 1), deliver: deliver, unacked: map[uint64]*item{}}
	q.consumers = append(q.consumers, c)
	q.dispatch(time.Now(), &fx)
	return c, nil
}

// Ack says the messages are handled. Unknown tags do nothing.
func (c *Consumer) Ack(tags ...uint64) {
	var fx effects
	n := 0
	c.s.mu.Lock()
	for _, t := range tags {
		if it := c.unacked[t]; it != nil {
			delete(c.unacked, t)
			c.q.done(it, &fx)
			n++
		}
	}
	if n > 0 {
		c.q.dispatch(time.Now(), &fx)
	}
	c.s.mu.Unlock()
	if n == 0 {
		return
	}
	// Counted as over only once confirmed: after Close the shard's
	// confirmed sequence is read and saved.
	fx.run()
	c.s.mu.Lock()
	c.s.settled(n)
	c.s.mu.Unlock()
}

// Cancel ends the consumer. What it did not acknowledge goes back to the
// front of the queue, in order, for the next consumer.
func (c *Consumer) Cancel() {
	var fx effects
	defer fx.run()
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	if c.gone {
		return
	}
	c.gone = true
	q := c.q
	q.consumers = slices.DeleteFunc(q.consumers, func(x *Consumer) bool { return x == c })
	if q.active == c {
		q.active = nil
	}
	if len(q.consumers) == 0 {
		q.unusedSince = time.Now()
	}
	back := make([]*item, 0, len(c.unacked))
	for _, it := range c.unacked {
		it.redelivered = true
		q.readyBytes += int64(len(it.msg.pub.Body))
		back = append(back, it)
	}
	clear(c.unacked)
	q.ready.putBack(back)
	q.dispatch(time.Now(), &fx)
	c.s.settled(len(back))
}

// fifo is a queue's waiting messages, oldest first.
type fifo struct {
	items []*item
	start int
}

func (f *fifo) len() int     { return len(f.items) - f.start }
func (f *fifo) head() *item  { return f.items[f.start] }
func (f *fifo) push(x *item) { f.items = append(f.items, x) }

func (f *fifo) pop() *item {
	x := f.items[f.start]
	f.items[f.start] = nil
	f.start++
	switch {
	case f.start == len(f.items):
		if cap(f.items) > 64 {
			f.items = nil // an idle bot keeps no large buffer
		} else {
			f.items = f.items[:0]
		}
		f.start = 0
	case f.start > 64 && f.start*2 > len(f.items):
		n := copy(f.items, f.items[f.start:])
		clear(f.items[n:])
		f.items, f.start = f.items[:n], 0
	}
	return x
}

// putBack returns messages to their places by number. Without a single
// consumer, later ones may still be waiting before and after them.
func (f *fifo) putBack(back []*item) {
	if len(back) == 0 {
		return
	}
	all := append(back, f.items[f.start:]...)
	slices.SortFunc(all, func(a, b *item) int {
		if a.n < b.n {
			return -1
		}
		return 1
	})
	f.items, f.start = all, 0
}
