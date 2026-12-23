package membroker

import (
	"context"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
)

// Channel returns the space's side of broker.Channel, with which dgw's
// control server declares services as it does in RabbitMQ.
func (s *Space) Channel() broker.Channel { return channel{s} }

type channel struct{ s *Space }

var _ broker.Channel = channel{}

func (c channel) IsClosed() bool { return false }

func (c channel) ExchangeDeclare(name, kind string, _, _, _, _ bool, _ amqp.Table) error {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	if e := c.s.exchanges[name]; e != nil {
		if e.kind != kind {
			return conflict("exchange", name)
		}
		return nil
	}
	c.s.exchanges[name] = &exchange{kind: kind, binds: map[string][]binding{}}
	return nil
}

func (c channel) ExchangeDelete(name string, _, _ bool) error {
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	delete(c.s.exchanges, name)
	c.s.dropBindings(func(b binding) bool { return b.exch == name })
	return nil
}

func (c channel) ExchangeBind(destination, key, source string, _ bool, _ amqp.Table) error {
	return c.s.bind(source, binding{key: key, exch: destination})
}

func (c channel) ExchangeUnbind(destination, key, source string, _ bool, _ amqp.Table) error {
	c.s.unbind(source, binding{key: key, exch: destination})
	return nil
}

func (c channel) QueueBind(name, key, exchange string, _ bool, _ amqp.Table) error {
	return c.s.bind(exchange, binding{key: key, q: name})
}

func (c channel) QueueUnbind(name, key, exchange string, _ amqp.Table) error {
	c.s.unbind(exchange, binding{key: key, q: name})
	return nil
}

// QueueDeclare reads the queue arguments dgw uses; x-queue-type and
// x-overflow (always drop-head) mean nothing here.
func (c channel) QueueDeclare(name string, _, _, _, _ bool, args amqp.Table) (amqp.Queue, error) {
	num := func(key string) int64 {
		n, _ := args[key].(int64)
		return n
	}
	single, _ := args["x-single-active-consumer"].(bool)
	want := queue{ttl: time.Duration(num("x-message-ttl")) * time.Millisecond,
		maxBytes: c.s.b.cfg.MaxQueueBytes, expires: time.Duration(num("x-expires")) * time.Millisecond, single: single}
	if n := num("x-max-length-bytes"); n > 0 {
		want.maxBytes = min(want.maxBytes, n)
	}
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	q := c.s.queues[name]
	switch {
	case q == nil:
		q = &queue{s: c.s, name: name, ttl: want.ttl, maxBytes: want.maxBytes, expires: want.expires, single: want.single,
			unusedSince: time.Now()}
		c.s.queues[name] = q
	case q.ttl != want.ttl || q.maxBytes != want.maxBytes || q.expires != want.expires || q.single != want.single:
		return amqp.Queue{}, conflict("queue", name)
	}
	return amqp.Queue{Name: name, Messages: q.ready.len(), Consumers: len(q.consumers)}, nil
}

func (c channel) QueueDelete(name string, _, _, _ bool) (int, error) {
	var fx effects
	defer fx.run()
	c.s.mu.Lock()
	defer c.s.mu.Unlock()
	return c.s.deleteQueue(name, &fx), nil
}

func (c channel) PublishWithContext(ctx context.Context, exchange, key string, _, _ bool, msg amqp.Publishing) error {
	return c.s.Publish(ctx, broker.Message{Exchange: exchange, RoutingKey: key, Publishing: msg})
}

func conflict(kind, name string) error {
	return &amqp.Error{Code: amqp.PreconditionFailed, Reason: fmt.Sprintf("%s %q exists with other settings", kind, name)}
}
