package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Message is one message to publish.
type Message struct {
	Exchange   string
	RoutingKey string
	Publishing amqp.Publishing
	// Confirmed, if set, is called once RabbitMQ has confirmed the message.
	// Calls happen on one goroutine and must not block. They come in publish
	// order, except that a message RabbitMQ refuses (nack) is published
	// again and confirmed later than the ones after it.
	Confirmed func()
}

// PublisherConfig configures a Publisher.
type PublisherConfig struct {
	// URL is the AMQP URL, such as amqp://guest:guest@localhost:5672/.
	URL   string
	Names Names
	// MaxPendingBytes bounds the bodies waiting to be confirmed. Publish
	// blocks above it. Default 64 MB.
	MaxPendingBytes int
	// ConnectionName is shown in the RabbitMQ management UI. Default "dgw".
	ConnectionName string
	// MinBackoff and MaxBackoff bound the wait between connection attempts.
	// Defaults 500ms and 30s.
	MinBackoff, MaxBackoff time.Duration
	Logger                 *slog.Logger
}

// Publisher publishes with publisher confirms over one connection that it
// re-opens when it breaks. Messages not confirmed when a connection breaks
// are published again on the next one, in order, so delivery is at least
// once.
type Publisher struct {
	cfg PublisherConfig
	log *slog.Logger

	mu   sync.Mutex
	cond *sync.Cond
	// outbox waits to be published; unconfirmed is published on the
	// current channel and waits for a confirm, in delivery-tag order.
	outbox       []*pending
	unconfirmed  []*pending
	pendingBytes int
	closing      bool
	broken       bool // current connection broke; publisher loop must reconnect

	connected atomic.Bool
	done      chan struct{}
	stop      chan struct{}
	stopOnce  sync.Once
}

type pending struct {
	msg  Message
	tag  uint64
	size int
}

// ErrClosed is returned by Publish after Close.
var ErrClosed = errors.New("broker: publisher closed")

// NewPublisher starts a publisher. It connects in the background.
func NewPublisher(cfg PublisherConfig) *Publisher {
	if cfg.MaxPendingBytes <= 0 {
		cfg.MaxPendingBytes = 64 << 20
	}
	if cfg.ConnectionName == "" {
		cfg.ConnectionName = "dgw"
	}
	if cfg.MinBackoff <= 0 {
		cfg.MinBackoff = 500 * time.Millisecond
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 30 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	p := &Publisher{cfg: cfg, log: cfg.Logger.With("component", "publisher"), done: make(chan struct{}), stop: make(chan struct{})}
	p.cond = sync.NewCond(&p.mu)
	go p.run()
	return p
}

// Connected reports whether the publisher has a working channel.
func (p *Publisher) Connected() bool { return p.connected.Load() }

// PendingBytes returns the size of the bodies not yet confirmed.
func (p *Publisher) PendingBytes() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pendingBytes
}

// Publish queues a message. It blocks while MaxPendingBytes are waiting for
// confirms, until ctx is done. A message larger than the limit is accepted
// when nothing else is pending.
func (p *Publisher) Publish(ctx context.Context, m Message) error {
	size := len(m.Publishing.Body)
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pendingBytes > 0 && p.pendingBytes+size > p.cfg.MaxPendingBytes {
		stopWake := p.wakeOnDone(ctx)
		for !p.closing && ctx.Err() == nil && p.pendingBytes > 0 && p.pendingBytes+size > p.cfg.MaxPendingBytes {
			p.cond.Wait()
		}
		stopWake()
	}
	if p.closing {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	p.outbox = append(p.outbox, &pending{msg: m, size: size})
	p.pendingBytes += size
	p.cond.Broadcast()
	return nil
}

// wakeOnDone broadcasts on the condition when ctx is done. Call the returned
// function when no longer waiting. p.mu must be held.
func (p *Publisher) wakeOnDone(ctx context.Context) func() {
	if ctx.Done() == nil {
		return func() {}
	}
	quit := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			p.mu.Lock()
			p.cond.Broadcast()
			p.mu.Unlock()
		case <-quit:
		}
	}()
	return func() { close(quit) }
}

// Close stops accepting messages, waits until everything pending is
// confirmed or ctx is done, then closes the connection. It returns an error
// if messages were left unconfirmed.
func (p *Publisher) Close(ctx context.Context) error {
	p.mu.Lock()
	p.closing = true
	p.cond.Broadcast()
	stopWake := p.wakeOnDone(ctx)
	for p.pendingBytes > 0 || len(p.outbox)+len(p.unconfirmed) > 0 {
		if ctx.Err() != nil {
			break
		}
		p.cond.Wait()
	}
	stopWake()
	left := len(p.outbox) + len(p.unconfirmed)
	p.mu.Unlock()

	p.stopOnce.Do(func() { close(p.stop) })
	p.mu.Lock()
	p.cond.Broadcast()
	p.mu.Unlock()
	<-p.done
	if left > 0 {
		return fmt.Errorf("broker: %d messages not confirmed at close", left)
	}
	return nil
}

func (p *Publisher) stopped() bool {
	select {
	case <-p.stop:
		return true
	default:
		return false
	}
}

func (p *Publisher) run() {
	defer close(p.done)
	failures := 0
	for !p.stopped() {
		err := p.session()
		p.connected.Store(false)
		if p.stopped() {
			return
		}
		if err == nil {
			failures = 0
			continue
		}
		failures++
		wait := backoff(p.cfg.MinBackoff, p.cfg.MaxBackoff, failures)
		p.log.Warn("RabbitMQ connection lost; reconnecting", "err", err, "in", wait.Round(time.Millisecond),
			"pending_bytes", p.PendingBytes())
		select {
		case <-time.After(wait):
		case <-p.stop:
			return
		}
	}
}

func backoff(minD, maxD time.Duration, failures int) time.Duration {
	d := minD << min(failures-1, 16)
	if d > maxD || d <= 0 {
		d = maxD
	}
	return d/2 + rand.N(d/2+1)
}

// session runs one connection. It returns when the connection breaks or the
// publisher stops.
func (p *Publisher) session() error {
	conn, err := amqp.DialConfig(p.cfg.URL, amqp.Config{
		Heartbeat:  10 * time.Second,
		Properties: amqp.Table{"connection_name": p.cfg.ConnectionName},
	})
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return fmt.Errorf("channel: %w", err)
	}
	if err := DeclareExchanges(ch, p.cfg.Names, BotExchanges(p.cfg.Names)...); err != nil {
		return err
	}
	if err := ch.Confirm(false); err != nil {
		return fmt.Errorf("confirm mode: %w", err)
	}
	confirms := ch.NotifyPublish(make(chan amqp.Confirmation, 8192))
	connClosed := conn.NotifyClose(make(chan *amqp.Error, 1))
	chClosed := ch.NotifyClose(make(chan *amqp.Error, 1))

	p.mu.Lock()
	// Anything unconfirmed on the previous channel goes out again first.
	p.outbox = append(p.unconfirmed, p.outbox...)
	p.unconfirmed = nil
	p.broken = false
	p.mu.Unlock()
	p.connected.Store(true)
	p.log.Info("connected to RabbitMQ")

	var reason atomic.Pointer[amqp.Error]
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		var e *amqp.Error
		select {
		case e = <-connClosed:
		case e = <-chClosed:
		case <-p.stop:
		}
		if e != nil {
			reason.Store(e)
		}
		p.mu.Lock()
		p.broken = true
		p.cond.Broadcast()
		p.mu.Unlock()
	}()
	confirmsDone := make(chan struct{})
	go func() {
		defer close(confirmsDone)
		p.confirmLoop(confirms)
	}()

	for {
		p.mu.Lock()
		for len(p.outbox) == 0 && !p.broken {
			p.cond.Wait()
		}
		if p.broken {
			p.mu.Unlock()
			break
		}
		it := p.outbox[0]
		p.outbox[0] = nil
		p.outbox = p.outbox[1:]
		it.tag = ch.GetNextPublishSeqNo()
		p.unconfirmed = append(p.unconfirmed, it)
		p.mu.Unlock()

		err := ch.PublishWithContext(context.Background(), it.msg.Exchange, it.msg.RoutingKey, false, false, it.msg.Publishing)
		if err != nil {
			// The item stays in unconfirmed and is published again.
			p.mu.Lock()
			p.broken = true
			p.mu.Unlock()
			break
		}
	}

	conn.Close()
	<-watchDone
	<-confirmsDone
	if p.stopped() {
		return nil
	}
	if e := reason.Load(); e != nil {
		return e
	}
	return errors.New("connection closed")
}

// confirmLoop matches confirms to unconfirmed messages until the channel
// closes. Acked messages are done; nacked ones are published again first.
func (p *Publisher) confirmLoop(confirms <-chan amqp.Confirmation) {
	for c := range confirms {
		p.mu.Lock()
		if len(p.unconfirmed) == 0 || p.unconfirmed[0].tag != c.DeliveryTag {
			// Confirms arrive in tag order; anything else is a bug.
			p.log.Error("unexpected publisher confirm", "tag", c.DeliveryTag)
			p.mu.Unlock()
			continue
		}
		it := p.unconfirmed[0]
		p.unconfirmed[0] = nil
		p.unconfirmed = p.unconfirmed[1:]
		if !c.Ack {
			p.log.Warn("RabbitMQ refused a message; publishing it again", "routing_key", it.msg.RoutingKey)
			p.outbox = append([]*pending{it}, p.outbox...)
			p.cond.Broadcast()
			p.mu.Unlock()
			continue
		}
		p.pendingBytes -= it.size
		p.cond.Broadcast()
		p.mu.Unlock()
		if it.msg.Confirmed != nil {
			it.msg.Confirmed()
		}
	}
}

// Exchange is an exchange dgw declares.
type Exchange struct{ Name, Kind string }

// BotExchanges are the exchanges in a bot's vhost: events and status.
func BotExchanges(n Names) []Exchange {
	return []Exchange{{n.Events(), amqp.ExchangeTopic}, {n.Status(), amqp.ExchangeTopic}}
}

// ControlExchange is the exchange instances send requests to.
func ControlExchange(n Names) Exchange { return Exchange{n.Control(), amqp.ExchangeDirect} }

// DeclareExchanges declares the exchanges given, or with none every
// exchange of n (the bot's and control).
func DeclareExchanges(ch *amqp.Channel, n Names, exs ...Exchange) error {
	if len(exs) == 0 {
		exs = append(BotExchanges(n), ControlExchange(n))
	}
	for _, ex := range exs {
		if err := ch.ExchangeDeclare(ex.Name, ex.Kind, true, false, false, false, nil); err != nil {
			return fmt.Errorf("declare exchange %s: %w", ex.Name, err)
		}
	}
	return nil
}
