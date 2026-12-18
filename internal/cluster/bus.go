// Package cluster connects the processes of a dgw cluster: the active
// control process, the gateway workers and the rest processes. PostgreSQL
// holds who runs what (leases, assignments); this package carries the
// calls between them over RabbitMQ.
package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/session"
)

// Names of the cluster's exchange and queues, in AMQP_URL's vhost (only
// dgw's own login reaches it). See spec/amqp.json "cluster".
func Exchange(ns string) string { return ns + ".cluster" }

// Queue is the queue of process id (exclusive: gone with the process).
func Queue(ns, id string) string { return ns + ".cluster." + id }

// ControlKey is the routing key the active control process serves.
const ControlKey = "control"

// ErrNotConnected: the bus has no connection to RabbitMQ right now.
var ErrNotConnected = errors.New("cluster: not connected to RabbitMQ")

// ErrNoServer: no process serves the key called (RabbitMQ returned the
// call as unroutable).
var ErrNoServer = errors.New("cluster: no process serves this key")

// RemoteError is an error returned by the called process.
type RemoteError struct {
	Message string `json:"message"`
	// CloseCode, if set, was a Discord close code (a *session.CloseError).
	CloseCode int `json:"closeCode,omitempty"`
}

func (e *RemoteError) Error() string { return e.Message }

// Unwrap gives the *session.CloseError the remote error stood for.
func (e *RemoteError) Unwrap() error {
	if e.CloseCode == 0 {
		return nil
	}
	return &session.CloseError{Code: e.CloseCode, Reason: e.Message}
}

// Handler answers a call (or a notification, whose answer is dropped).
type Handler func(ctx context.Context, typ string, body json.RawMessage) (any, error)

// BusConfig configures a Bus.
type BusConfig struct {
	URL       string // AMQP_URL
	Namespace string
	// ID names the process; its queue is Queue(Namespace, ID).
	ID      string
	Handler Handler
	Logger  *slog.Logger
}

// Bus is one process's connection to the cluster. It reconnects on its
// own; calls made while it is down fail with ErrNotConnected.
type Bus struct {
	cfg BusConfig
	log *slog.Logger

	mu        sync.Mutex
	ch        *amqp.Channel            // requests are published here (direct reply-to)
	serve     map[string]*amqp.Channel // keys served besides ID; nil until started
	conn      *amqp.Connection
	pending   map[string]chan reply
	next      atomic.Uint64
	ready     chan struct{} // closed once connected the first time
	readyOne  sync.Once
	connected atomic.Bool
}

type reply struct {
	body []byte
	err  error
}

type envelope struct {
	OK    json.RawMessage `json:"ok,omitempty"`
	Error *RemoteError    `json:"error,omitempty"`
}

// NewBus returns a bus; call Run.
func NewBus(cfg BusConfig) *Bus {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Bus{cfg: cfg, log: cfg.Logger, serve: map[string]*amqp.Channel{}, pending: map[string]chan reply{},
		ready: make(chan struct{})}
}

// Ready is closed once the bus has connected.
func (b *Bus) Ready() <-chan struct{} { return b.ready }

// Connected reports whether the bus is connected now.
func (b *Bus) Connected() bool { return b.connected.Load() }

// Run keeps the bus connected until ctx ends.
func (b *Bus) Run(ctx context.Context) {
	failures := 0
	for {
		healthy, err := b.session(ctx)
		b.connected.Store(false)
		b.failPending(ErrNotConnected)
		if ctx.Err() != nil {
			return
		}
		if healthy {
			failures = 0
		}
		failures++
		wait := min(10*time.Second, 200*time.Millisecond<<min(failures-1, 16))
		wait = wait/2 + rand.N(wait/2+1)
		b.log.Warn("cluster bus disconnected from RabbitMQ; retrying", "in", wait.Round(time.Millisecond), "err", err)
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return
		}
	}
}

func (b *Bus) failPending(err error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for id, c := range b.pending {
		c <- reply{err: err}
		delete(b.pending, id)
	}
}

func (b *Bus) session(ctx context.Context) (bool, error) {
	conn, err := amqp.DialConfig(b.cfg.URL, amqp.Config{Properties: amqp.Table{"connection_name": "dgw cluster " + b.cfg.ID}})
	if err != nil {
		return false, err
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return false, err
	}
	ex := Exchange(b.cfg.Namespace)
	if err := ch.ExchangeDeclare(ex, amqp.ExchangeDirect, true, false, false, false, nil); err != nil {
		return false, err
	}
	q := Queue(b.cfg.Namespace, b.cfg.ID)
	if _, err := ch.QueueDeclare(q, false, true, true, false, nil); err != nil {
		return false, err
	}
	if err := ch.QueueBind(q, b.cfg.ID, ex, false, nil); err != nil {
		return false, err
	}
	in, err := ch.Consume(q, "", true, true, false, false, nil)
	if err != nil {
		return false, err
	}
	replies, err := ch.Consume("amq.rabbitmq.reply-to", "", true, false, false, false, nil)
	if err != nil {
		return false, err
	}
	returns := ch.NotifyReturn(make(chan amqp.Return, 16))
	b.mu.Lock()
	b.ch, b.conn = ch, conn
	for k := range b.serve {
		if b.serve[k], err = b.startServing(ctx, conn, k); err != nil {
			b.mu.Unlock()
			return false, err
		}
	}
	b.mu.Unlock()
	defer func() {
		b.mu.Lock()
		b.ch, b.conn = nil, nil
		for k := range b.serve {
			b.serve[k] = nil
		}
		b.mu.Unlock()
	}()
	b.connected.Store(true)
	b.readyOne.Do(func() { close(b.ready) })
	closed := conn.NotifyClose(make(chan *amqp.Error, 1))
	for {
		var d amqp.Delivery
		var ok bool
		select {
		case <-ctx.Done():
			return true, nil
		case e := <-closed:
			if e == nil {
				return true, errors.New("connection closed")
			}
			return true, e
		case d, ok = <-in:
		case r := <-returns:
			b.mu.Lock()
			c := b.pending[r.CorrelationId]
			delete(b.pending, r.CorrelationId)
			b.mu.Unlock()
			if c != nil {
				c <- reply{err: fmt.Errorf("%w: %s", ErrNoServer, r.RoutingKey)}
			}
			continue
		case r, rok := <-replies:
			if !rok {
				return true, errors.New("reply channel closed")
			}
			b.mu.Lock()
			c := b.pending[r.CorrelationId]
			delete(b.pending, r.CorrelationId)
			b.mu.Unlock()
			if c != nil {
				c <- reply{body: r.Body}
			}
			continue
		}
		if !ok {
			return true, errors.New("request channel closed")
		}
		b.dispatch(ctx, d)
	}
}

// Serve makes this process serve key too (the active control process
// serves ControlKey), until StopServing. Its queue is exclusive: while
// another process serves key, Serve fails.
func (b *Bus) Serve(ctx context.Context, key string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ch, ok := b.serve[key]; ok && ch != nil {
		return nil
	}
	if b.conn == nil {
		return ErrNotConnected
	}
	ch, err := b.startServing(ctx, b.conn, key)
	if err != nil {
		return err
	}
	b.serve[key] = ch
	return nil
}

// StopServing stops serving key; calls to it fail with ErrNoServer until
// another process serves it.
func (b *Bus) StopServing(key string) {
	b.mu.Lock()
	ch := b.serve[key]
	delete(b.serve, key)
	b.mu.Unlock()
	if ch != nil {
		_, _ = ch.QueueDelete(Queue(b.cfg.Namespace, key), false, false, false)
		_ = ch.Close()
	}
}

// startServing consumes key's queue on a channel of its own. Called with
// b.mu held.
func (b *Bus) startServing(ctx context.Context, conn *amqp.Connection, key string) (*amqp.Channel, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, err
	}
	q := Queue(b.cfg.Namespace, key)
	if _, err := ch.QueueDeclare(q, false, true, true, false, nil); err != nil {
		return nil, fmt.Errorf("serve %s: %w", key, err)
	}
	if err := ch.QueueBind(q, key, Exchange(b.cfg.Namespace), false, nil); err != nil {
		return nil, err
	}
	in, err := ch.Consume(q, "", true, true, false, false, nil)
	if err != nil {
		return nil, err
	}
	go func() {
		for d := range in {
			b.dispatch(ctx, d)
		}
	}()
	return ch, nil
}

// dispatch runs calls concurrently (some wait long, like a login permit)
// and notifications in order, as they came (member chunks must).
func (b *Bus) dispatch(ctx context.Context, d amqp.Delivery) {
	if d.ReplyTo == "" {
		b.handle(ctx, d)
		return
	}
	go b.handle(ctx, d)
}

func (b *Bus) handle(ctx context.Context, d amqp.Delivery) {
	resp, err := b.cfg.Handler(ctx, d.Type, d.Body)
	if d.ReplyTo == "" {
		if err != nil {
			b.log.Warn("cluster notification failed", "type", d.Type, "err", err)
		}
		return
	}
	var env envelope
	if err != nil {
		env.Error = &RemoteError{Message: err.Error()}
		var ce *session.CloseError
		if errors.As(err, &ce) {
			env.Error.CloseCode = ce.Code
		}
	} else if env.OK, err = json.Marshal(resp); err != nil {
		env.OK, env.Error = nil, &RemoteError{Message: err.Error()}
	}
	body, _ := json.Marshal(env)
	b.mu.Lock()
	ch := b.ch
	b.mu.Unlock()
	if ch == nil {
		return // the caller times out
	}
	_ = ch.PublishWithContext(ctx, "", d.ReplyTo, false, false, amqp.Publishing{
		ContentType: "application/json", CorrelationId: d.CorrelationId, Body: body})
}

// Call sends typ with req to the process serving key (a process ID, or
// ControlKey) and decodes the answer into resp (nil: dropped). It fails
// when ctx ends first: give it a deadline.
func (b *Bus) Call(ctx context.Context, key, typ string, req, resp any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return err
	}
	id := b.cfg.ID + "-" + strconv.FormatUint(b.next.Add(1), 10)
	c := make(chan reply, 1)
	b.mu.Lock()
	ch := b.ch
	if ch != nil {
		b.pending[id] = c
	}
	b.mu.Unlock()
	if ch == nil {
		return ErrNotConnected
	}
	defer func() {
		b.mu.Lock()
		delete(b.pending, id)
		b.mu.Unlock()
	}()
	err = ch.PublishWithContext(ctx, Exchange(b.cfg.Namespace), key, true, false, amqp.Publishing{
		ContentType: "application/json", Type: typ, CorrelationId: id, ReplyTo: "amq.rabbitmq.reply-to",
		Expiration: "30000", Body: body})
	if err != nil {
		return fmt.Errorf("cluster: %s to %s: %w", typ, key, err)
	}
	select {
	case r := <-c:
		if r.err != nil {
			return r.err
		}
		var env envelope
		if err := json.Unmarshal(r.body, &env); err != nil {
			return fmt.Errorf("cluster: %s to %s: bad reply: %w", typ, key, err)
		}
		if env.Error != nil {
			return env.Error
		}
		if resp != nil {
			return json.Unmarshal(env.OK, resp)
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("cluster: %s to %s: %w", typ, key, ctx.Err())
	}
}

// Notify sends typ with msg to the process serving key, without waiting
// for it. It is lost if nobody serves key.
func (b *Bus) Notify(ctx context.Context, key, typ string, msg any) error {
	body, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	b.mu.Lock()
	ch := b.ch
	b.mu.Unlock()
	if ch == nil {
		return ErrNotConnected
	}
	return ch.PublishWithContext(ctx, Exchange(b.cfg.Namespace), key, false, false, amqp.Publishing{
		ContentType: "application/json", Type: typ, Expiration: "30000", Body: body})
}
