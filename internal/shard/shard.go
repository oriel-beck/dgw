// Package shard connects one Gateway session to the broker: each event
// becomes an AMQP message with its routing key and properties.
package shard

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/session"
)

// ProtocolVersion is the x-dgw-v header.
const ProtocolVersion = 1

// Publisher is the part of broker.Publisher a shard uses.
type Publisher interface {
	Publish(ctx context.Context, m broker.Message) error
}

// Config configures a Shard.
type Config struct {
	ID, Count  int
	Token      string
	GatewayURL string
	Intents    uint64
	Names      broker.Names
	Publisher  Publisher
	// WaitIdentify grants logins (see session.Config).
	WaitIdentify func(ctx context.Context, shardID int) error
	// Epoch is the position epoch to start from. Each new login moves to a
	// higher epoch, so positions keep growing across sessions.
	Epoch int64
	// Session lets tests adjust the session config.
	Session func(*session.Config)
	Logger  *slog.Logger
}

// Shard runs one session and publishes its events.
type Shard struct {
	cfg   Config
	log   *slog.Logger
	sess  *session.Session
	label string // x-dgw-shard
	// epoch is only touched by the handler goroutine, except for reads.
	epoch atomic.Int64
	// first is true until the first READY of this process; the first login
	// keeps cfg.Epoch.
	first bool
	// pubCtx is cancelled when Run has given up on publishing.
	pubCtx    context.Context
	pubCancel context.CancelFunc
}

// New creates a shard.
func New(cfg Config) *Shard {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Count <= 0 {
		cfg.Count = 1
	}
	sh := &Shard{
		cfg:   cfg,
		log:   cfg.Logger.With("shard", cfg.ID),
		label: fmt.Sprintf("%d/%d", cfg.ID, cfg.Count),
		first: true,
	}
	sh.epoch.Store(cfg.Epoch)
	sh.pubCtx, sh.pubCancel = context.WithCancel(context.Background())
	scfg := session.Config{
		Token:        cfg.Token,
		GatewayURL:   cfg.GatewayURL,
		ShardID:      cfg.ID,
		ShardCount:   cfg.Count,
		Intents:      cfg.Intents,
		WaitIdentify: cfg.WaitIdentify,
		Handler:      sh.handle,
		Logger:       cfg.Logger,
	}
	if cfg.Session != nil {
		cfg.Session(&scfg)
	}
	sh.sess = session.New(scfg)
	return sh
}

// Run runs the session until ctx is done or Discord refuses it.
func (sh *Shard) Run(ctx context.Context) error {
	defer sh.pubCancel()
	return sh.sess.Run(ctx)
}

// Epoch returns the current position epoch.
func (sh *Shard) Epoch() int64 { return sh.epoch.Load() }

// handle runs on the session's delivery goroutine, in event order.
func (sh *Shard) handle(ev session.Event) {
	switch ev.Name {
	case "READY":
		// A new session: later positions must sort after everything the
		// previous session published. Done here, in event order, so events
		// of the old session still queued keep the old epoch.
		if sh.first {
			sh.first = false
		} else {
			sh.epoch.Add(1)
		}
		return
	case "RESUMED":
		return
	}
	msg := sh.message(ev)
	if err := sh.cfg.Publisher.Publish(sh.pubCtx, msg); err != nil {
		sh.log.Error("event not published", "event", ev.Name, "seq", ev.Seq, "err", err)
	}
}

// message builds the AMQP message for an event. The body is the "d" value
// byte for byte; everything else travels in properties.
func (sh *Shard) message(ev session.Event) broker.Message {
	r := broker.RouteEvent(ev.Name, ev.GuildID, ev.ChannelID, ev.ID)
	return broker.Message{
		Exchange:   sh.cfg.Names.Events(),
		RoutingKey: broker.RoutingKey(ev.Name, r),
		Publishing: amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			MessageId:    ev.SessionID + ":" + strconv.FormatInt(ev.Seq, 10),
			Type:         ev.Name,
			Timestamp:    ev.ReceivedAt,
			Headers: amqp.Table{
				"x-dgw-v":     int32(ProtocolVersion),
				"x-dgw-shard": sh.label,
				"x-dgw-pos":   strconv.FormatInt(sh.epoch.Load(), 10) + "-" + strconv.FormatInt(ev.Seq, 10),
				// AMQP timestamps hold whole seconds only.
				"x-dgw-received-ms": ev.ReceivedAt.UnixMilli(),
			},
			Body: ev.Data,
		},
	}
}

// InitialEpoch returns an epoch for a process with no saved state: the
// current time in milliseconds, so it is higher than any epoch an earlier
// run of the same deployment used.
func InitialEpoch() int64 { return time.Now().UnixMilli() }
