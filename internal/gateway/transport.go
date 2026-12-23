package gateway

import (
	"context"
	"log/slog"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/membroker"
	"github.com/oriel-beck/dgw/internal/shard"
)

// Transports (TRANSPORT): how events reach instances.
const (
	// TransportRabbitMQ publishes events to RabbitMQ.
	TransportRabbitMQ = "rabbitmq"
	// TransportGateway keeps the queues in dgw's memory and serves them,
	// and control requests, over a WebSocket (package link).
	TransportGateway = "gateway"
)

// eventBus is where a bot's shards publish: RabbitMQ, or memory.
type eventBus interface {
	// publisher is shard's; it keeps the shard's events in order.
	publisher(shard int) shard.Publisher
	Publish(ctx context.Context, m broker.Message) error
	Connected() bool
	PendingBytes() int
	// Close waits until what was published is confirmed or ctx ends.
	Close(ctx context.Context) error
}

type amqpBus struct{ *broker.Pool }

func (b amqpBus) publisher(id int) shard.Publisher { return b.For(id) }

type memBus struct{ *membroker.Space }

func (b memBus) publisher(int) shard.Publisher { return b.Space }

func newEventBus(cfg Config, bot broker.Endpoint, log *slog.Logger) eventBus {
	if cfg.Memory != nil {
		sp := cfg.Memory.Space(bot.Names.Namespace)
		sp.Open()
		return memBus{sp}
	}
	return amqpBus{broker.NewPool(broker.PublisherConfig{URL: bot.URL, Names: bot.Names,
		MaxPendingBytes: cfg.MaxPendingBytes, Logger: log})}
}
