// Package gateway runs the Discord side of dgw: one session per shard,
// publishing every event to RabbitMQ.
package gateway

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/discord"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/shard"
)

// Config configures the gateway.
type Config struct {
	Token string
	// APIURL is Discord's REST base. Default discord.DefaultAPIURL.
	APIURL    string
	AMQPURL   string
	Namespace string
	// Intents for every shard. Fixed for now; registrations set them later.
	Intents uint64
	// Shards overrides the shard count Discord recommends.
	Shards int
	// IdentifyInterval is the time between logins in one bucket. Default 5s.
	IdentifyInterval time.Duration
	// ShutdownTimeout bounds the wait for confirms on shutdown. Default 10s.
	ShutdownTimeout time.Duration
	// Session lets tests adjust each session's config.
	Session func(*session.Config)
	Logger  *slog.Logger
}

// Run starts every shard and returns when ctx is done (nil) or a shard is
// refused by Discord (its error).
func Run(ctx context.Context, cfg Config) error {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Namespace == "" {
		cfg.Namespace = "dgw"
	}
	if cfg.IdentifyInterval <= 0 {
		cfg.IdentifyInterval = 5 * time.Second
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 10 * time.Second
	}
	log := cfg.Logger

	api := &discord.Client{BaseURL: cfg.APIURL, Token: cfg.Token}
	gb, err := api.GatewayBot(ctx)
	if err != nil {
		return fmt.Errorf("GET /gateway/bot: %w", err)
	}
	count := gb.Shards
	if cfg.Shards > 0 {
		count = cfg.Shards
	}
	if count < 1 {
		count = 1
	}
	log.Info("starting gateway", "shards", count, "max_concurrency", gb.SessionStartLimit.MaxConcurrency,
		"logins_remaining", gb.SessionStartLimit.Remaining, "logins_total", gb.SessionStartLimit.Total)

	names := broker.Names{Namespace: cfg.Namespace}
	pub := broker.NewPublisher(broker.PublisherConfig{URL: cfg.AMQPURL, Names: names, Logger: log})
	limiter := NewIdentifyLimiter(gb.SessionStartLimit.MaxConcurrency, cfg.IdentifyInterval)
	epoch := shard.InitialEpoch()

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	errs := make(chan error, count)
	var wg sync.WaitGroup
	for id := 0; id < count; id++ {
		sh := shard.New(shard.Config{
			ID: id, Count: count, Token: cfg.Token, GatewayURL: gb.URL, Intents: cfg.Intents,
			Names: names, Publisher: pub, WaitIdentify: limiter.Wait, Epoch: epoch,
			Session: cfg.Session, Logger: log,
		})
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := sh.Run(runCtx); err != nil {
				errs <- err
				cancel()
			}
		}()
	}
	wg.Wait()

	closeCtx, closeCancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer closeCancel()
	if err := pub.Close(closeCtx); err != nil {
		log.Warn("shutdown", "err", err)
	}
	select {
	case err := <-errs:
		var ce *session.CloseError
		if errors.As(err, &ce) {
			return fmt.Errorf("discord refused a session: %w", err)
		}
		return err
	default:
		return nil
	}
}
