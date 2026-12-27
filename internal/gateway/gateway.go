// Package gateway runs the Discord side of dgw: one session per shard,
// publishing every event to RabbitMQ.
package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/cache"
	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/discord"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/internal/membroker"
	"github.com/oriel-beck/dgw/internal/rest"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/shard"
	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/spec"
)

// Config configures the gateway.
type Config struct {
	Token string
	// APIURL is Discord's REST base. Default discord.DefaultAPIURL.
	APIURL    string
	AMQPURL   string
	Namespace string
	// Intents are always requested, registered or not. Registrations add
	// to them.
	Intents uint64
	// AllowedIntents limit registrations. Zero: every normal intent plus
	// the privileged ones enabled for the application, read again when
	// needed so enabling one in the Developer Portal needs no restart.
	AllowedIntents uint64
	// IntentPolicy is auto (default), approve or locked.
	IntentPolicy string
	// Shards overrides the shard count Discord recommends. It also turns
	// doubling off: the count stays what the operator set.
	Shards int
	// AutoReshard doubles the shard count when a shard holds more than
	// ReshardWarn servers (AUTO_RESHARD, on by default in the settings).
	// Without it dgw only warns.
	AutoReshard bool
	// ReshardWarn is that server count (RESHARD_AT). Default
	// DefaultReshardWarn (1800).
	ReshardWarn int
	// ReshardCheck is how often the shards' server counts and doubling
	// requests are checked. Default 1 minute.
	ReshardCheck time.Duration
	// IdentifyInterval is the time between logins in one bucket. Default 5s.
	IdentifyInterval time.Duration
	// ShutdownTimeout bounds the wait for confirms on shutdown. Default 10s.
	ShutdownTimeout time.Duration
	// Store keeps the shard sessions. Required.
	Store store.Store
	// SaveInterval is how often changed shard states are saved. Default
	// 250ms.
	SaveInterval time.Duration
	// MaxPendingBytes bounds unconfirmed events (default 64 MB) and
	// QueueBytes each shard's events waiting to be published (default
	// 8 MB). Beyond both, sessions pause with a resumable close.
	MaxPendingBytes int
	QueueBytes      int
	// Control adjusts the control server's config (queue type, service
	// TTL; tests shorten timeouts). Nil keeps the defaults.
	Control func(*control.Config)
	// Session lets tests adjust each session's config.
	Session func(*session.Config)
	// Shard lets tests adjust each shard's config.
	Shard func(*shard.Config)

	// REST proxy (see config.Config). RESTListen "" picks a free port on
	// 127.0.0.1 (tests); REST lets tests adjust the proxy config.
	RESTListen, RESTURL           string
	RESTGlobalPerSecond           int
	RESTMaxBody, RESTMaxTotalBody int64
	REST                          func(*rest.Config)
	// restSecret, in tests only, replaces the bot's generated REST secret.
	restSecret string

	// Broker returns the bot's RabbitMQ endpoint: its URL (vhost and user)
	// and names. Nil: AMQPURL and Namespace, for every bot. Control
	// requests always use AMQPURL and Namespace.
	Broker func(ctx context.Context, appID uint64) (broker.Endpoint, error)

	// Memory, if set, keeps the bot's queues in this process instead of
	// RabbitMQ (TRANSPORT=gateway). Control requests must then come from
	// the bot manager.
	Memory *membroker.Broker

	// TokenRecheck is how often a rejected bot token is checked again.
	// Default 5 minutes.
	TokenRecheck time.Duration

	// NoCache turns the guild cache off (CACHE=off). With the cache on,
	// GUILDS is always requested. The cache is saved with the sessions,
	// every SaveInterval.
	NoCache bool
	// Redis, if set, keeps the guild cache in Redis/Valkey (CACHE=redis)
	// instead of memory saved to the store. Keys are per application, so
	// bots share one client.
	Redis valkey.Client

	Logger *slog.Logger

	// Set by the bot manager (bots.go); zero when Run serves one bot on
	// its own.
	//
	// front is the shared HTTP server. stopOnRejectedToken makes Run
	// return errTokenRejected once Discord rejects the token (401 or
	// 4004) instead of waiting for it to work again. leave, once closed,
	// ends the sessions with code 1000 and makes Run return nil.
	front *front
	// starting, if set, bounds how many bots start at the same moment:
	// each needs two requests to Discord and a new connection.
	starting chan struct{}
	// ipBudget is every bot's shared invalid request budget.
	ipBudget            *rest.IPBudget
	stopOnRejectedToken bool
	leave               <-chan struct{}
	// box seals the bot's REST secret (TOKEN_KEY); the bot manager sets
	// it.
	box *joinkey.Box
	// app is the bot's application ID, known to the bot manager from the
	// join (0: Run asks Discord).
	app uint64
	// onApp is called with the application ID once it is known.
	onApp func(appID uint64)
}

// errTokenRejected: Discord rejected the bot token (stopOnRejectedToken).
var errTokenRejected = errors.New("discord rejected the bot token")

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
	if cfg.ReshardWarn <= 0 {
		cfg.ReshardWarn = DefaultReshardWarn
	}
	if cfg.ReshardCheck <= 0 {
		cfg.ReshardCheck = time.Minute
	}
	if cfg.ShutdownTimeout <= 0 {
		cfg.ShutdownTimeout = 10 * time.Second
	}
	if cfg.SaveInterval <= 0 {
		cfg.SaveInterval = 250 * time.Millisecond
	}
	if cfg.TokenRecheck <= 0 {
		cfg.TokenRecheck = 5 * time.Minute
	}
	if cfg.Store == nil {
		return errors.New("gateway: no store")
	}
	log := cfg.Logger
	if cfg.APIURL == "" {
		cfg.APIURL = discord.DefaultAPIURL
	}
	// The writer epoch marks this process's cache writes.
	started := func() {}
	if cfg.starting != nil {
		select {
		case cfg.starting <- struct{}{}:
			started = sync.OnceFunc(func() { <-cfg.starting })
		case <-ctx.Done():
			return nil
		}
		defer started()
	}
	writer, err := cfg.Store.NextEpoch(ctx)
	if err != nil {
		return fmt.Errorf("writer epoch: %w", err)
	}

	// The REST proxy first: dgw's own calls go through its limits too.
	front := cfg.front
	if front == nil {
		var err error
		if front, err = startFront(cfg.RESTListen, cfg.RESTURL, func() bool { return true }, log); err != nil {
			return err
		}
		defer front.stop(cfg.ShutdownTimeout)
	}
	bh, err := newBotHTTP(ctx, cfg, log)
	if err != nil {
		return err
	}
	defer front.add(bh)()
	proxy := bh.status.proxy
	api := &discord.Client{BaseURL: cfg.APIURL, Token: cfg.Token, HTTP: &http.Client{Transport: proxy.Transport()}}
	recheck := cfg.TokenRecheck
	if cfg.stopOnRejectedToken {
		recheck = 0
	}
	gb, err := gatewayBot(ctx, api, recheck, log)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		if rejected(err) {
			return errTokenRejected
		}
		return fmt.Errorf("GET /gateway/bot: %w", err)
	}
	// Everything the bot keeps is stored under its application ID.
	app, err := api.Application(ctx)
	if err != nil {
		return fmt.Errorf("GET /applications/@me: %w", err)
	}
	appID, err := strconv.ParseUint(app.ID, 10, 64)
	if err != nil || appID == 0 {
		return fmt.Errorf("GET /applications/@me: bad application id %q", app.ID)
	}
	st := cfg.Store.App(appID)
	log = log.With("app", app.ID)
	if cfg.onApp != nil {
		cfg.onApp(appID)
	}
	var sink cache.Sink = st
	if cfg.Redis != nil {
		sink = cache.NewRedisSink(cfg.Redis, appID, log)
	}
	var state cache.Cache = cache.NewMemory(sink, writer, log)
	if cfg.NoCache {
		state = cache.NewSelfOnly(sink, writer, log)
	} else {
		if cfg.Redis != nil {
			state = cache.NewRedis(cfg.Redis, appID, writer, log)
		}
		// The cache needs the guild events.
		cfg.Intents |= guildsIntent
	}
	if err := state.Load(ctx); err != nil {
		return fmt.Errorf("load the guild cache: %w", err)
	}
	bh.status.setApp(app.ID)
	shared, err := bh.setBot(ctx, cfg, appID, st, state, log)
	if err != nil {
		return err
	}
	budget := &loginBudget{store: st, log: log}
	budget.set(gb.SessionStartLimit)
	saved, err := st.LoadShards(ctx)
	if err != nil {
		return fmt.Errorf("load saved sessions: %w", err)
	}
	slots, stale := planLayout(gb.Shards, cfg.Shards, saved, log)
	for _, s := range stale {
		// Replaced by a split before the restart.
		if err := st.DeleteShard(ctx, s.ShardID, s.ShardCount); err != nil {
			return fmt.Errorf("delete a replaced session: %w", err)
		}
	}
	resumable := 0
	for _, s := range slots {
		if s.saved != nil {
			resumable++
		}
	}
	log.Info("starting gateway", "shards", len(slots), "saved_sessions", resumable,
		"max_concurrency", gb.SessionStartLimit.MaxConcurrency,
		"logins_remaining", gb.SessionStartLimit.Remaining, "logins_total", gb.SessionStartLimit.Total)

	names := broker.Names{Namespace: cfg.Namespace}
	bot := broker.Endpoint{URL: cfg.AMQPURL, Names: names}
	if cfg.Broker != nil {
		if bot, err = cfg.Broker(ctx, appID); err != nil {
			return fmt.Errorf("the bot's RabbitMQ endpoint: %w", err)
		}
	}
	fl := newFleet(gb.SessionStartLimit.MaxConcurrency)
	ccfg := control.Config{AMQPURL: cfg.AMQPURL, Names: names, Bot: bot, Store: st, Intents: cfg.Intents,
		Allowed: cfg.AllowedIntents, Policy: cfg.IntentPolicy, Fleet: fl, Commands: fl,
		AppIntents: func(ctx context.Context) (uint64, error) {
			app, err := api.Application(ctx)
			if err != nil {
				return 0, err
			}
			return app.PrivilegedIntents(), nil
		},
		IdentifyInterval: cfg.IdentifyInterval, RestURL: front.url, RestSecret: shared,
		Budget: func(ctx context.Context) (control.Budget, error) {
			gb, err := api.GatewayBot(ctx)
			if err != nil {
				return control.Budget{}, err
			}
			budget.set(gb.SessionStartLimit)
			l := gb.SessionStartLimit
			return control.Budget{Total: l.Total, Remaining: l.Remaining,
				ResetAfter: time.Duration(l.ResetAfter) * time.Millisecond, MaxConcurrency: l.MaxConcurrency}, nil
		},
		ShardsReady: fl.ready, Latencies: fl.latencies, Logger: log,
		Reshard: func(ctx context.Context) (control.ReshardResult, error) { return botReshard(ctx, st) }}
	if cfg.Memory != nil {
		ccfg.Memory = cfg.Memory.Space(bot.Names.Namespace).Channel()
	}
	if cfg.Control != nil {
		cfg.Control(&ccfg)
	}
	ctl, err := control.New(ctx, ccfg)
	if err != nil {
		return err
	}
	bus := newEventBus(cfg, bot, log)
	bh.status.pub.Store(&bus)
	limiter := NewIdentifyLimiter(gb.SessionStartLimit.MaxConcurrency, cfg.IdentifyInterval)
	// The previous run may have logged in just before it stopped; which
	// bucket is not saved, so every bucket waits.
	limiter.HoldUntil(lastLogin(ctx, st))
	waitIdentify := func(ctx context.Context, shardID int) (func(), error) {
		done, err := limiter.Wait(ctx, shardID)
		if err != nil {
			return nil, err
		}
		budget.spend(ctx)
		return func() {
			done()
			budget.sent(context.WithoutCancel(ctx))
		}, nil
	}
	firstIntents := ctl.Desired()
	log.Info("intents", "first_login", spec.Names(firstIntents), "allowed", spec.Names(ctl.Allowed()))

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// shardConfig is the config of shard id of count.
	shardConfig := func(id, count int, saved *store.ShardState) shard.Config {
		scfg := shard.Config{
			ID: id, Count: count, Token: cfg.Token, GatewayURL: gb.URL, Intents: firstIntents,
			Names: bot.Names, Publisher: countingPublisher{bus.publisher(id), app.ID}, ResumeReceived: cfg.Memory != nil, WaitIdentify: waitIdentify,
			Saved: saved, NextEpoch: st.NextEpoch, QueueBytes: cfg.QueueBytes,
			SaveNew: func(ctx context.Context, s store.ShardState) error {
				return st.SaveShards(ctx, []store.ShardState{s})
			},
			Session: cfg.Session, Logger: log, State: state, OnChunk: ctl.OnChunk,
		}
		if cfg.Shard != nil {
			cfg.Shard(&scfg)
		}
		return scfg
	}
	errs := make(chan error, 1)
	var wg sync.WaitGroup
	// run runs a shard until runCtx ends. A running shard that fails
	// stops dgw; a split's successor that fails before taking over, or
	// an old shard closed after its split, does not.
	run := func(sh *shard.Shard) {
		if runCtx.Err() != nil {
			return // shutting down
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := sh.Run(runCtx); err != nil && fl.active(sh) {
				select {
				case errs <- err:
				default:
				}
				cancel()
			}
		}()
	}
	for _, s := range slots {
		sh := shard.New(shardConfig(s.id, s.count, s.saved))
		fl.add(sh)
		run(sh)
	}
	bh.status.fleet.Store(fl)
	started()
	if cfg.stopOnRejectedToken || cfg.leave != nil {
		go watchBot(runCtx, cfg.leave, cfg.stopOnRejectedToken, proxy, fl, errs, cancel, log)
	}
	rsh := &resharder{fleet: fl, store: st, cache: state, log: log, auto: cfg.AutoReshard, warnAt: cfg.ReshardWarn,
		limit: func(ctx context.Context) (discord.SessionStartLimit, error) {
			gb, err := api.GatewayBot(ctx)
			if err != nil {
				return discord.SessionStartLimit{}, err
			}
			budget.set(gb.SessionStartLimit)
			return gb.SessionStartLimit, nil
		},
		newSplit: func(old *shard.Shard) (*shard.Split, error) {
			return shard.NewSplit(old, shardConfig(0, 0, nil), shardConfig(0, 0, nil))
		},
		run:      run,
		announce: func(ctx context.Context, c ShardsChanged) { announceShards(ctx, bus, bot.Names, c, log) }}
	if cfg.Shards > 0 {
		rsh.disabled = "SHARDS is set: raise it and restart (with a gap) to change the count"
	}
	reshardDone := make(chan struct{})
	go func() {
		defer close(reshardDone)
		rsh.loop(runCtx, cfg.ReshardCheck)
	}()
	ctlDone := make(chan struct{})
	go func() {
		defer close(ctlDone)
		_ = ctl.Run(runCtx)
	}()
	defer func() { <-ctlDone }()

	sv := &saver{store: st, fleet: fl, cache: state, log: log, last: map[int]store.ShardState{}}
	saverDone := make(chan struct{})
	go func() {
		defer close(saverDone)
		sv.loop(runCtx, cfg.SaveInterval)
	}()
	wg.Wait()
	cancel()
	<-reshardDone
	<-saverDone

	// Shutdown: the sessions are closed (resumable) and their events
	// handed to the publisher. Wait for confirms, then save the confirmed
	// sequences.
	closeCtx, closeCancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer closeCancel()
	if err := bus.Close(closeCtx); err != nil {
		log.Warn("shutdown: some events were not confirmed; they are replayed after the restart", "err", err)
	}
	saveCtx, saveCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer saveCancel()
	if err := sv.save(saveCtx); err != nil {
		log.Error("shutdown: saving sessions failed", "err", err)
	}
	select {
	case err := <-errs:
		var ce *session.CloseError
		if errors.As(err, &ce) {
			if ce.Code == 4004 && cfg.stopOnRejectedToken {
				return errTokenRejected
			}
			return fmt.Errorf("discord refused a session: %w", err)
		}
		return err
	default:
		return nil
	}
}

// gatewayBot calls GET /gateway/bot. While Discord rejects the token it
// stays up, live but not ready, and checks again every recheck: exiting
// would make a container restart policy call Discord in a loop.
func gatewayBot(ctx context.Context, api *discord.Client, recheck time.Duration, log *slog.Logger) (discord.GatewayBot, error) {
	gb, err := api.GatewayBot(ctx)
	waited := false
	for rejected(err) && recheck > 0 {
		waited = true
		log.Error("Discord rejected the bot token: dgw stays up, not ready, and checks it again", "every", recheck)
		select {
		case <-ctx.Done():
			return gb, ctx.Err()
		case <-time.After(recheck):
		}
		gb, err = api.GatewayBot(rest.WithTokenCheck(ctx))
	}
	if waited && err == nil {
		log.Info("Discord accepted the bot token")
	}
	return gb, err
}

// watchBot stops the bot's shards when Discord starts rejecting its
// token (the REST proxy saw a 401), or ends them with code 1000 when leave
// is closed.
func watchBot(ctx context.Context, leave <-chan struct{}, stopOnReject bool, proxy *rest.Proxy, fl *fleet, errs chan error, cancel func(), log *slog.Logger) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-leave:
			log.Info("the bot leaves: ending its sessions")
			for _, sh := range fl.list() {
				sh.End()
			}
			return
		case <-t.C:
			if stopOnReject && !proxy.Healthy() {
				log.Warn("Discord rejected the bot token: stopping the bot")
				select {
				case errs <- errTokenRejected:
				default:
				}
				cancel()
				return
			}
		}
	}
}

func rejected(err error) bool {
	var ae *discord.APIError
	return errors.As(err, &ae) && ae.Status == http.StatusUnauthorized && !ae.Local
}

// shardCount picks the shard count: an explicit setting, else the saved
// count (changing it needs an explicit restart), else Discord's
// recommendation.
// saver writes changed shard states in one batch per interval.
type saver struct {
	store store.Store
	fleet *fleet
	cache cache.Cache
	log   *slog.Logger
	last  map[int]store.ShardState
}

func (s *saver) loop(ctx context.Context, every time.Duration) {
	// Savers tick in one of a few slots, so with many bots the store writes
	// them together instead of one transaction per bot, and not all of
	// them wake at once.
	const slots = 10
	now := time.Now()
	first := now.Truncate(every).Add(every + every/slots*time.Duration(rand.IntN(slots)))
	select {
	case <-ctx.Done():
		return
	case <-time.After(first.Sub(now)):
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := s.save(ctx); err != nil && ctx.Err() == nil {
				s.log.Error("saving sessions failed", "err", err)
			}
		}
	}
}

// save writes the guild cache and the shards' resume points. The order
// matters: the resume points are read first, then the cache is saved, then
// the resume points. Every event up to a resume point was applied to the
// cache before it was published, so the saved cache holds it; a restart
// that resumes there loses no cache change. (Events after it are replayed
// by Discord and applied again.)
func (s *saver) save(ctx context.Context) error {
	var batch []store.ShardState
	for _, sh := range s.fleet.list() {
		st := sh.State()
		if st.SessionID == "" || st == s.last[st.ShardID] {
			continue
		}
		batch = append(batch, st)
	}
	if err := s.cache.Flush(ctx); err != nil {
		// Keep the old resume points: they are still covered.
		return fmt.Errorf("saving the guild cache: %w", err)
	}
	if len(batch) == 0 {
		return nil
	}
	if err := s.store.SaveShards(ctx, batch); err != nil {
		return err
	}
	for _, st := range batch {
		s.last[st.ShardID] = st
	}
	return nil
}

// guildsIntent is GUILDS.
const guildsIntent = 1 << 0

// loginBudget tracks Discord's login budget between reads of
// GET /gateway/bot and saves it on every login.
type loginBudget struct {
	mu    sync.Mutex
	store store.Store
	log   *slog.Logger
	limit discord.SessionStartLimit
	at    time.Time
	last  time.Time // when the last identify was sent
}

// keyLoginBudget holds the budget as of the last login.
const keyLoginBudget = "login_budget"

// lastLogin returns when the previous run last sent an identify.
func lastLogin(ctx context.Context, st store.Store) time.Time {
	b, ok, err := st.LoadValue(ctx, keyLoginBudget)
	if err != nil || !ok {
		return time.Time{}
	}
	var v struct {
		LastLogin int64 `json:"lastLogin"`
	}
	if json.Unmarshal(b, &v) != nil || v.LastLogin == 0 {
		return time.Time{}
	}
	return time.UnixMilli(v.LastLogin)
}

func (b *loginBudget) set(l discord.SessionStartLimit) {
	b.mu.Lock()
	b.limit, b.at = l, time.Now()
	b.mu.Unlock()
}

// spend counts one login and saves the budget.
func (b *loginBudget) spend(ctx context.Context) {
	b.mu.Lock()
	b.limit.Remaining--
	remaining := b.limit.Remaining
	b.mu.Unlock()
	b.save(ctx)
	if remaining < 100 {
		b.log.Warn("few logins left today", "remaining", remaining)
	}
}

// sent records that an identify went out, so a quick restart waits the
// login interval after it.
func (b *loginBudget) sent(ctx context.Context) {
	b.mu.Lock()
	b.last = time.Now()
	b.mu.Unlock()
	b.save(ctx)
}

func (b *loginBudget) save(ctx context.Context) {
	b.mu.Lock()
	v := map[string]any{"total": b.limit.Total, "remaining": b.limit.Remaining,
		"resetAt":        b.at.Add(time.Duration(b.limit.ResetAfter) * time.Millisecond).UnixMilli(),
		"maxConcurrency": b.limit.MaxConcurrency}
	if !b.last.IsZero() {
		v["lastLogin"] = b.last.UnixMilli()
	}
	data, _ := json.Marshal(v)
	b.mu.Unlock()
	if err := b.store.SaveValue(ctx, keyLoginBudget, data); err != nil {
		b.log.Warn("saving the login budget failed", "err", err)
	}
}
