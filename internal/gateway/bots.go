package gateway

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/discord"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/internal/link"
	"github.com/oriel-beck/dgw/internal/membroker"
	"github.com/oriel-beck/dgw/internal/rabbitadmin"
	"github.com/oriel-beck/dgw/internal/rest"
	"github.com/oriel-beck/dgw/internal/store"
)

// BotsConfig configures the bot manager: dgw runs every bot whose
// instance registers with the join key and a token Discord accepts.
type BotsConfig struct {
	// Bot is the template of each bot's Run config (APIURL, AMQPURL,
	// Namespace, intents, REST settings, test hooks). Token, Store and the
	// manager's wiring are set per bot.
	Bot   Config
	Store store.Store
	// JoinKeys checks join keys (JOIN_KEY_HASH); Box seals saved tokens
	// and passwords (TOKEN_KEY). Both required.
	JoinKeys *joinkey.Verifier
	Box      *joinkey.Box
	// Isolation is IsolationVhost (default; needs Admin) or
	// IsolationPrefix.
	Isolation string
	// Memory, if set, runs the bots without RabbitMQ (TRANSPORT=gateway):
	// events wait in it, and instances connect to the REST proxy's address
	// with a WebSocket. Isolation, Admin and BootstrapPassword are unused:
	// each bot's queues are reachable only by connections that registered
	// it.
	Memory *membroker.Broker
	Admin  *rabbitadmin.Client
	// BootstrapPassword is the bootstrap user's password; "" generates one
	// and saves it (sealed) for dgw join-info.
	BootstrapPassword string
	Limits            BotLimits
	// AllowTokens lets tokens and join keys travel over the broker: it is
	// private, uses amqps://, or the operator allowed plain text. Without
	// it every request is refused with INSECURE_TRANSPORT.
	AllowTokens bool
	// BotTTL: a bot with no live instance (or a rejected token) that long
	// leaves. Default 24h.
	BotTTL time.Duration
	// CheckInterval is how often BOT_TTL, retries and replaced users are
	// checked. Default 1s.
	CheckInterval time.Duration
	// RetryMin and RetryMax bound the wait before restarting a bot that
	// failed (defaults 1 minute and 1 hour, doubling).
	RetryMin, RetryMax time.Duration
	// RotateGrace keeps the old login working after rotate_credentials.
	// Default 10 minutes.
	RotateGrace time.Duration
	Logger      *slog.Logger

	// runner runs one bot (default Run, which runs everything in this
	// process); cluster control runs only its control side.
	runner func(ctx context.Context, cfg Config) error
	// checkToken reads a joining bot's application with its token
	// (default: GET /applications/@me at Bot.APIURL); cluster control
	// asks the rest role.
	checkToken func(ctx context.Context, token string) (discord.Application, error)
}

// Saved values: in each bot's store, and the bootstrap password in the
// root store.
const (
	keyBotToken          = "bot.token" // sealed, label "token:<app>"
	keyBotLogin          = "bot.login" // login, password sealed with label "login:<app>"
	keyBotState          = "bot.state" // botSaved
	keyBotKey            = "bot.key"   // savedKeys, the key sealed with label "botkey:<app>"
	KeyBootstrapPassword = "bootstrap.password"
	// BootstrapPasswordLabel seals the bootstrap password.
	BootstrapPasswordLabel = "bootstrap"
)

// Failed join limits.
const (
	joinFailsPerKey  = 5  // per reply address per minute, then refused for a minute
	joinFailsGlobal  = 30 // per minute overall; beyond it each failure waits
	joinFailDelay    = time.Second
	joinFailWindow   = time.Minute
	unavailableRetry = 5 * time.Second
)

// savedKeys is a bot's key (sealed) and the keys rotate_credentials
// replaced, valid until Until (Unix ms).
type savedKeys struct {
	Key []byte   `json:"key"`
	Old []oldKey `json:"old,omitempty"`
}

type oldKey struct {
	Hash  string `json:"hash"` // hex SHA-256 of the key
	Until int64  `json:"until"`
}

// keyEntry is where a bot key leads: a bot, and until when (0: the
// current key).
type keyEntry struct {
	app   uint64
	until int64
}

// newBotKey is "dgwk_" and 32 random bytes, unpadded base64url.
func newBotKey() string { return "dgwk_" + randomPassword() }

func keyHash(key string) [32]byte { return sha256.Sum256([]byte(key)) }

// botSaved is what the manager keeps across restarts (Unix ms, 0 unset).
type botSaved struct {
	EmptySince   int64 `json:"emptySince,omitempty"`
	InvalidSince int64 `json:"invalidSince,omitempty"`
}

// bot is one joined bot, owned by the manager loop.
type bot struct {
	app      uint64
	token    string
	key      string               // the current bot key
	hashes   [][32]byte           // of every key in byKey
	login    *control.BrokerLogin // nil with ISOLATION=prefix
	requests chan control.Inbound
	// pending are the requests forwarded to the runtime and not answered
	// yet; those still open when it exits are answered by the manager.
	pending  pendingRequests
	saved    botSaved
	live     int
	oldUntil int64 // the next replaced user to delete (Unix ms), 0 none

	running  bool
	cancel   context.CancelFunc
	leaveCh  chan struct{}
	restart  bool // start again when the runtime exits (new token)
	invalid  bool // Discord rejected the token
	leaving  bool
	failures int
	retryAt  time.Time
}

type manager struct {
	cfg   BotsConfig
	log   *slog.Logger
	prov  provisioner
	front *front
	rpc   requester
	link  *link.Server // with TRANSPORT=gateway
	ctx   context.Context

	events chan any
	jobs   chan any
	quit   chan struct{}
	wg     sync.WaitGroup

	bots    map[uint64]*bot
	byKey   map[[32]byte]keyEntry
	limiter joinLimiter
	// invalid counts every bot's invalid requests, joins included.
	invalid *rest.IPBudget
	// starting has room for each bot starting right now.
	starting chan struct{}
}

// maxStarting bots start at the same moment (after a restart of dgw, all
// of them want to).
const maxStarting = 64

// Events for the manager loop.
type (
	inbound struct {
		body          []byte
		replyTo, corr string
		// from is what failed joins are counted by: the reply address, or
		// with TRANSPORT=gateway the client's IP. refuse means the
		// connection must not carry tokens.
		from   string
		refuse bool
	}
	joinJob struct {
		in     inbound
		token  string
		key    string
		rotate bool
	}
	joinResult struct {
		job         joinJob
		app         uint64
		login       *control.BrokerLogin
		botKey      string
		oldKeys     []oldKey
		oldUntil    int64
		keyBad      bool
		tokenBad    bool
		unavailable error
	}
	cleanupJob  struct{ b *bot }
	cleanupDone struct {
		b   *bot
		err error
	}
	expireJob  struct{ b *bot }
	expireDone struct {
		b    *bot
		next int64
	}
	runtimeExit struct {
		b   *bot
		err error
	}
	liveEvent struct {
		b *bot
		n int
	}
	removeBot struct{ b *bot }
)

// RunBots runs the bot manager until ctx is done.
func RunBots(ctx context.Context, cfg BotsConfig) error {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.JoinKeys == nil || cfg.Box == nil || cfg.Store == nil {
		return errors.New("bots: JoinKeys, Box and Store are required")
	}
	if cfg.Isolation == "" {
		cfg.Isolation = IsolationVhost
	}
	if cfg.BotTTL <= 0 {
		cfg.BotTTL = 24 * time.Hour
	}
	if cfg.CheckInterval <= 0 {
		cfg.CheckInterval = time.Second
	}
	if cfg.RetryMin <= 0 {
		cfg.RetryMin = time.Minute
	}
	if cfg.RetryMax <= 0 {
		cfg.RetryMax = time.Hour
	}
	if cfg.RotateGrace <= 0 {
		cfg.RotateGrace = 10 * time.Minute
	}
	if cfg.Bot.Namespace == "" {
		cfg.Bot.Namespace = "dgw"
	}
	if cfg.Bot.APIURL == "" {
		cfg.Bot.APIURL = discord.DefaultAPIURL
	}
	log := cfg.Logger
	m := &manager{cfg: cfg, log: log, ctx: ctx, events: make(chan any, 256), jobs: make(chan any, 256),
		quit: make(chan struct{}), bots: map[uint64]*bot{}, byKey: map[[32]byte]keyEntry{}, invalid: rest.NewIPBudget(0, 0), starting: make(chan struct{}, maxStarting),
		limiter: joinLimiter{fails: map[string][]time.Time{}, until: map[string]time.Time{}}}

	switch {
	case cfg.Memory != nil:
		m.prov = &prefixProvisioner{ns: cfg.Bot.Namespace}
		m.cfg.Isolation, m.cfg.Bot.Memory = "connection", cfg.Memory
	case cfg.Isolation == IsolationVhost:
		if cfg.Admin == nil {
			return errors.New("bots: per-bot vhosts need the RabbitMQ management API (RABBITMQ_ADMIN_URL)")
		}
		if err := cfg.Admin.Check(ctx); err != nil {
			return fmt.Errorf("%w\n(per-bot vhosts need it; without management access set ISOLATION=prefix, which lets anyone with broker access read every bot)", err)
		}
		vp, err := newVhostProvisioner(cfg.Admin, cfg.Bot.AMQPURL, cfg.Bot.Namespace, cfg.Limits)
		if err != nil {
			return err
		}
		password, err := bootstrapPassword(ctx, cfg)
		if err != nil {
			return err
		}
		if err := vp.ensureBootstrap(ctx, password); err != nil {
			return fmt.Errorf("creating the bootstrap vhost and user: %w", err)
		}
		m.prov = vp
	case cfg.Isolation == IsolationPrefix:
		log.Warn("ISOLATION=prefix: every bot shares one vhost; anyone with broker access can read every bot's events")
		m.prov = &prefixProvisioner{amqpURL: cfg.Bot.AMQPURL, ns: cfg.Bot.Namespace}
	default:
		return fmt.Errorf("ISOLATION %q: want vhost or prefix", cfg.Isolation)
	}
	if !cfg.AllowTokens && cfg.Memory == nil {
		log.Error("the broker address is plain AMQP to a public host: every registration is refused (INSECURE_TRANSPORT). " +
			"Use amqps://, or set BROKER_PRIVATE=true if the network is private")
	}

	if cfg.Memory != nil {
		m.link = link.New(link.Config{Broker: cfg.Memory, Logger: log, Request: func(r link.Request) {
			m.post(inbound{body: r.Body, replyTo: r.Conn, corr: r.ID, from: r.From, refuse: !r.Private && !cfg.AllowTokens})
		}})
		m.rpc = linkRequests{m.link}
	} else {
		m.rpc = &rpcConn{endpoint: m.prov.control(), log: log, post: func(in inbound) {
			in.from, in.refuse = in.replyTo, !cfg.AllowTokens
			m.post(in)
		}}
	}
	front, err := startFront(cfg.Bot.RESTListen, cfg.Bot.RESTURL, m.rpc.ready, log)
	if err != nil {
		return err
	}
	defer front.stop(10 * time.Second)
	m.front = front

	if err := m.load(ctx); err != nil {
		return err
	}
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		m.worker(ctx)
	}()
	if m.link != nil {
		// Only now: a request answered before the saved bots are loaded
		// would find none.
		front.link.Store(m.link)
		front.memory.Store(cfg.Memory)
		memCtx, memCancel := context.WithCancel(context.Background())
		memDone := make(chan struct{})
		go func() {
			defer close(memDone)
			cfg.Memory.Run(memCtx)
		}()
		// Instances stay connected until every bot has stopped, to
		// acknowledge the events they are handling.
		defer func() { m.link.Close(); memCancel(); <-memDone }()
	}
	rpcDone := make(chan struct{})
	go func() {
		defer close(rpcDone)
		m.rpc.run(ctx)
	}()
	m.loop(ctx)
	close(m.quit)
	m.wg.Wait()
	<-workerDone
	<-rpcDone
	return nil
}

// post hands an event to the loop (dropped once the loop has ended).
func (m *manager) post(e any) {
	select {
	case m.events <- e:
	case <-m.quit:
	}
}

func (m *manager) loop(ctx context.Context) {
	tick := time.NewTicker(m.cfg.CheckInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			m.check(time.Now())
		case e := <-m.events:
			switch e := e.(type) {
			case inbound:
				m.request(e)
			case joinResult:
				m.joined(e)
			case runtimeExit:
				m.exited(e)
			case liveEvent:
				m.lived(e)
			case removeBot:
				if !e.b.leaving && m.bots[e.b.app] == e.b {
					m.log.Info("the bot leaves: an instance asked (removeBot)", "app", e.b.app)
					m.leave(e.b)
				}
			case cleanupDone:
				if e.err != nil {
					m.log.Error("deleting a leaving bot failed; retrying", "app", e.b.app, "err", e.err)
					e.b.retryAt = time.Now().Add(m.cfg.RetryMin)
					continue
				}
				if m.bots[e.b.app] == e.b {
					delete(m.bots, e.b.app)
					m.setKeys(e.b, "", nil)
				}
				m.log.Info("bot left", "app", e.b.app)
			case expireDone:
				e.b.oldUntil = e.next
			}
		}
	}
}

// load starts the bots saved before a restart.
func (m *manager) load(ctx context.Context) error {
	apps, err := m.cfg.Store.Apps(ctx)
	if err != nil {
		return fmt.Errorf("list bots: %w", err)
	}
	for _, app := range apps {
		st := m.cfg.Store.App(app)
		sealed, ok, err := st.LoadValue(ctx, keyBotToken)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		token, err := m.cfg.Box.Open(tokenLabel(app), sealed)
		if err != nil {
			return fmt.Errorf("bot %d: %w", app, err)
		}
		b := m.add(app, string(token))
		if raw, ok, _ := st.LoadValue(ctx, keyBotState); ok {
			_ = json.Unmarshal(raw, &b.saved)
		}
		lg, err := m.loadLogin(ctx, app)
		if err != nil {
			return err
		}
		if lg != nil {
			b.oldUntil = nextExpiry(lg.Old)
			password, err := m.cfg.Box.Open(loginLabel(app), lg.Password)
			if err != nil {
				return fmt.Errorf("bot %d: saved login: %w", app, err)
			}
			b.login = brokerLogin(m.prov, app, lg.User, string(password))
		}
		key, old, err := m.loadKeys(ctx, app, false, false)
		if err != nil {
			return fmt.Errorf("bot %d: bot key: %w", app, err)
		}
		m.setKeys(b, key, old)
		if b.saved.InvalidSince != 0 {
			b.invalid = true
			m.log.Warn("bot loaded with a token Discord rejected; it leaves after BOT_TTL unless an instance registers with a working token", "app", app)
			continue
		}
		m.start(b)
	}
	m.log.Info("bot manager ready", "bots", len(m.bots), "isolation", m.cfg.Isolation)
	return nil
}

func tokenLabel(app uint64) string { return "token:" + strconv.FormatUint(app, 10) }
func loginLabel(app uint64) string { return "login:" + strconv.FormatUint(app, 10) }

// BotKeyLabel seals a bot's key in its store (dgw bot-key opens it).
func BotKeyLabel(app uint64) string { return "botkey:" + strconv.FormatUint(app, 10) }

// KeyBotKey is where a bot's key is saved (JSON, the key sealed with
// BotKeyLabel), for dgw bot-key.
const KeyBotKey = keyBotKey

func (m *manager) add(app uint64, token string) *bot {
	b := &bot{app: app, token: token, requests: make(chan control.Inbound, 64)}
	m.bots[app] = b
	return b
}

// setKeys makes key (and the replaced keys in old, until they expire)
// lead to b; key "" removes all of b's keys.
func (m *manager) setKeys(b *bot, key string, old []oldKey) {
	before := b.hashes
	for _, h := range before {
		delete(m.byKey, h)
	}
	b.key, b.hashes = key, nil
	defer func() {
		m.revoke(slices.DeleteFunc(before, func(h [32]byte) bool { return slices.Contains(b.hashes, h) }))
	}()
	if key == "" {
		return
	}
	add := func(h [32]byte, e keyEntry) {
		m.byKey[h] = e
		b.hashes = append(b.hashes, h)
	}
	add(keyHash(key), keyEntry{app: b.app})
	now := time.Now().UnixMilli()
	for _, o := range old {
		raw, err := hex.DecodeString(o.Hash)
		if err != nil || len(raw) != 32 || o.Until <= now {
			continue
		}
		add([32]byte(raw), keyEntry{app: b.app, until: o.Until})
	}
}

// revoke cuts connections that registered with keys no longer valid off
// the bot's queues. (With RabbitMQ the replaced user is deleted.)
func (m *manager) revoke(keys [][32]byte) {
	if m.link != nil && len(keys) > 0 {
		m.link.Revoke(keys...)
	}
}

// botByKey finds the bot a current (or not yet expired replaced) key
// belongs to.
func (m *manager) botByKey(key string) *bot {
	e, ok := m.byKey[keyHash(key)]
	if !ok || e.until != 0 && e.until <= time.Now().UnixMilli() {
		return nil
	}
	return m.bots[e.app]
}

// loadKeys returns the bot's key and its replaced keys, making a new key
// when there is none, when rotate is set (the old one stays valid for
// RotateGrace) or when newToken is set (every old key ends now).
func (m *manager) loadKeys(ctx context.Context, app uint64, rotate, newToken bool) (string, []oldKey, error) {
	st := m.cfg.Store.App(app)
	var rec savedKeys
	raw, ok, err := st.LoadValue(ctx, keyBotKey)
	if err != nil {
		return "", nil, err
	}
	key := ""
	if ok {
		if err := json.Unmarshal(raw, &rec); err != nil {
			return "", nil, err
		}
		b, err := m.cfg.Box.Open(BotKeyLabel(app), rec.Key)
		if err != nil {
			return "", nil, err
		}
		key = string(b)
	}
	now := time.Now().UnixMilli()
	var keep []oldKey
	for _, o := range rec.Old {
		if o.Until > now {
			keep = append(keep, o)
		}
	}
	rec.Old = keep
	switch {
	case key == "":
		key = newBotKey()
	case newToken:
		key, rec.Old = newBotKey(), nil
	case rotate:
		h := keyHash(key)
		rec.Old = append(rec.Old, oldKey{Hash: hex.EncodeToString(h[:]), Until: now + m.cfg.RotateGrace.Milliseconds()})
		key = newBotKey()
	default:
		if ok {
			return key, rec.Old, nil
		}
	}
	rec.Key = m.cfg.Box.Seal(BotKeyLabel(app), []byte(key))
	data, _ := json.Marshal(rec)
	if err := st.SaveValue(ctx, keyBotKey, data); err != nil {
		return "", nil, err
	}
	return key, rec.Old, nil
}

// start runs the bot's shards, control server and REST proxy.
func (m *manager) start(b *bot) {
	ctx, cancel := context.WithCancel(m.ctx)
	b.running, b.cancel, b.leaveCh = true, cancel, make(chan struct{})
	cfg := m.cfg.Bot
	cfg.Token, cfg.Store, cfg.front, cfg.box, cfg.app, cfg.ipBudget = b.token, m.cfg.Store, m.front, m.cfg.Box, b.app, m.invalid
	cfg.starting = m.starting
	cfg.stopOnRejectedToken, cfg.leave, cfg.Logger = true, b.leaveCh, m.log
	cfg.Broker = func(_ context.Context, app uint64) (broker.Endpoint, error) {
		if app != b.app {
			return broker.Endpoint{}, fmt.Errorf("the token belongs to application %d, not %d", app, b.app)
		}
		return m.prov.endpoint(app), nil
	}
	tweak := cfg.Control
	cfg.Control = func(c *control.Config) {
		if tweak != nil {
			tweak(c)
		}
		c.Requests, c.Send = b.requests, m.rpc.send
		c.Live = func(n int) { m.post(liveEvent{b, n}) }
		c.ConnectionName = "dgw control " + strconv.FormatUint(b.app, 10)
	}
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		run := m.cfg.runner
		if run == nil {
			run = Run
		}
		err := run(ctx, cfg)
		cancel()
		m.post(runtimeExit{b, err})
	}()
}

// stop ends the bot's runtime (resumable), e.g. to restart it.
func (m *manager) stop(b *bot) {
	if b.running && b.cancel != nil {
		b.cancel()
	}
}

// request routes one control request.
func (m *manager) request(in inbound) {
	var env struct {
		Type      string           `json:"type"`
		Bot       *control.BotAuth `json:"bot"`
		JoinKey   string           `json:"joinKey"`
		RemoveBot bool             `json:"removeBot"`
	}
	if err := json.Unmarshal(in.body, &env); err != nil {
		m.reply(in, control.Reject(control.CodeBadRequest, 0, "not a JSON request: %v", err))
		return
	}
	switch {
	case env.Bot == nil || env.Bot.Token == "" && env.Bot.Key == "":
		m.reply(in, control.Reject(control.CodeBadRequest, 0, "bot.key (or, to join, bot.token) is required"))
		return
	case env.Bot.Token != "" && env.Bot.Key != "":
		m.reply(in, control.Reject(control.CodeBadRequest, 0, "send bot.token or bot.key, not both"))
		return
	case env.Bot.Token != "" && env.Type != control.TypeRegister && env.Type != control.TypeRotateCredentials:
		m.reply(in, control.Reject(control.CodeBadRequest, 0, "the token is only for register and rotate_credentials; send bot.key from the register reply"))
		return
	}
	if in.refuse {
		m.reply(in, control.Reject(control.CodeInsecureTransport, 0,
			"dgw refuses tokens, bot keys and join keys over an unencrypted connection to a public address; the operator must use TLS (amqps:// or wss://) or mark the network private"))
		return
	}
	var b *bot
	if env.Bot.Key != "" {
		b = m.botByKey(env.Bot.Key)
		switch {
		case b == nil:
			m.reply(in, control.Reject(control.CodeBotKeyInvalid, 0, "not a current bot key: get it with dgw bot-key, or register with the token and the join key"))
			return
		case b.invalid:
			m.reply(in, control.Reject(control.CodeBotTokenInvalid, 0, "Discord rejected this bot's token; register once with the new token and the join key"))
			return
		case b.leaving:
			m.reply(in, control.Reject(control.CodeUnavailable, unavailableRetry, "the bot is leaving"))
			return
		}
	}
	if env.Bot.Token != "" || env.Type == control.TypeRotateCredentials {
		if wait, refused := m.limiter.refused(in.from, time.Now()); refused {
			m.reply(in, control.Reject(control.CodeJoinRateLimited, wait, "too many wrong join keys; retry later"))
			return
		}
		job := joinJob{in: in, token: env.Bot.Token, key: env.JoinKey, rotate: env.Type == control.TypeRotateCredentials}
		if b != nil {
			job.token = b.token // rotate_credentials with the bot key
		}
		select {
		case m.jobs <- job:
		default:
			m.reply(in, control.Reject(control.CodeUnavailable, unavailableRetry, "dgw is busy with other joins"))
		}
		return
	}
	switch env.Type {
	case control.TypeRegister:
		if !b.running {
			m.revive(b)
		}
		m.forward(b, in, m.withBot(b, in), nil)
	default:
		var after func(control.Reply)
		if env.Type == control.TypeUnregister && env.RemoveBot {
			after = func(control.Reply) { m.post(removeBot{b}) }
		}
		m.forward(b, in, nil, after)
	}
}

// withBot adds the bot's application ID, key and login to a register
// reply, and lets the connection that asked consume the bot's queues.
func (m *manager) withBot(b *bot, in inbound) func(*control.Reply) {
	appID, key, login := strconv.FormatUint(b.app, 10), b.key, b.login
	return func(rep *control.Reply) {
		if rep.Status != control.StatusRejected {
			rep.ApplicationID, rep.BotKey, rep.Broker = appID, key, login
			if m.link != nil {
				m.link.Grant(in.replyTo, m.prov.endpoint(b.app).Names.Namespace, b.app, keyHash(key))
			}
		}
	}
}

// forward passes a request to the bot's control server.
func (m *manager) forward(b *bot, in inbound, extend func(*control.Reply), after func(control.Reply)) {
	inb := control.Inbound{Body: in.body, ReplyTo: in.replyTo, CorrelationID: in.corr, Done: func(r control.Reply) {
		if extend != nil {
			extend(&r)
		}
		m.reply(in, r)
		if after != nil {
			after(r)
		}
	}}
	id := b.pending.add(in)
	done := inb.Done
	inb.Done = func(r control.Reply) {
		if b.pending.take(id) {
			done(r)
		}
	}
	select {
	case b.requests <- inb:
	default:
		b.pending.take(id)
		m.reply(in, control.Reject(control.CodeUnavailable, time.Second, "the bot is starting or busy"))
	}
}

// pendingRequests tracks forwarded requests by ID. take reports whether
// the caller is the one to answer.
type pendingRequests struct {
	mu   sync.Mutex
	next uint64
	m    map[uint64]inbound
}

func (p *pendingRequests) add(in inbound) uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.m == nil {
		p.m = map[uint64]inbound{}
	}
	p.next++
	p.m[p.next] = in
	return p.next
}

func (p *pendingRequests) take(id uint64) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, ok := p.m[id]
	delete(p.m, id)
	return ok
}

// takeExcept removes and returns every request except those in keep (by
// reply address and correlation ID).
func (p *pendingRequests) takeExcept(keep map[[2]string]bool) []inbound {
	p.mu.Lock()
	defer p.mu.Unlock()
	var out []inbound
	for id, in := range p.m {
		if keep[[2]string{in.replyTo, in.corr}] {
			continue
		}
		out = append(out, in)
		delete(p.m, id)
	}
	return out
}

func (m *manager) reply(in inbound, r control.Reply) {
	if in.replyTo == "" {
		return
	}
	body, err := json.Marshal(r)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := m.rpc.send(ctx, in.replyTo, in.corr, "", body); err != nil {
		m.log.Debug("a reply was not sent", "err", err)
	}
}

// joined handles a checked join.
func (m *manager) joined(r joinResult) {
	in := r.job.in
	switch {
	case r.keyBad:
		delay := m.limiter.fail(in.from, time.Now())
		m.log.Warn("join refused: wrong join key", "from", shortHash(in.from))
		reply := control.Reject(control.CodeJoinKeyInvalid, 0, "wrong join key")
		time.AfterFunc(delay, func() { m.reply(in, reply) })
		return
	case r.tokenBad:
		m.reply(in, control.Reject(control.CodeBotTokenInvalid, 0, "Discord rejected the bot token"))
		return
	case r.unavailable != nil:
		m.log.Warn("a join failed", "err", r.unavailable)
		m.reply(in, control.Reject(control.CodeUnavailable, unavailableRetry, "dgw could not set the bot up: %v", r.unavailable))
		return
	}
	b := m.bots[r.app]
	switch {
	case b != nil && b.leaving:
		m.reply(in, control.Reject(control.CodeUnavailable, unavailableRetry, "the bot is leaving; register again shortly"))
		return
	case b == nil:
		b = m.add(r.app, r.job.token)
		m.log.Info("bot joined", "app", r.app)
		m.start(b)
	case b.token != r.job.token:
		m.log.Info("bot token replaced by a registration; restarting its sessions with it (old bot keys no longer work)", "app", r.app)
		b.token = r.job.token
		m.revive(b)
	case b.invalid || !b.running:
		m.revive(b)
	}
	if r.oldUntil != 0 && (b.oldUntil == 0 || r.oldUntil < b.oldUntil) {
		b.oldUntil = r.oldUntil
	}
	b.login = r.login
	m.setKeys(b, r.botKey, r.oldKeys)
	if r.job.rotate {
		rep := control.Reply{Status: control.StatusOK, Queues: []string{}, Partitions: []int{}, MissingIntents: []string{},
			BlockedIntents: []string{}}
		m.withBot(b, in)(&rep)
		m.reply(in, rep)
		return
	}
	m.forward(b, in, m.withBot(b, in), nil)
}

// revive (re)starts a bot with its current token.
func (m *manager) revive(b *bot) {
	if b.invalid {
		b.invalid, b.saved.InvalidSince = false, 0
		m.saveState(b)
	}
	b.failures, b.retryAt = 0, time.Time{}
	if b.running {
		b.restart = true
		m.stop(b)
		return
	}
	m.start(b)
}

// settleRequests runs when b's runtime has exited: requests it took and
// never answered get an answer here. Those still waiting go to the next
// runtime when it starts right away (restartNow, a planned restart);
// otherwise they are answered too.
func (m *manager) settleRequests(b *bot, restartNow bool, err error) {
	var waiting []control.Inbound
	for len(b.requests) > 0 {
		waiting = append(waiting, <-b.requests)
	}
	keep := map[[2]string]bool{}
	if restartNow {
		for _, in := range waiting {
			keep[[2]string{in.ReplyTo, in.CorrelationID}] = true
		}
	}
	lost := control.Reject(control.CodeUnavailable, unavailableRetry, "the bot restarted while handling this request; send it again")
	if errors.Is(err, errTokenRejected) {
		lost = control.Reject(control.CodeBotTokenInvalid, 0, "Discord rejected the bot token")
	}
	for _, in := range b.pending.takeExcept(keep) {
		go m.reply(in, lost)
	}
	if restartNow {
		for _, in := range waiting {
			b.requests <- in
		}
	}
}

func (m *manager) exited(e runtimeExit) {
	b := e.b
	b.running, b.cancel = false, nil
	m.settleRequests(b, m.ctx.Err() == nil && !b.leaving && b.restart, e.err)
	switch {
	case m.ctx.Err() != nil:
	case b.leaving:
		m.cleanup(b)
	case b.restart:
		b.restart = false
		m.start(b)
	case errors.Is(e.err, errTokenRejected):
		b.invalid = true
		b.saved.InvalidSince = time.Now().UnixMilli()
		m.saveState(b)
		m.log.Error("Discord rejected a bot's token: its sessions stopped; it leaves after BOT_TTL unless an instance registers with a working token",
			"app", b.app, "bot_ttl", m.cfg.BotTTL)
	default:
		b.failures++
		wait := min(m.cfg.RetryMax, m.cfg.RetryMin<<min(b.failures-1, 16))
		b.retryAt = time.Now().Add(wait)
		m.log.Error("a bot stopped; restarting it later", "app", b.app, "in", wait, "err", e.err)
	}
}

func (m *manager) lived(e liveEvent) {
	b := e.b
	if m.bots[b.app] != b {
		return
	}
	b.live = e.n
	switch {
	case e.n == 0 && b.saved.EmptySince == 0:
		b.saved.EmptySince = time.Now().UnixMilli()
		m.saveState(b)
	case e.n > 0 && b.saved.EmptySince != 0:
		b.saved.EmptySince = 0
		m.saveState(b)
	}
}

func (m *manager) saveState(b *bot) {
	data, _ := json.Marshal(b.saved)
	if err := m.cfg.Store.App(b.app).SaveValue(m.ctx, keyBotState, data); err != nil {
		m.log.Warn("saving a bot's state failed", "app", b.app, "err", err)
	}
}

// check runs BOT_TTL, restarts after failures and replaced users.
func (m *manager) check(now time.Time) {
	ttl := m.cfg.BotTTL.Milliseconds()
	ms := now.UnixMilli()
	for _, b := range m.bots {
		switch {
		case b.leaving:
			if !b.running && !b.retryAt.IsZero() && now.After(b.retryAt) {
				b.retryAt = time.Time{}
				m.cleanup(b)
			}
		case b.invalid && ms-b.saved.InvalidSince >= ttl:
			m.log.Info("the bot leaves: its token has been rejected for BOT_TTL", "app", b.app)
			m.leave(b)
		case !b.invalid && b.live == 0 && b.saved.EmptySince != 0 && ms-b.saved.EmptySince >= ttl:
			m.log.Info("the bot leaves: no live instance for BOT_TTL", "app", b.app, "bot_ttl", m.cfg.BotTTL)
			m.leave(b)
		case !b.running && !b.invalid && !b.retryAt.IsZero() && now.After(b.retryAt):
			b.retryAt = time.Time{}
			m.start(b)
		}
		if b.oldUntil != 0 && ms >= b.oldUntil && !b.leaving {
			b.oldUntil = 0
			m.submit(expireJob{b})
		}
	}
	var expired [][32]byte
	for h, e := range m.byKey {
		if e.until != 0 && e.until <= ms {
			delete(m.byKey, h)
			expired = append(expired, h)
		}
	}
	m.revoke(expired)
	m.limiter.prune(now)
}

// leave ends the bot's sessions with code 1000, then deletes everything.
func (m *manager) leave(b *bot) {
	b.leaving = true
	if !b.running {
		m.cleanup(b)
		return
	}
	close(b.leaveCh)
	// If the runtime is still starting, ending it resumable is enough.
	cancel := b.cancel
	time.AfterFunc(30*time.Second, cancel)
}

func (m *manager) cleanup(b *bot) { m.submit(cleanupJob{b}) }

// submit queues a job for the worker without blocking the loop.
func (m *manager) submit(job any) {
	select {
	case m.jobs <- job:
	default:
		go func() {
			select {
			case m.jobs <- job:
			case <-m.quit:
			}
		}()
	}
}

// worker runs the slow jobs one at a time: join checks (Argon2id, Discord,
// the management API), deletions and replaced users. One at a time keeps
// the jobs of one bot in order.
func (m *manager) worker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-m.jobs:
			switch j := job.(type) {
			case joinJob:
				m.post(m.join(ctx, j))
			case cleanupJob:
				m.post(cleanupDone{j.b, m.deleteBot(ctx, j.b.app)})
			case expireJob:
				m.post(expireDone{j.b, m.expireUsers(ctx, j.b.app)})
			}
		}
	}
}

// join checks the key and the token, and creates or repairs the bot's
// vhost and user. Nothing is created for a wrong key or token.
func (m *manager) join(ctx context.Context, j joinJob) joinResult {
	if !m.cfg.JoinKeys.Verify(j.key) {
		return joinResult{job: j, keyBad: true}
	}
	cctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	check := m.cfg.checkToken
	if check == nil {
		check = func(ctx context.Context, token string) (discord.Application, error) {
			api := &discord.Client{BaseURL: m.cfg.Bot.APIURL, Token: token, HTTP: &http.Client{Timeout: 15 * time.Second}}
			return api.Application(ctx)
		}
	}
	if !m.invalid.Allow(0) {
		return joinResult{job: j, unavailable: errors.New("too many invalid requests to Discord in the last 10 minutes")}
	}
	app, err := check(cctx, j.token)
	if rejected(err) {
		m.invalid.Add()
		return joinResult{job: j, tokenBad: true}
	}
	if err != nil {
		return joinResult{job: j, unavailable: fmt.Errorf("GET /applications/@me: %w", err)}
	}
	appID, err := strconv.ParseUint(app.ID, 10, 64)
	if err != nil || appID == 0 {
		return joinResult{job: j, unavailable: fmt.Errorf("GET /applications/@me: bad application id %q", app.ID)}
	}
	st := m.cfg.Store.App(appID)
	r := joinResult{job: j, app: appID}
	if m.prov.vhosts() {
		lg, err := m.loadLogin(ctx, appID)
		if err != nil {
			return joinResult{job: j, unavailable: err}
		}
		var password string
		switch {
		case lg == nil:
			lg = &login{User: m.prov.userName(appID, 0)}
			password = randomPassword()
		case j.rotate:
			until := time.Now().Add(m.cfg.RotateGrace).UnixMilli()
			lg.Old = append(lg.Old, oldUser{Name: lg.User, Until: until})
			lg.Rotations++
			lg.User = m.prov.userName(appID, lg.Rotations)
			password = randomPassword()
			r.oldUntil = until
		default:
			b, err := m.cfg.Box.Open(loginLabel(appID), lg.Password)
			if err != nil {
				return joinResult{job: j, unavailable: err}
			}
			password = string(b)
		}
		lg.Password = m.cfg.Box.Seal(loginLabel(appID), []byte(password))
		if err := m.prov.ensureBot(cctx, appID, lg.User, password); err != nil {
			return joinResult{job: j, unavailable: err}
		}
		data, _ := json.Marshal(lg)
		if err := st.SaveValue(ctx, keyBotLogin, data); err != nil {
			return joinResult{job: j, unavailable: err}
		}
		r.login = brokerLogin(m.prov, appID, lg.User, password)
	}
	newToken := false
	if sealed, ok, err := st.LoadValue(ctx, keyBotToken); err != nil {
		return joinResult{job: j, unavailable: err}
	} else if ok {
		old, err := m.cfg.Box.Open(tokenLabel(appID), sealed)
		if err != nil {
			return joinResult{job: j, unavailable: err}
		}
		newToken = string(old) != j.token
	}
	if err := st.SaveValue(ctx, keyBotToken, m.cfg.Box.Seal(tokenLabel(appID), []byte(j.token))); err != nil {
		return joinResult{job: j, unavailable: err}
	}
	key, old, err := m.loadKeys(ctx, appID, j.rotate, newToken)
	if err != nil {
		return joinResult{job: j, unavailable: fmt.Errorf("bot key: %w", err)}
	}
	r.botKey, r.oldKeys = key, old
	return r
}

func (m *manager) loadLogin(ctx context.Context, app uint64) (*login, error) {
	raw, ok, err := m.cfg.Store.App(app).LoadValue(ctx, keyBotLogin)
	if err != nil || !ok {
		return nil, err
	}
	var lg login
	if err := json.Unmarshal(raw, &lg); err != nil {
		return nil, fmt.Errorf("bot %d: saved login: %w", app, err)
	}
	return &lg, nil
}

// deleteBot removes a leaving bot's queues, users, vhost and saved state.
func (m *manager) deleteBot(ctx context.Context, app uint64) error {
	switch {
	case m.cfg.Memory != nil:
		m.cfg.Memory.Remove(m.prov.endpoint(app).Names.Namespace)
	case !m.prov.vhosts():
		// The vhost is shared: delete the bot's own queues and exchanges.
		if err := control.Remove(ctx, m.prov.endpoint(app), m.cfg.Store.App(app)); err != nil {
			return err
		}
	}
	users, err := m.prov.botUsers(ctx, app)
	if err != nil {
		return err
	}
	if err := m.prov.deleteUsers(ctx, users); err != nil {
		return err
	}
	if err := m.prov.deleteBot(ctx, app); err != nil {
		return err
	}
	return m.cfg.Store.DeleteApp(ctx, app)
}

// expireUsers deletes users replaced by rotate_credentials whose grace
// ended, and returns when the next one ends (0: none).
func (m *manager) expireUsers(ctx context.Context, app uint64) int64 {
	lg, err := m.loadLogin(ctx, app)
	if err != nil || lg == nil {
		return 0
	}
	now := time.Now().UnixMilli()
	var keep []oldUser
	var gone []string
	for _, o := range lg.Old {
		if o.Until <= now {
			gone = append(gone, o.Name)
		} else {
			keep = append(keep, o)
		}
	}
	if err := m.prov.deleteUsers(ctx, gone); err != nil {
		m.log.Warn("deleting a replaced RabbitMQ user failed; retrying", "app", app, "err", err)
		return now + time.Minute.Milliseconds()
	}
	lg.Old = keep
	data, _ := json.Marshal(lg)
	if err := m.cfg.Store.App(app).SaveValue(ctx, keyBotLogin, data); err != nil {
		return now + time.Minute.Milliseconds()
	}
	if len(gone) > 0 {
		m.log.Info("deleted RabbitMQ users replaced by rotate_credentials", "app", app, "users", len(gone))
	}
	return nextExpiry(keep)
}

func nextExpiry(old []oldUser) int64 {
	var next int64
	for _, o := range old {
		if next == 0 || o.Until < next {
			next = o.Until
		}
	}
	return next
}

// bootstrapPassword is BOOTSTRAP_PASSWORD, or the saved generated one.
func bootstrapPassword(ctx context.Context, cfg BotsConfig) (string, error) {
	if cfg.BootstrapPassword != "" {
		return cfg.BootstrapPassword, nil
	}
	sealed, ok, err := cfg.Store.LoadValue(ctx, KeyBootstrapPassword)
	if err != nil {
		return "", err
	}
	if ok {
		b, err := cfg.Box.Open(BootstrapPasswordLabel, sealed)
		if err != nil {
			return "", fmt.Errorf("the saved bootstrap password: %w", err)
		}
		return string(b), nil
	}
	password := randomPassword()
	if err := cfg.Store.SaveValue(ctx, KeyBootstrapPassword, cfg.Box.Seal(BootstrapPasswordLabel, []byte(password))); err != nil {
		return "", err
	}
	cfg.Logger.Info("generated the bootstrap password; `dgw join-info` shows it")
	return password, nil
}

// shortHash identifies a reply address in logs.
func shortHash(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:6])
}

// joinLimiter slows down wrong join keys: joinFailsPerKey a minute per
// reply address, then that address is refused for a minute; beyond
// joinFailsGlobal failures a minute overall, each failure's reply waits
// joinFailDelay. Correct keys are never refused for others' failures.
type joinLimiter struct {
	fails  map[string][]time.Time
	until  map[string]time.Time
	global []time.Time
}

func (l *joinLimiter) refused(key string, now time.Time) (time.Duration, bool) {
	if u, ok := l.until[key]; ok && now.Before(u) {
		return u.Sub(now), true
	}
	return 0, false
}

func (l *joinLimiter) fail(key string, now time.Time) time.Duration {
	l.fails[key] = append(recent(l.fails[key], now), now)
	if len(l.fails[key]) >= joinFailsPerKey {
		l.until[key] = now.Add(joinFailWindow)
		delete(l.fails, key)
	}
	l.global = append(recent(l.global, now), now)
	if len(l.global) > joinFailsGlobal {
		return joinFailDelay
	}
	return 0
}

func (l *joinLimiter) prune(now time.Time) {
	for k, v := range l.fails {
		if v = recent(v, now); len(v) == 0 {
			delete(l.fails, k)
		} else {
			l.fails[k] = v
		}
	}
	for k, u := range l.until {
		if !now.Before(u) {
			delete(l.until, k)
		}
	}
	l.global = recent(l.global, now)
}

func recent(ts []time.Time, now time.Time) []time.Time {
	i := 0
	for i < len(ts) && now.Sub(ts[i]) >= joinFailWindow {
		i++
	}
	return ts[i:]
}

// requester brings control requests to the manager and sends the replies.
type requester interface {
	run(ctx context.Context)
	ready() bool
	send(ctx context.Context, replyTo, corr, typ string, body []byte) error
}

// linkRequests is TRANSPORT=gateway: requests come from link connections.
type linkRequests struct{ *link.Server }

func (linkRequests) run(context.Context) {}
func (linkRequests) ready() bool         { return true }
func (l linkRequests) send(ctx context.Context, conn, id, typ string, body []byte) error {
	return l.Send(ctx, conn, id, typ, body)
}

func (r *rpcConn) ready() bool { return r.connected.Load() }

// rpcConn consumes control requests (in the bootstrap vhost, or AMQP_URL's
// with ISOLATION=prefix) and publishes replies, reconnecting as needed.
type rpcConn struct {
	endpoint  broker.Endpoint
	log       *slog.Logger
	post      func(inbound)
	connected atomic.Bool
	mu        sync.Mutex
	ch        *amqp.Channel
}

func (r *rpcConn) run(ctx context.Context) {
	failures := 0
	for {
		healthy, err := r.serve(ctx)
		r.connected.Store(false)
		if ctx.Err() != nil {
			return
		}
		if healthy {
			failures = 0
		}
		failures++
		wait := min(15*time.Second, 200*time.Millisecond<<min(failures-1, 16))
		wait = wait/2 + rand.N(wait/2+1)
		r.log.Warn("control disconnected from RabbitMQ; retrying", "in", wait.Round(time.Millisecond), "err", err)
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return
		}
	}
}

func (r *rpcConn) serve(ctx context.Context) (bool, error) {
	conn, err := amqp.DialConfig(r.endpoint.URL, amqp.Config{Properties: amqp.Table{"connection_name": "dgw control"}})
	if err != nil {
		return false, err
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return false, err
	}
	n := r.endpoint.Names
	if err := broker.DeclareExchanges(ch, n, broker.ControlExchange(n)); err != nil {
		return false, err
	}
	q := n.ControlQueue()
	// Requests are answered within seconds or not at all.
	if _, err := ch.QueueDeclare(q, true, false, false, false, amqp.Table{"x-message-ttl": int64(30000)}); err != nil {
		return false, err
	}
	if err := ch.QueueBind(q, broker.ControlKey, n.Control(), false, nil); err != nil {
		return false, err
	}
	if err := ch.Qos(100, 0, false); err != nil {
		return false, err
	}
	deliveries, err := ch.Consume(q, "", true, true, false, false, nil)
	if err != nil {
		return false, err
	}
	r.mu.Lock()
	r.ch = ch
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.ch = nil
		r.mu.Unlock()
	}()
	r.connected.Store(true)
	r.log.Info("control ready for bots", "queue", q)
	closed := conn.NotifyClose(make(chan *amqp.Error, 1))
	for {
		select {
		case <-ctx.Done():
			return true, nil
		case e := <-closed:
			if e == nil {
				return true, errors.New("connection closed")
			}
			return true, e
		case d, ok := <-deliveries:
			if !ok {
				return true, errors.New("request channel closed")
			}
			r.post(inbound{body: d.Body, replyTo: d.ReplyTo, corr: d.CorrelationId})
		}
	}
}

// send publishes a reply or member chunk to a reply address.
func (r *rpcConn) send(ctx context.Context, replyTo, corr, typ string, body []byte) error {
	r.mu.Lock()
	ch := r.ch
	r.mu.Unlock()
	if ch == nil {
		return errors.New("control is not connected to RabbitMQ")
	}
	return ch.PublishWithContext(ctx, "", replyTo, false, false, amqp.Publishing{
		ContentType: "application/json", CorrelationId: corr, Type: typ, Body: body,
	})
}
