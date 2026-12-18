package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/cache"
	"github.com/oriel-beck/dgw/internal/cluster"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/shard"
	"github.com/oriel-beck/dgw/internal/store"
)

// WorkerConfig configures a gateway worker (dgw gateway): a process that
// runs the shards control assigns to it, each while it holds the shard's
// lease.
type WorkerConfig struct {
	// ID names the worker (its lease holder name and bus queue); Capacity
	// is how many shards it can hold.
	ID       string
	Capacity int
	// Store is PostgreSQL (it must be a store.Cluster).
	Store store.Store
	// Redis holds the guild cache. Nil with NoCache.
	Redis   valkey.Client
	NoCache bool
	// AMQPURL is dgw's own RabbitMQ login; Namespace and Isolation as for
	// the bot manager.
	AMQPURL, Namespace, Isolation string
	// Box opens the stored bot tokens (TOKEN_KEY).
	Box *joinkey.Box

	// Timings. Defaults: the lease's (30s, renewed every 10s), Heartbeat
	// 5s, Poll (assignments) 1s, SaveInterval 1s, ShutdownTimeout 10s,
	// FailBackoff (after Discord refused a shard) 30s.
	LeaseTTL, LeaseRenew          time.Duration
	Heartbeat, Poll, SaveInterval time.Duration
	ShutdownTimeout, FailBackoff  time.Duration
	MaxPendingBytes, QueueBytes   int
	Session                       func(*session.Config)
	Shard                         func(*shard.Config)
	Logger                        *slog.Logger
}

type shardKey struct {
	app       uint64
	count, id int
}

func (k shardKey) String() string {
	return fmt.Sprintf("%d/%d/%d", k.app, k.count, k.id)
}

type worker struct {
	cfg WorkerConfig
	cl  store.Cluster
	bus *cluster.Bus
	log *slog.Logger
	// runCtx outlives the caller's context: shards stop through their own
	// cancel (a planned stop saves them first).
	runCtx context.Context

	mu       sync.Mutex
	bots     map[uint64]*workerBot
	shards   map[shardKey]*workerShard
	failed   map[shardKey]time.Time // backoff after a refused shard
	stopping bool
	wg       sync.WaitGroup
}

type workerBot struct {
	app      uint64
	token    string
	st       store.Store
	cache    cache.Cache
	redis    *cache.Redis // nil with NoCache
	memory   *cache.Memory
	pub      *broker.Publisher
	endpoint broker.Endpoint
	running  int // shards using it

	flushMu sync.Mutex // one flush at a time keeps writes in order
	mu      sync.Mutex
	nonces  map[string]time.Time // member requests control sent
	saved   map[int]store.ShardState
}

type workerShard struct {
	key   shardKey
	bot   *workerBot
	lease *cluster.Lease
	sh    *shard.Shard
	stop  context.CancelFunc
	done  chan struct{}
	// why it stops: planned (save and release), lost (another worker has
	// it: neither), ended (the bot left: forget the session).
	planned, lost, ended bool
}

// RunWorker runs a gateway worker until ctx ends, then stops its shards
// as a planned move (wait for confirms, save, release the leases) so other
// workers resume them without a login.
func RunWorker(ctx context.Context, cfg WorkerConfig) error {
	cl, ok := cfg.Store.(store.Cluster)
	if !ok {
		return errors.New("gateway worker: the store must be PostgreSQL")
	}
	if cfg.ID == "" {
		return errors.New("gateway worker: no ID")
	}
	if cfg.Capacity <= 0 {
		cfg.Capacity = 16
	}
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&cfg.LeaseTTL, cluster.LeaseTTL)
	def(&cfg.LeaseRenew, cluster.LeaseRenew)
	def(&cfg.Heartbeat, 5*time.Second)
	def(&cfg.Poll, time.Second)
	def(&cfg.SaveInterval, time.Second)
	def(&cfg.ShutdownTimeout, 10*time.Second)
	def(&cfg.FailBackoff, 30*time.Second)
	if cfg.Namespace == "" {
		cfg.Namespace = "dgw"
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	log := cfg.Logger.With("worker", cfg.ID)
	runCtx, stopAll := context.WithCancel(context.Background())
	defer stopAll()
	w := &worker{cfg: cfg, cl: cl, log: log, runCtx: runCtx, bots: map[uint64]*workerBot{},
		shards: map[shardKey]*workerShard{}, failed: map[shardKey]time.Time{}}
	w.bus = cluster.NewBus(cluster.BusConfig{URL: cfg.AMQPURL, Namespace: cfg.Namespace, ID: cfg.ID,
		Handler: w.handle, Logger: log})
	busDone := make(chan struct{})
	go func() {
		defer close(busDone)
		w.bus.Run(runCtx)
	}()
	defer func() { stopAll(); <-busDone }()

	log.Info("gateway worker starting", "capacity", cfg.Capacity)
	w.heartbeat(ctx)
	poll := time.NewTicker(cfg.Poll)
	defer poll.Stop()
	renew := time.NewTicker(cfg.LeaseRenew)
	defer renew.Stop()
	save := time.NewTicker(cfg.SaveInterval)
	defer save.Stop()
	beat := time.NewTicker(cfg.Heartbeat)
	defer beat.Stop()
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case <-poll.C:
			w.reconcile(ctx)
		case <-renew.C:
			w.renew(ctx)
		case <-save.C:
			w.save(ctx)
		case <-beat.C:
			w.heartbeat(ctx)
		}
	}

	// Shutdown: a planned move of every shard. The leases are renewed
	// until the shards are saved and released.
	log.Info("gateway worker stopping: handing its shards over")
	w.mu.Lock()
	w.stopping = true
	for _, ws := range w.shards {
		ws.planned = true
		ws.stop()
	}
	w.mu.Unlock()
	stopped := make(chan struct{})
	go func() { w.wg.Wait(); close(stopped) }()
	for waiting := true; waiting; {
		select {
		case <-stopped:
			waiting = false
		case <-renew.C:
			w.renew(runCtx)
		}
	}
	delCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cl.DeleteWorker(delCtx, cfg.ID); err != nil {
		log.Warn("could not remove the worker from the database; control notices it is gone after a while", "err", err)
	}
	log.Info("gateway worker stopped")
	return nil
}

func (w *worker) heartbeat(ctx context.Context) {
	host, _ := os.Hostname()
	info, _ := json.Marshal(map[string]any{"host": host, "pid": os.Getpid()})
	if err := w.cl.SaveWorker(ctx, w.cfg.ID, w.cfg.Capacity, info); err != nil && ctx.Err() == nil {
		w.log.Warn("cannot report to the database; open sessions keep running", "err", err)
	}
}

// reconcile starts the shards assigned to this worker and stops (as a
// planned move) those assigned elsewhere.
func (w *worker) reconcile(ctx context.Context) {
	as, err := w.cl.Assignments(ctx)
	if err != nil {
		return // the database is unreachable: keep everything as it is
	}
	want := map[shardKey]bool{}
	for _, a := range as {
		if a.Worker == w.cfg.ID {
			want[shardKey{a.App, a.Count, a.Shard}] = true
		}
	}
	w.mu.Lock()
	var start []shardKey
	now := time.Now()
	for k := range want {
		if _, ok := w.shards[k]; !ok && now.After(w.failed[k]) {
			start = append(start, k)
		}
	}
	for k, ws := range w.shards {
		if !want[k] && !ws.planned && !ws.lost && !ws.ended {
			w.log.Info("shard assigned elsewhere: handing it over", "shard", k.String())
			ws.planned = true
			ws.stop()
		}
	}
	w.mu.Unlock()
	for _, k := range start {
		if ctx.Err() != nil {
			return
		}
		w.start(ctx, k)
	}
}

// start takes shard k's lease and runs it.
func (w *worker) start(ctx context.Context, k shardKey) {
	lease := cluster.NewLease(w.cl, store.ShardLease(k.app, k.count, k.id), w.cfg.ID, w.cfg.LeaseTTL, nil)
	ok, err := lease.Acquire(ctx)
	if err != nil || !ok {
		return // held elsewhere still (it expires or is released), or no database
	}
	release := func() {
		rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = lease.Release(rctx)
	}
	log := w.log.With("app", k.app, "shard", k.id, "shard_count", k.count)
	w.mu.Lock()
	if w.stopping {
		w.mu.Unlock()
		release()
		return
	}
	b, err := w.botLocked(ctx, k.app)
	if err != nil {
		w.failed[k] = time.Now().Add(w.cfg.FailBackoff)
		w.mu.Unlock()
		log.Error("cannot run the shard", "err", err)
		release()
		return
	}
	b.running++
	w.mu.Unlock()
	fail := func(err error) {
		log.Error("cannot run the shard", "err", err)
		w.mu.Lock()
		w.failed[k] = time.Now().Add(w.cfg.FailBackoff)
		w.releaseBotLocked(b)
		w.mu.Unlock()
		release()
	}

	var info cluster.BotInfo
	raw, ok, err := b.st.LoadValue(ctx, cluster.KeyBotInfo)
	if err == nil && (!ok || json.Unmarshal(raw, &info) != nil) {
		err = errors.New("control has not set the bot up yet")
	}
	if err != nil {
		fail(err)
		return
	}
	epoch := lease.Epoch()
	if b.redis != nil {
		if err := b.redis.Fence(ctx, k.id, k.count, epoch); err != nil {
			fail(err)
			return
		}
		b.redis.SetShardCount(k.count)
	}
	if b.memory != nil {
		b.memory.SetShardWriter(k.id, k.count, epoch)
		if err := b.memory.LoadShard(ctx, k.id, k.count); err != nil {
			fail(fmt.Errorf("load the shard's guilds: %w", err))
			return
		}
	}
	var saved *store.ShardState
	states, err := b.st.LoadShards(ctx)
	if err != nil {
		fail(err)
		return
	}
	for _, s := range states {
		if s.ShardID == k.id && s.ShardCount == k.count {
			s := s
			saved = &s
		}
	}

	sctx, stop := context.WithCancel(w.runCtx)
	ws := &workerShard{key: k, bot: b, lease: lease, stop: stop, done: make(chan struct{})}
	scfg := shard.Config{
		ID: k.id, Count: k.count, Token: b.token, GatewayURL: info.GatewayURL, Intents: info.Intents,
		Names: b.endpoint.Names, Publisher: countingPublisher{b.pub, strconv.FormatUint(k.app, 10)},
		WaitIdentify: w.permit(k), Saved: saved, NextEpoch: w.cfg.Store.NextEpoch, QueueBytes: w.cfg.QueueBytes,
		SaveNew: func(ctx context.Context, s store.ShardState) error {
			if !lease.Valid() {
				return errors.New("the shard's lease is not valid")
			}
			return b.st.SaveShards(ctx, []store.ShardState{s})
		},
		Session: func(c *session.Config) {
			c.WaitConnect = lease.WaitValid
			if w.cfg.Session != nil {
				w.cfg.Session(c)
			}
		},
		Logger: log, State: b.cache, OnChunk: w.onChunk(b, k.id),
	}
	if w.cfg.Shard != nil {
		w.cfg.Shard(&scfg)
	}
	ws.sh = shard.New(scfg)
	w.mu.Lock()
	w.shards[k] = ws
	w.wg.Add(1)
	w.mu.Unlock()
	log.Info("shard started", "lease_epoch", epoch, "resuming", saved != nil)
	go w.run(ws, sctx, log)
}

// run runs a shard and cleans up after it.
func (w *worker) run(ws *workerShard, ctx context.Context, log *slog.Logger) {
	defer w.wg.Done()
	defer close(ws.done)
	err := ws.sh.Run(ctx)
	k, b := ws.key, ws.bot
	w.mu.Lock()
	planned, lost, ended := ws.planned, ws.lost, ws.ended
	w.mu.Unlock()
	bg := context.Background()

	switch {
	case lost:
		log.Warn("shard stopped: another worker took its lease")
	case ended:
		if err := b.st.DeleteShard(bg, k.id, k.count); err != nil {
			log.Warn("could not forget the ended session", "err", err)
		}
	case planned || err == nil:
		// Wait for the confirms, then save what they cover.
		deadline := time.Now().Add(w.cfg.ShutdownTimeout)
		for ws.sh.Unconfirmed() > 0 && time.Now().Before(deadline) {
			time.Sleep(20 * time.Millisecond)
		}
		if n := ws.sh.Unconfirmed(); n > 0 {
			log.Warn("handing the shard over with unconfirmed events; Discord replays them", "unconfirmed", n)
		}
		if ws.lease.Valid() {
			sctx, cancel := context.WithTimeout(bg, 5*time.Second)
			if err := w.flush(sctx, b); err != nil {
				log.Error("saving the guild cache failed; the shard's resume point stays older", "err", err)
			} else if st := ws.sh.State(); st.SessionID != "" {
				if err := b.st.SaveShards(sctx, []store.ShardState{st}); err != nil {
					log.Error("saving the shard failed", "err", err)
				}
			}
			cancel()
		}
		log.Info("shard handed over", "seq", ws.sh.State().Seq)
	default:
		log.Error("shard stopped", "err", err)
		var ce *session.CloseError
		note := cluster.ShardFailedNote{App: k.app, Shard: k.id, Message: err.Error()}
		if errors.As(err, &ce) {
			note.Code = ce.Code
		}
		nctx, cancel := context.WithTimeout(bg, 5*time.Second)
		_ = w.bus.Notify(nctx, cluster.ControlKey, cluster.TypeShardFailed, note)
		cancel()
		w.mu.Lock()
		w.failed[k] = time.Now().Add(w.cfg.FailBackoff)
		w.mu.Unlock()
	}
	if b.memory != nil {
		b.memory.ForgetShard(k.id, k.count)
	}
	if !lost {
		rctx, cancel := context.WithTimeout(bg, 5*time.Second)
		_ = ws.lease.Release(rctx)
		cancel()
	}
	w.mu.Lock()
	delete(w.shards, k)
	b.mu.Lock()
	delete(b.saved, k.id)
	b.mu.Unlock()
	w.releaseBotLocked(b)
	w.mu.Unlock()
}

// renew renews every shard lease; a shard whose lease was taken over
// stops at once, without saving.
func (w *worker) renew(ctx context.Context) {
	w.mu.Lock()
	list := make([]*workerShard, 0, len(w.shards))
	for _, ws := range w.shards {
		list = append(list, ws)
	}
	w.mu.Unlock()
	failed := 0
	for _, ws := range list {
		_, err := ws.lease.Acquire(ctx)
		if errors.Is(err, cluster.ErrLost) {
			w.mu.Lock()
			ws.lost = true
			ws.stop()
			w.mu.Unlock()
		} else if err != nil {
			failed++
		}
	}
	if failed > 0 && ctx.Err() == nil {
		w.log.Warn("cannot renew shard leases; open sessions keep publishing, dropped ones wait", "shards", failed)
	}
}

// save writes the guild cache and then the shards' resume points (see
// saver.save), per bot.
func (w *worker) save(ctx context.Context) {
	w.mu.Lock()
	byBot := map[*workerBot][]*workerShard{}
	for _, ws := range w.shards {
		if !ws.lost && ws.lease.Valid() {
			byBot[ws.bot] = append(byBot[ws.bot], ws)
		}
	}
	w.mu.Unlock()
	for b, list := range byBot {
		var batch []store.ShardState
		b.mu.Lock()
		for _, ws := range list {
			st := ws.sh.State()
			if st.SessionID != "" && st != b.saved[ws.key.id] {
				batch = append(batch, st)
			}
		}
		b.mu.Unlock()
		if err := w.flush(ctx, b); err != nil {
			w.log.Warn("saving the guild cache failed", "app", b.app, "err", err)
			continue
		}
		if len(batch) == 0 {
			continue
		}
		if err := b.st.SaveShards(ctx, batch); err != nil {
			if ctx.Err() == nil {
				w.log.Warn("saving shard sessions failed; retried", "app", b.app, "err", err)
			}
			continue
		}
		b.mu.Lock()
		for _, st := range batch {
			b.saved[st.ShardID] = st
		}
		b.mu.Unlock()
	}
}

func (w *worker) flush(ctx context.Context, b *workerBot) error {
	b.flushMu.Lock()
	defer b.flushMu.Unlock()
	return b.cache.Flush(ctx)
}

// botLocked returns the runtime of bot app, starting it if needed.
func (w *worker) botLocked(ctx context.Context, app uint64) (*workerBot, error) {
	if b := w.bots[app]; b != nil {
		return b, nil
	}
	st := w.cfg.Store.App(app)
	sealed, ok, err := st.LoadValue(ctx, keyBotToken)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, errors.New("no saved token for the bot")
	}
	token, err := w.cfg.Box.Open(tokenLabel(app), sealed)
	if err != nil {
		return nil, fmt.Errorf("open the bot token: %w", err)
	}
	ep, err := BotEndpoint(w.cfg.Isolation, w.cfg.AMQPURL, w.cfg.Namespace, app)
	if err != nil {
		return nil, err
	}
	b := &workerBot{app: app, token: string(token), st: st, endpoint: ep,
		nonces: map[string]time.Time{}, saved: map[int]store.ShardState{}}
	log := w.log.With("app", app)
	switch {
	case w.cfg.NoCache && w.cfg.Redis != nil:
		b.cache = cache.NewSelfOnly(cache.NewRedisSink(w.cfg.Redis, app, log), 0, log)
	case w.cfg.NoCache:
		b.cache = cache.NewSelfOnly(st, 0, log)
	case w.cfg.Redis != nil:
		b.redis = cache.NewRedis(w.cfg.Redis, app, 0, log)
		b.cache, b.memory = b.redis, b.redis.Memory
	default:
		return nil, errors.New("the guild cache needs Redis in a cluster (REDIS_URL, or CACHE=off)")
	}
	b.pub = broker.NewPublisher(broker.PublisherConfig{URL: ep.URL, Names: ep.Names,
		MaxPendingBytes: w.cfg.MaxPendingBytes, Logger: log})
	w.bots[app] = b
	return b, nil
}

// releaseBotLocked stops the bot's runtime once no shard uses it.
func (w *worker) releaseBotLocked(b *workerBot) {
	b.running--
	if b.running > 0 || w.bots[b.app] != b {
		return
	}
	delete(w.bots, b.app)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), w.cfg.ShutdownTimeout)
		defer cancel()
		_ = b.pub.Close(ctx)
	}()
}

// permit asks control for each login of shard k.
func (w *worker) permit(k shardKey) func(ctx context.Context, shardID int) (func(), error) {
	return func(ctx context.Context, _ int) (func(), error) {
		for {
			cctx, cancel := context.WithTimeout(ctx, 60*time.Second)
			var rep cluster.PermitReply
			err := w.bus.Call(cctx, cluster.ControlKey, cluster.TypePermit, cluster.PermitRequest{App: k.app, Shard: k.id}, &rep)
			cancel()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if err != nil {
				w.log.Warn("no login permit from control yet", "app", k.app, "shard", k.id, "err", err)
				select {
				case <-ctx.Done():
					return nil, ctx.Err()
				case <-time.After(2 * time.Second):
				}
				continue
			}
			if rep.Retry {
				continue
			}
			id := rep.ID
			return func() {
				nctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				_ = w.bus.Notify(nctx, cluster.ControlKey, cluster.TypeIdentified, cluster.IdentifiedNote{ID: id})
			}, nil
		}
	}
}

// onChunk passes the member chunks of commands control sent back to it.
func (w *worker) onChunk(b *workerBot, shardID int) func(json.RawMessage) bool {
	return func(data json.RawMessage) bool {
		var c struct {
			Nonce      string `json:"nonce"`
			ChunkIndex int    `json:"chunk_index"`
			ChunkCount int    `json:"chunk_count"`
		}
		if json.Unmarshal(data, &c) != nil || c.Nonce == "" {
			return false
		}
		b.mu.Lock()
		_, ok := b.nonces[c.Nonce]
		if ok && c.ChunkIndex >= c.ChunkCount-1 {
			delete(b.nonces, c.Nonce)
		}
		b.mu.Unlock()
		if !ok {
			return false
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = w.bus.Notify(ctx, cluster.ControlKey, cluster.TypeChunk, cluster.ChunkNote{App: b.app, Shard: shardID, Data: data})
		return true
	}
}

// find returns the running shard id of bot app (of any count).
func (w *worker) find(app uint64, id int) *workerShard {
	w.mu.Lock()
	defer w.mu.Unlock()
	for k, ws := range w.shards {
		if k.app == app && k.id == id && !ws.planned && !ws.lost && !ws.ended {
			return ws
		}
	}
	return nil
}

// handle answers calls from control.
func (w *worker) handle(ctx context.Context, typ string, body json.RawMessage) (any, error) {
	switch typ {
	case cluster.TypeShards:
		var r cluster.AppRequest
		if err := json.Unmarshal(body, &r); err != nil {
			return nil, err
		}
		out := cluster.ShardsReply{Shards: map[int]cluster.ShardInfo{}}
		w.mu.Lock()
		for k, ws := range w.shards {
			if k.app == r.App && !ws.planned && !ws.lost && !ws.ended {
				out.Shards[k.id] = cluster.ShardInfo{Count: k.count, Intents: ws.sh.Intents(),
					Connected: ws.sh.Connected(), Guilds: ws.sh.Guilds()}
			}
		}
		w.mu.Unlock()
		return out, nil
	case cluster.TypeHandover:
		var r cluster.HandoverRequest
		if err := json.Unmarshal(body, &r); err != nil {
			return nil, err
		}
		ws := w.find(r.App, r.Shard)
		if ws == nil {
			return nil, fmt.Errorf("shard %d of bot %d is not on worker %s", r.Shard, r.App, w.cfg.ID)
		}
		return nil, ws.sh.Handover(ctx, r.Intents)
	case cluster.TypeSend:
		var r cluster.SendRequest
		if err := json.Unmarshal(body, &r); err != nil {
			return nil, err
		}
		ws := w.find(r.App, r.Shard)
		if ws == nil {
			return nil, fmt.Errorf("shard %d of bot %d is not on worker %s", r.Shard, r.App, w.cfg.ID)
		}
		if r.Nonce != "" {
			ws.bot.mu.Lock()
			now := time.Now()
			for n, at := range ws.bot.nonces {
				if now.Sub(at) > 2*time.Minute {
					delete(ws.bot.nonces, n)
				}
			}
			ws.bot.nonces[r.Nonce] = now
			ws.bot.mu.Unlock()
		}
		return nil, ws.sh.Send(ctx, r.Op, r.D)
	case cluster.TypeEnd:
		var r cluster.AppRequest
		if err := json.Unmarshal(body, &r); err != nil {
			return nil, err
		}
		w.mu.Lock()
		var ending []*workerShard
		for k, ws := range w.shards {
			if k.app == r.App && !ws.lost {
				ws.ended = true
				ending = append(ending, ws)
			}
		}
		w.mu.Unlock()
		for _, ws := range ending {
			ws.sh.End()
		}
		for _, ws := range ending {
			select {
			case <-ws.done:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return nil, nil
	}
	return nil, fmt.Errorf("unknown call %q", typ)
}
