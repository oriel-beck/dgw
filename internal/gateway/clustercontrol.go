package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/cluster"
	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/discord"
	"github.com/oriel-beck/dgw/internal/store"
)

// ControlConfig configures the control role of a cluster (dgw control).
type ControlConfig struct {
	// Bots is the bot manager's config, as for dgw all. Bots.Store is
	// PostgreSQL. Bots.Bot.RESTURL is the rest processes' address handed
	// to instances; Bots.Bot.RESTListen serves health and metrics.
	Bots BotsConfig
	// ID names this process (lease holder, bus queue).
	ID string
	// WorkerTimeout: a worker silent that long has died (default 15s).
	// AssignInterval is how often shards are assigned (default 1s).
	WorkerTimeout, AssignInterval time.Duration
	// Lease timings (tests shorten them).
	LeaseTTL, LeaseRenew time.Duration
}

// RunControl runs a control process until ctx ends: active while it holds
// the control lease, a standby otherwise.
func RunControl(ctx context.Context, cfg ControlConfig) error {
	cl, ok := cfg.Bots.Store.(store.Cluster)
	if !ok {
		return errors.New("dgw control: the store must be PostgreSQL")
	}
	if cfg.WorkerTimeout <= 0 {
		cfg.WorkerTimeout = 15 * time.Second
	}
	if cfg.AssignInterval <= 0 {
		cfg.AssignInterval = time.Second
	}
	if cfg.Bots.Bot.Namespace == "" {
		cfg.Bots.Bot.Namespace = "dgw"
	}
	log := cfg.Bots.Logger
	if log == nil {
		log = slog.Default()
	}
	log = log.With("control", cfg.ID)
	cfg.Bots.Logger = log
	// A standby serves the health endpoints itself; the active process
	// serves them (with the REST proxy's) from the bot manager.
	standby := startStandbyHealth(cfg.Bots.Bot.RESTListen, log)
	defer func() { standby.stop() }()
	return cluster.RunActive(ctx, cluster.ActiveConfig{Store: cl, Name: "control", Holder: cfg.ID,
		TTL: cfg.LeaseTTL, Renew: cfg.LeaseRenew, Logger: log},
		func(ctx context.Context) error {
			standby.stop()
			defer func() { standby = startStandbyHealth(cfg.Bots.Bot.RESTListen, log) }()
			return runActiveControl(ctx, cfg, cl, log)
		})
}

// viaRESTRole calls the rest role until it answers for the bot: right
// after a bot joins, the active rest process may not serve it yet (it
// picks joined bots up within seconds), and during a rest failover nothing
// answers. Answers from Discord, errors included, are returned.
func viaRESTRole[T any](ctx context.Context, log *slog.Logger, call func() (T, error)) (T, error) {
	wait := 200 * time.Millisecond
	warned := time.Now()
	for {
		v, err := call()
		var ae *discord.APIError
		if err == nil || errors.As(err, &ae) && !ae.Local || ctx.Err() != nil {
			return v, err
		}
		if time.Since(warned) > 15*time.Second {
			log.Warn("the rest role does not answer for the bot yet (check REST_URL and the rest processes)", "err", err)
			warned = time.Now()
		}
		select {
		case <-ctx.Done():
			return v, ctx.Err()
		case <-time.After(wait):
		}
		wait = min(2*wait, 2*time.Second)
	}
}

// standbyHealth serves /healthz and /readyz for a standby control
// process: ready (it is doing its job, waiting to take over), with
// standby set.
type standbyHealth struct{ srv *http.Server }

func startStandbyHealth(listen string, log *slog.Logger) *standbyHealth {
	if listen == "" {
		return &standbyHealth{}
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		log.Warn("standby: cannot serve the health endpoints", "listen", listen, "err", err)
		return &standbyHealth{}
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(Readiness{Ready: true, ShardsReady: "0/0", Broker: true, Token: true, Standby: true})
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	return &standbyHealth{srv: srv}
}

// stop closes the listener at once (the active side binds the address
// next).
func (h *standbyHealth) stop() {
	if h.srv != nil {
		_ = h.srv.Close()
		h.srv = nil
	}
}

// clusterControl is the active control process.
type clusterControl struct {
	cfg ControlConfig
	cl  store.Cluster
	bus *cluster.Bus
	log *slog.Logger

	mu   sync.Mutex
	bots map[uint64]*controlBot

	dbUpSince time.Time
	roomWarn  time.Time
}

// controlBot is one bot's control side.
type controlBot struct {
	app      uint64
	count    int
	ctl      *control.Server
	limiter  *IdentifyLimiter
	budget   *loginBudget
	fleet    *remoteFleet
	rejected chan struct{}
	once     sync.Once

	mu      sync.Mutex
	permits map[string]func()
}

func runActiveControl(ctx context.Context, cfg ControlConfig, cl store.Cluster, log *slog.Logger) error {
	cc := &clusterControl{cfg: cfg, cl: cl, log: log, bots: map[uint64]*controlBot{}}
	cc.bus = cluster.NewBus(cluster.BusConfig{URL: cfg.Bots.Bot.AMQPURL, Namespace: cfg.Bots.Bot.Namespace,
		ID: cfg.ID, Handler: cc.handle, Logger: log})
	busCtx, stopBus := context.WithCancel(context.Background())
	busDone := make(chan struct{})
	go func() {
		defer close(busDone)
		cc.bus.Run(busCtx)
	}()
	defer func() { stopBus(); <-busDone }()
	// The control key: the previous active process may still hold it
	// until RabbitMQ notices its connection is gone.
	for {
		select {
		case <-cc.bus.Ready():
		case <-ctx.Done():
			return nil
		}
		err := cc.bus.Serve(ctx, cluster.ControlKey)
		if err == nil {
			break
		}
		log.Warn("waiting to serve the control key", "err", err)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
		}
	}
	defer cc.bus.StopServing(cluster.ControlKey)

	assignDone := make(chan struct{})
	go func() {
		defer close(assignDone)
		t := time.NewTicker(cfg.AssignInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				cc.assign(ctx)
			}
		}
	}()
	defer func() { <-assignDone }()

	bcfg := cfg.Bots
	bcfg.runner = cc.runBot
	return RunBots(ctx, bcfg)
}

// runBot is one bot's control side: registrations, intents and login
// permits here, its shards on the workers.
func (cc *clusterControl) runBot(ctx context.Context, cfg Config) error {
	log := cfg.Logger
	appID := cfg.app
	if appID == 0 {
		return errors.New("cluster control: the bot's application ID is unknown")
	}
	if cfg.onApp != nil {
		cfg.onApp(appID)
	}
	st := cfg.Store.App(appID)
	// Discord is reached through the rest role (REST_URL), with the bot's
	// REST secret like any instance, so one process counts its limits.
	secret, err := generatedSecret(ctx, st, cfg.box, appID)
	if err != nil {
		return fmt.Errorf("REST proxy secret: %w", err)
	}
	api := &discord.Client{BaseURL: cfg.RESTURL, Token: secret, HTTP: &http.Client{Timeout: 30 * time.Second}}
	gb, err := viaRESTRole(ctx, log, func() (discord.GatewayBot, error) { return api.GatewayBot(ctx) })
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		if rejected(err) {
			return errTokenRejected
		}
		return fmt.Errorf("GET /gateway/bot: %w", err)
	}
	app := discord.Application{ID: strconv.FormatUint(appID, 10)}
	log = log.With("app", app.ID)
	if !cfg.NoCache {
		cfg.Intents |= guildsIntent // the cache needs the guild events
	}

	var info cluster.BotInfo
	if raw, ok, err := st.LoadValue(ctx, cluster.KeyBotInfo); err != nil {
		return err
	} else if ok {
		_ = json.Unmarshal(raw, &info)
	}
	count := cfg.Shards
	if count <= 0 {
		count = info.Shards
	}
	if count <= 0 {
		states, err := st.LoadShards(ctx)
		if err != nil {
			return err
		}
		for _, s := range states {
			count = max(count, s.ShardCount)
		}
	}
	if count <= 0 {
		count = max(1, gb.Shards)
	}
	if cfg.AutoReshard {
		log.Warn("AUTO_RESHARD is not supported in cluster mode yet; the shard count stays", "shards", count)
	}

	names := broker.Names{Namespace: cfg.Namespace}
	bot := broker.Endpoint{URL: cfg.AMQPURL, Names: names}
	if cfg.Broker != nil {
		if bot, err = cfg.Broker(ctx, appID); err != nil {
			return fmt.Errorf("the bot's RabbitMQ endpoint: %w", err)
		}
	}
	budget := &loginBudget{store: st, log: log}
	budget.set(gb.SessionStartLimit)
	limiter := NewIdentifyLimiter(gb.SessionStartLimit.MaxConcurrency, cfg.IdentifyInterval)
	limiter.HoldUntil(lastLogin(ctx, st))
	fleet := &remoteFleet{cc: cc, app: appID, count: count, log: log}

	ccfg := control.Config{AMQPURL: cfg.AMQPURL, Names: names, Bot: bot, Store: st, Intents: cfg.Intents,
		Allowed: cfg.AllowedIntents, Policy: cfg.IntentPolicy, Fleet: fleet, Commands: fleet,
		AppIntents: func(ctx context.Context) (uint64, error) {
			app, err := api.Application(ctx)
			if err != nil {
				return 0, err
			}
			return app.PrivilegedIntents(), nil
		},
		IdentifyInterval: cfg.IdentifyInterval, RestURL: cfg.RESTURL, RestSecret: secret,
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
		ShardsReady: fleet.ready, Logger: log}
	if cfg.Control != nil {
		cfg.Control(&ccfg)
	}
	ctl, err := control.New(ctx, ccfg)
	if err != nil {
		return err
	}
	cb := &controlBot{app: appID, count: count, ctl: ctl, limiter: limiter, budget: budget, fleet: fleet,
		rejected: make(chan struct{}), permits: map[string]func(){}}
	saveInfo := func(intents uint64) error {
		raw, _ := json.Marshal(cluster.BotInfo{GatewayURL: gb.URL, Shards: count, Intents: intents})
		return st.SaveValue(ctx, cluster.KeyBotInfo, raw)
	}
	intents := ctl.Desired()
	if err := saveInfo(intents); err != nil {
		return err
	}
	cc.mu.Lock()
	cc.bots[appID] = cb
	cc.mu.Unlock()
	defer func() {
		cc.mu.Lock()
		if cc.bots[appID] == cb {
			delete(cc.bots, appID)
		}
		cc.mu.Unlock()
	}()
	log.Info("bot ready in the cluster", "shards", count, "intents", intents)

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	ctlDone := make(chan struct{})
	go func() {
		defer close(ctlDone)
		_ = ctl.Run(runCtx)
	}()
	defer func() { cancel(); <-ctlDone }()
	go fleet.refresh(runCtx)

	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			// Control stops or restarts the bot: its shards keep running
			// on the workers.
			return nil
		case <-cfg.leave:
			cc.endBot(appID)
			return nil
		case <-cb.rejected:
			if cfg.stopOnRejectedToken {
				cc.endBot(appID)
				return errTokenRejected
			}
		case <-t.C:
			if d := ctl.DesiredNow(); d != 0 && d != intents {
				if err := saveInfo(d); err == nil {
					intents = d
				}
			}
		}
	}
}

// endBot closes the bot's sessions for good and removes its assignments.
func (cc *clusterControl) endBot(app uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := cc.cl.DeleteAssignments(ctx, app); err != nil {
		cc.log.Warn("could not remove the bot's assignments", "app", app, "err", err)
	}
	for w := range cc.workersOf(ctx, app) {
		if err := cc.bus.Call(ctx, w, cluster.TypeEnd, cluster.AppRequest{App: app}, nil); err != nil {
			cc.log.Warn("could not end the bot's sessions on a worker", "app", app, "worker", w, "err", err)
		}
	}
}

// workersOf returns the workers holding shard leases of app, with the
// shards they hold.
func (cc *clusterControl) workersOf(ctx context.Context, app uint64) map[string][]int {
	out := map[string][]int{}
	ls, err := cc.cl.Leases(ctx, store.ShardLeasePrefix(app))
	if err != nil {
		return out
	}
	for _, l := range ls {
		var count, id int
		if _, err := fmt.Sscanf(l.Name[len(store.ShardLeasePrefix(app)):], "%d:%d", &count, &id); err == nil {
			out[l.Holder] = append(out[l.Holder], id)
		}
	}
	return out
}

// handle answers the workers.
func (cc *clusterControl) handle(ctx context.Context, typ string, body json.RawMessage) (any, error) {
	switch typ {
	case cluster.TypePermit:
		var r cluster.PermitRequest
		if err := json.Unmarshal(body, &r); err != nil {
			return nil, err
		}
		cb := cc.bot(r.App)
		if cb == nil {
			time.Sleep(time.Second)
			return cluster.PermitReply{Retry: true}, nil
		}
		wctx, cancel := context.WithTimeout(ctx, 45*time.Second)
		defer cancel()
		done, err := cb.limiter.Wait(wctx, r.Shard)
		if err != nil {
			return cluster.PermitReply{Retry: true}, nil
		}
		cb.budget.spend(ctx)
		raw := make([]byte, 8)
		_, _ = rand.Read(raw)
		id := hex.EncodeToString(raw)
		var once sync.Once
		finish := func() {
			once.Do(func() {
				done()
				cb.budget.sent(context.Background())
			})
		}
		cb.mu.Lock()
		cb.permits[id] = finish
		cb.mu.Unlock()
		// A worker that never reports back frees the bucket anyway.
		time.AfterFunc(30*time.Second, func() {
			cb.mu.Lock()
			delete(cb.permits, id)
			cb.mu.Unlock()
			finish()
		})
		return cluster.PermitReply{ID: id}, nil
	case cluster.TypeIdentified:
		var n cluster.IdentifiedNote
		if err := json.Unmarshal(body, &n); err != nil {
			return nil, err
		}
		cc.mu.Lock()
		bots := make([]*controlBot, 0, len(cc.bots))
		for _, cb := range cc.bots {
			bots = append(bots, cb)
		}
		cc.mu.Unlock()
		for _, cb := range bots {
			cb.mu.Lock()
			f := cb.permits[n.ID]
			delete(cb.permits, n.ID)
			cb.mu.Unlock()
			if f != nil {
				f()
			}
		}
		return nil, nil
	case cluster.TypeChunk:
		var n cluster.ChunkNote
		if err := json.Unmarshal(body, &n); err != nil {
			return nil, err
		}
		if cb := cc.bot(n.App); cb != nil {
			cb.ctl.OnChunk(n.Data)
		}
		return nil, nil
	case cluster.TypeShardFailed:
		var n cluster.ShardFailedNote
		if err := json.Unmarshal(body, &n); err != nil {
			return nil, err
		}
		cc.log.Error("Discord refused a shard", "app", n.App, "shard", n.Shard, "code", n.Code, "err", n.Message)
		if cb := cc.bot(n.App); cb != nil && n.Code == 4004 {
			cb.once.Do(func() { close(cb.rejected) })
		}
		return nil, nil
	}
	return nil, fmt.Errorf("unknown call %q", typ)
}

func (cc *clusterControl) bot(app uint64) *controlBot {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	return cc.bots[app]
}

// assign gives every shard of every running bot a live worker, spreading
// them evenly, and moves one shard per bot per round from the busiest
// worker to the idlest while they differ by more than one.
func (cc *clusterControl) assign(ctx context.Context) {
	workers, err := cc.cl.Workers(ctx)
	if err != nil {
		cc.dbUpSince = time.Time{}
		return
	}
	now := time.Now()
	if cc.dbUpSince.IsZero() {
		cc.dbUpSince = now
	}
	// Right after the database comes back (or control starts), workers
	// have not reported yet: none counts as dead until they had time to.
	grace := now.Sub(cc.dbUpSince) < cc.cfg.WorkerTimeout
	capacity := map[string]int{}
	var ids []string
	maxCap, totalCap := 0, 0
	for _, w := range workers {
		if !grace && w.Age > 10*time.Minute {
			_ = cc.cl.DeleteWorker(ctx, w.ID) // long gone
			continue
		}
		if grace || w.Age < cc.cfg.WorkerTimeout {
			capacity[w.ID] = w.Capacity
			ids = append(ids, w.ID)
			maxCap = max(maxCap, w.Capacity)
			totalCap += w.Capacity
		}
	}
	sort.Strings(ids)
	as, err := cc.cl.Assignments(ctx)
	if err != nil {
		return
	}
	cc.mu.Lock()
	bots := map[uint64]int{}
	for app, cb := range cc.bots {
		bots[app] = cb.count
	}
	cc.mu.Unlock()
	load := map[string]int{}
	owners := map[uint64]map[int]string{}
	for _, a := range as {
		count, ok := bots[a.App]
		if ok && a.Count != count {
			continue // an old shard count: dropped below
		}
		if _, live := capacity[a.Worker]; !live {
			continue
		}
		if owners[a.App] == nil {
			owners[a.App] = map[int]string{}
		}
		owners[a.App][a.Shard] = a.Worker
		load[a.Worker]++
	}
	total := 0
	apps := make([]uint64, 0, len(bots))
	for app := range bots {
		apps = append(apps, app)
	}
	sort.Slice(apps, func(i, j int) bool { return apps[i] < apps[j] })
	for _, app := range apps {
		count := bots[app]
		total += count
		if len(ids) == 0 {
			continue
		}
		own := owners[app]
		if own == nil {
			own = map[int]string{}
		}
		changed := false
		for s := 0; s < count; s++ {
			if _, ok := own[s]; ok {
				continue
			}
			w := pickWorker(ids, load, capacity, "")
			own[s] = w
			load[w]++
			changed = true
		}
		// One move per round towards an even spread.
		busiest, idlest := "", ""
		for _, id := range ids {
			if busiest == "" || load[id] > load[busiest] {
				busiest = id
			}
			if idlest == "" || load[id] < load[idlest] {
				idlest = id
			}
		}
		if busiest != idlest && load[busiest]-load[idlest] > 1 && load[idlest] < capacity[idlest] {
			for s := 0; s < count; s++ {
				if own[s] == busiest {
					own[s] = idlest
					load[busiest]--
					load[idlest]++
					changed = true
					break
				}
			}
		}
		if changed || len(own) != countAssigned(as, app, count) {
			if err := cc.cl.SaveAssignments(ctx, app, count, own); err != nil {
				cc.log.Warn("saving shard assignments failed", "app", app, "err", err)
			}
		}
	}
	if total > 0 && totalCap-maxCap < total && now.Sub(cc.roomWarn) > time.Minute {
		cc.roomWarn = now
		cc.log.Warn("the workers have no room to take over one failed worker's shards", "shards", total,
			"capacity", totalCap, "largest_worker", maxCap, "workers", len(ids))
	}
}

func countAssigned(as []store.Assignment, app uint64, count int) int {
	n := 0
	for _, a := range as {
		if a.App == app {
			if a.Count != count {
				return -1 // replace an old count's
			}
			n++
		}
	}
	return n
}

// pickWorker returns the least loaded worker with room (or, if none has
// room, the least loaded).
func pickWorker(ids []string, load, capacity map[string]int, not string) string {
	best, bestFull := "", ""
	for _, id := range ids {
		if id == not {
			continue
		}
		if load[id] < capacity[id] && (best == "" || load[id] < load[best]) {
			best = id
		}
		if bestFull == "" || load[id] < load[bestFull] {
			bestFull = id
		}
	}
	if best != "" {
		return best
	}
	return bestFull
}

// remoteFleet is a bot's shards on the workers, as control's Fleet and
// Commander.
type remoteFleet struct {
	cc    *clusterControl
	app   uint64
	count int
	log   *slog.Logger

	mu     sync.Mutex
	shards map[int]cluster.ShardInfo
	owner  map[int]string
}

// refresh keeps the shards' state current for ShardsReady.
func (f *remoteFleet) refresh(ctx context.Context) {
	for {
		f.query(ctx)
		select {
		case <-ctx.Done():
			return
		case <-time.After(2 * time.Second):
		}
	}
}

// query asks the workers holding the bot's shard leases about them.
func (f *remoteFleet) query(ctx context.Context) map[int]cluster.ShardInfo {
	qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	shards := map[int]cluster.ShardInfo{}
	owner := map[int]string{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for w := range f.cc.workersOf(qctx, f.app) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var rep cluster.ShardsReply
			if err := f.cc.bus.Call(qctx, w, cluster.TypeShards, cluster.AppRequest{App: f.app}, &rep); err != nil {
				return
			}
			mu.Lock()
			for id, s := range rep.Shards {
				if s.Count == f.count {
					shards[id], owner[id] = s, w
				}
			}
			mu.Unlock()
		}()
	}
	wg.Wait()
	f.mu.Lock()
	f.shards, f.owner = shards, owner
	f.mu.Unlock()
	return shards
}

func (f *remoteFleet) ready() (int, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, s := range f.shards {
		if s.Connected {
			n++
		}
	}
	return n, f.count
}

// ShardIntents implements control.Fleet.
func (f *remoteFleet) ShardIntents() map[int]uint64 {
	out := map[int]uint64{}
	for id, s := range f.query(context.Background()) {
		out[id] = s.Intents
	}
	return out
}

func (f *remoteFleet) ownerOf(id int) (string, error) {
	f.mu.Lock()
	w, ok := f.owner[id]
	f.mu.Unlock()
	if ok {
		return w, nil
	}
	f.query(context.Background())
	f.mu.Lock()
	defer f.mu.Unlock()
	if w, ok := f.owner[id]; ok {
		return w, nil
	}
	return "", fmt.Errorf("shard %d is not running on any worker", id)
}

// Handover implements control.Fleet.
func (f *remoteFleet) Handover(ctx context.Context, id int, intents uint64) error {
	w, err := f.ownerOf(id)
	if err != nil {
		return err
	}
	return f.cc.bus.Call(ctx, w, cluster.TypeHandover, cluster.HandoverRequest{App: f.app, Shard: id, Intents: intents}, nil)
}

// ShardIDs implements control.Commander.
func (f *remoteFleet) ShardIDs() []int {
	ids := make([]int, f.count)
	for i := range ids {
		ids[i] = i
	}
	return ids
}

// GuildShard implements control.Commander.
func (f *remoteFleet) GuildShard(guild uint64) int { return int((guild >> 22) % uint64(f.count)) }

// Send implements control.Commander.
func (f *remoteFleet) Send(ctx context.Context, id, op int, d json.RawMessage) error {
	w, err := f.ownerOf(id)
	if err != nil {
		return err
	}
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return f.cc.bus.Call(cctx, w, cluster.TypeSend, cluster.SendRequest{App: f.app, Shard: id, Op: op, D: d}, nil)
}
