package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/valkey-io/valkey-go"

	"github.com/oriel-beck/dgw/internal/cache"
	"github.com/oriel-beck/dgw/internal/cluster"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/internal/testutil"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

// workersEnv is gateway workers against a fake control process (it grants
// every login at once), PostgreSQL, Valkey and a fake bot.
type workersEnv struct {
	t       *testing.T
	ns      string
	app     uint64
	st      *store.Postgres
	rdb     valkey.Client
	box     *joinkey.Box
	srv     *fakediscord.Server
	msgs    <-chan amqp.Delivery
	permits atomic.Int32
	chunks  chan cluster.ChunkNote
	failed  chan cluster.ShardFailedNote
	bus     *cluster.Bus
}

func newWorkersEnv(t *testing.T, guilds ...uint64) *workersEnv {
	t.Helper()
	testutil.NeedRabbit(t, rabbit)
	url, app := testutil.RedisApp(t)
	rdb, err := cache.OpenRedis(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rdb.Close)
	tk, _ := joinkey.NewTokenKey()
	box, _ := joinkey.NewBox(tk)
	e := &workersEnv{t: t, ns: fmt.Sprintf("wk%d", botsNS.Add(1)), app: app, rdb: rdb, box: box,
		st:     testutil.NewPostgresDB(t).Open(t).(*store.Postgres),
		chunks: make(chan cluster.ChunkNote, 16), failed: make(chan cluster.ShardFailedNote, 4)}
	var fg []fakediscord.Guild
	for _, g := range guilds {
		fg = append(fg, fakediscord.Guild{ID: g})
	}
	e.srv = fakediscord.New(fakediscord.Config{Token: "token-w", ApplicationID: app, BotUserID: app + 1,
		IdentifyInterval: 10 * time.Millisecond, HeartbeatInterval: time.Second, Guilds: fg})
	t.Cleanup(e.srv.Close)
	ctx := context.Background()
	ast := e.st.App(app)
	if err := ast.SaveValue(ctx, keyBotToken, box.Seal(tokenLabel(app), []byte("token-w"))); err != nil {
		t.Fatal(err)
	}
	info, _ := json.Marshal(cluster.BotInfo{GatewayURL: e.srv.GatewayURL(), Shards: 2, Intents: 1 | 1<<9})
	if err := ast.SaveValue(ctx, cluster.KeyBotInfo, info); err != nil {
		t.Fatal(err)
	}

	// The bot's events, in the prefix namespace {ns}-{app}.
	ep, _ := BotEndpoint(IsolationPrefix, rabbit.URL, e.ns, app)
	conn, err := amqp.Dial(rabbit.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	ch, _ := conn.Channel()
	if err := ch.ExchangeDeclare(ep.Names.Events(), amqp.ExchangeTopic, true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	q, _ := ch.QueueDeclare("", false, true, true, false, nil)
	_ = ch.QueueBind(q.Name, "#", ep.Names.Events(), false, nil)
	e.msgs, _ = ch.Consume(q.Name, "", true, true, false, false, nil)

	// The fake control process.
	var permitMu sync.Mutex
	e.bus = cluster.NewBus(cluster.BusConfig{URL: rabbit.URL, Namespace: e.ns, ID: "testcontrol",
		Handler: func(_ context.Context, typ string, body json.RawMessage) (any, error) {
			switch typ {
			case cluster.TypePermit:
				// Spaced like real control's limiter: the fake refuses
				// logins closer than its identify interval.
				permitMu.Lock()
				time.Sleep(50 * time.Millisecond)
				permitMu.Unlock()
				n := e.permits.Add(1)
				return cluster.PermitReply{ID: strconv.Itoa(int(n))}, nil
			case cluster.TypeChunk:
				var c cluster.ChunkNote
				_ = json.Unmarshal(body, &c)
				e.chunks <- c
			case cluster.TypeShardFailed:
				var f cluster.ShardFailedNote
				_ = json.Unmarshal(body, &f)
				e.failed <- f
			}
			return nil, nil
		}})
	bctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); e.bus.Run(bctx) }()
	t.Cleanup(func() { cancel(); <-done })
	<-e.bus.Ready()
	if err := e.bus.Serve(bctx, cluster.ControlKey); err != nil {
		t.Fatal(err)
	}
	return e
}

// worker starts a worker; stop hands its shards over and waits.
func (e *workersEnv) worker(id string, tweak func(*WorkerConfig)) (stop func()) {
	cfg := WorkerConfig{ID: id, Capacity: 8, Store: e.st, Redis: e.rdb, AMQPURL: rabbit.URL,
		Namespace: e.ns, Isolation: IsolationPrefix, Box: e.box, Poll: 50 * time.Millisecond,
		Heartbeat: 200 * time.Millisecond, SaveInterval: 100 * time.Millisecond, Logger: logger()}
	if tweak != nil {
		tweak(&cfg)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- RunWorker(ctx, cfg) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			if err := <-done; err != nil {
				e.t.Errorf("worker %s: %v", id, err)
			}
		})
	}
	e.t.Cleanup(stop)
	return stop
}

func (e *workersEnv) assign(owners map[int]string) {
	e.t.Helper()
	keyed := map[store.ShardKey]string{}
	for id, w := range owners {
		keyed[store.ShardKey{Shard: id, Count: 2}] = w
	}
	if err := e.st.SaveAssignments(context.Background(), e.app, keyed); err != nil {
		e.t.Fatal(err)
	}
}

func (e *workersEnv) waitFor(what string, cond func() bool) {
	e.t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			e.t.Fatalf("timed out waiting for %s (stats %+v)", what, e.srv.Stats())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// holder returns the worker holding shard id's valid lease ("" if none).
func (e *workersEnv) holder(id int) string {
	ls, _ := e.st.Leases(context.Background(), store.ShardLease(e.app, 2, id))
	for _, l := range ls {
		if l.Valid {
			return l.Holder
		}
	}
	return ""
}

// Shards move between workers with no login and no lost event: a planned
// move (reassigned), then a worker shutting down. Guild state stays in
// Redis for the new owner.
func TestWorkerShardMoves(t *testing.T) {
	// Guild 1<<22 is on shard 1 of 2, 2<<22 on shard 0.
	g1, g0 := uint64(1<<22), uint64(2<<22)
	e := newWorkersEnv(t, g1, g0)
	stop1 := e.worker("w1", nil)
	e.assign(map[int]string{0: "w1", 1: "w1"})
	e.waitFor("both shards on w1", func() bool {
		return connected(e.srv) == 2 && e.holder(0) == "w1" && e.holder(1) == "w1"
	})
	if st := e.srv.Stats(); st.Identifies != 2 || e.permits.Load() != 2 {
		t.Fatalf("identifies %d, permits %d", st.Identifies, e.permits.Load())
	}
	// Both guilds are in Redis, written under the shards' lease epochs.
	reader := cache.NewRedis(e.rdb, e.app, 0, nil)
	e.waitFor("guilds in Redis", func() bool {
		ids, _ := reader.GuildIDs(context.Background(), nil)
		return len(ids) == 2
	})

	m := startMessages(e.srv, []uint64{g0, g1}, 100)
	_ = e.worker("w2", nil)
	time.Sleep(200 * time.Millisecond)
	e.assign(map[int]string{0: "w1", 1: "w2"})
	e.waitFor("shard 1 on w2", func() bool { return e.holder(1) == "w2" && connected(e.srv) == 2 && e.srv.Stats().Resumes == 1 })
	time.Sleep(200 * time.Millisecond)

	// w1 shuts down; control (here, the test) reassigns its shard.
	stop1()
	e.assign(map[int]string{0: "w2", 1: "w2"})
	e.waitFor("shard 0 on w2", func() bool { return e.holder(0) == "w2" && connected(e.srv) == 2 && e.srv.Stats().Resumes == 2 })
	e.srv.Dispatch(fakediscord.Event{Name: "CHANNEL_CREATE", GuildID: g0,
		Data: map[string]any{"id": "77", "guild_id": strconv.FormatUint(g0, 10), "name": "after-move"}})
	time.Sleep(300 * time.Millisecond)
	m.end()

	got := map[string]int{}
	quiet := time.After(2 * time.Second)
	for done := false; !done; {
		select {
		case d := <-e.msgs:
			if d.Type == "MESSAGE_CREATE" {
				var b struct{ ID string }
				_ = json.Unmarshal(d.Body, &b)
				got[b.ID]++
			}
			quiet = time.After(time.Second)
		case <-quiet:
			done = true
		}
	}
	m.mu.Lock()
	sent := len(m.sent)
	var missing []string
	for id := range m.sent {
		if got[id] == 0 {
			missing = append(missing, id)
		}
	}
	m.mu.Unlock()
	if len(missing) > 0 {
		t.Fatalf("%d of %d messages lost, e.g. %v", len(missing), sent, missing[:min(5, len(missing))])
	}
	if st := e.srv.Stats(); st.Identifies != 2 {
		t.Fatalf("moves cost logins: %+v", st)
	}
	// The new owner keeps the guild state: the channel created after the
	// move is in Redis next to what the first owner wrote.
	e.waitFor("the new channel in Redis", func() bool {
		g, ok, _ := reader.Guild(context.Background(), g0)
		if !ok {
			return false
		}
		for _, c := range g.Channels {
			if string(c.Data) != "" && json.Valid(c.Data) && containsName(c.Data, "after-move") {
				return true
			}
		}
		return false
	})
	t.Logf("%d messages, two moves, no login, none lost", sent)
}

func containsName(data json.RawMessage, name string) bool {
	var v struct{ Name string }
	return json.Unmarshal(data, &v) == nil && v.Name == name
}

// A worker whose shard lease is taken over stops that shard at once and
// saves nothing for it.
func TestWorkerLosesLease(t *testing.T) {
	e := newWorkersEnv(t, 1<<22)
	_ = e.worker("w1", func(c *WorkerConfig) { c.LeaseRenew = 100 * time.Millisecond })
	e.assign(map[int]string{0: "w1", 1: "w1"})
	e.waitFor("both shards on w1", func() bool { return connected(e.srv) == 2 })
	ctx := context.Background()
	saved := func() store.ShardState {
		states, _ := e.st.App(e.app).LoadShards(ctx)
		for _, s := range states {
			if s.ShardID == 1 {
				return s
			}
		}
		return store.ShardState{}
	}
	e.waitFor("shard 1 saved", func() bool { return saved().SessionID != "" })
	// Another process takes shard 1's lease (as if w1 had been cut off
	// for longer than the lease).
	name := store.ShardLease(e.app, 2, 1)
	if _, err := e.st.Pool().Exec(ctx, `UPDATE leases SET holder = 'intruder' WHERE name = $1`, name); err != nil {
		t.Fatal(err)
	}
	e.waitFor("shard 1 stopped on w1", func() bool { return connected(e.srv) == 1 })
	before := saved()
	time.Sleep(300 * time.Millisecond)
	if after := saved(); after != before {
		t.Fatalf("the worker saved a shard it lost: %+v -> %+v", before, after)
	}
	if e.holder(0) != "w1" {
		t.Fatal("shard 0 lost too")
	}
}

// A shard Discord refuses is reported to control and retried only after
// a backoff.
func TestWorkerReportsRefusedShard(t *testing.T) {
	e := newWorkersEnv(t, 1<<22)
	e.srv.SetToken("another-token") // the saved token no longer works
	_ = e.worker("w1", func(c *WorkerConfig) { c.FailBackoff = time.Hour })
	e.assign(map[int]string{0: "w1"})
	select {
	case f := <-e.failed:
		if f.App != e.app || f.Shard != 0 || f.Code != 4004 {
			t.Fatalf("failure %+v", f)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("no failure reported")
	}
	time.Sleep(300 * time.Millisecond)
	if e.holder(0) != "" {
		t.Fatal("the refused shard's lease is still held")
	}
	select {
	case f := <-e.failed:
		t.Fatalf("retried before the backoff: %+v", f)
	default:
	}
}
