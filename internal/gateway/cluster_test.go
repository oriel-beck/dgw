package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/valkey-io/valkey-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/cache"
	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/internal/testutil"
	"github.com/oriel-beck/dgw/internal/testutil/instance"
	"github.com/oriel-beck/dgw/spec/spectest"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

// clusterEnv is control processes and workers sharing PostgreSQL and
// Valkey, with bots joining by registration (per-bot vhosts).
type clusterEnv struct {
	*botsEnv
	st  *store.Postgres
	rdb valkey.Client
	// restURL is where control reaches Discord: a rest process's
	// /api/v10.
	restURL string
}

func newClusterEnv(t *testing.T, fakes ...*fakediscord.Server) *clusterEnv {
	t.Helper()
	e := &clusterEnv{botsEnv: newBotsEnv(t, nil, fakes...)}
	e.db = testutil.NewPostgresDB(t)
	e.st = e.db.Open(t).(*store.Postgres)
	url, _ := testutil.RedisApp(t)
	rdb, err := cache.OpenRedis(url)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rdb.Close)
	e.rdb = rdb
	return e
}

func (e *clusterEnv) control(id string) (stop func()) {
	cfg := ControlConfig{Bots: e.cfg, ID: id, AssignInterval: 100 * time.Millisecond, WorkerTimeout: 2 * time.Second,
		LeaseTTL: 3 * time.Second, LeaseRenew: time.Second}
	cfg.Bots.Store = e.db.Open(e.t)
	cfg.Bots.Bot.RESTListen = "127.0.0.1:0"
	cfg.Bots.Bot.RESTURL = e.restURL
	return e.goRun("control "+id, func(ctx context.Context) error { return RunControl(ctx, cfg) })
}

func (e *clusterEnv) worker(id string) (stop func()) {
	cfg := WorkerConfig{ID: id, Capacity: 8, Store: e.db.Open(e.t), Redis: e.rdb, AMQPURL: rabbit.URL,
		Namespace: e.ns, Isolation: IsolationVhost, Box: e.cfg.Box, Poll: 50 * time.Millisecond,
		Heartbeat: 200 * time.Millisecond, SaveInterval: 100 * time.Millisecond, Logger: e.cfg.Logger,
		Session: e.cfg.Bot.Session, Shard: e.cfg.Bot.Shard}
	return e.goRun("worker "+id, func(ctx context.Context) error { return RunWorker(ctx, cfg) })
}

func (e *clusterEnv) goRun(name string, run func(ctx context.Context) error) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					e.t.Errorf("%s: %v", name, err)
				}
			case <-time.After(30 * time.Second):
				e.t.Errorf("%s did not stop", name)
			}
		})
	}
	e.t.Cleanup(stop)
	return stop
}

func (e *clusterEnv) holders(app uint64) map[string]int {
	out := map[string]int{}
	ls, _ := e.st.Leases(context.Background(), store.ShardLeasePrefix(app))
	for _, l := range ls {
		if l.Valid {
			out[l.Holder]++
		}
	}
	return out
}

// command sends a gateway command as an instance with a bot key and
// collects the reply and the member chunks that follow.
func (e *clusterEnv) command(botKey string, guild uint64) (control.Reply, int) {
	t := e.t
	conn, err := amqp.Dial(instance.BootstrapURL(rabbit.URL, e.ns, bootstrapPW))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, _ := conn.Channel()
	msgs, err := ch.Consume("amq.rabbitmq.reply-to", "", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := json.Marshal(map[string]any{"type": "command", "v": 1, "service": "svc", "instanceId": "i1",
		"bot": map[string]any{"key": botKey},
		"op":  8, "d": map[string]any{"guild_id": fmt.Sprint(guild), "query": "", "limit": 0}})
	if err := ch.PublishWithContext(context.Background(), broker.Names{Namespace: e.ns}.Control(), broker.ControlKey,
		false, false, amqp.Publishing{ReplyTo: "amq.rabbitmq.reply-to", CorrelationId: "cmd", Body: body}); err != nil {
		t.Fatal(err)
	}
	var rep control.Reply
	chunks := 0
	deadline := time.After(15 * time.Second)
	for {
		select {
		case d := <-msgs:
			if d.Type == "GUILD_MEMBERS_CHUNK" {
				var c memberChunk
				_ = json.Unmarshal(d.Body, &c)
				chunks++
				if chunks == c.ChunkCount {
					return rep, chunks
				}
				continue
			}
			_ = json.Unmarshal(d.Body, &rep)
			if rep.Status == control.StatusRejected {
				return rep, 0
			}
		case <-deadline:
			return rep, chunks
		}
	}
}

// A bot joins a cluster by registering: control assigns its two shards to
// the two workers, which log in with control's permits; events, member
// requests and intent changes work across processes; the standby control
// takes over without touching the sessions.
func TestClusterControl(t *testing.T) {
	g0, g1 := uint64(2<<22), uint64(1<<22)
	a := fakediscord.New(fakediscord.Config{Token: "token-6001", ApplicationID: 6001, BotUserID: 6002,
		IdentifyInterval: 10 * time.Millisecond, HeartbeatInterval: time.Second, Shards: 2,
		Guilds: []fakediscord.Guild{{ID: g0, Members: 1200}, {ID: g1}}})
	defer a.Close()
	e := newClusterEnv(t, a)
	base, _ := e.rest("r1")
	e.restURL = base + "/api/v10"
	stopC1 := e.control("c1")
	time.Sleep(300 * time.Millisecond)
	e.control("c2") // standby
	e.worker("w1")
	e.worker("w2")

	c := e.client(a.Token())
	r := c.Register("svc", "i1", "GUILDS")
	if r.Status == control.StatusRejected || r.ApplicationID != "6001" || r.Broker == nil || r.BotKey == "" {
		t.Fatalf("register: %+v", r)
	}
	msgs := consume(t, amqpURL(r.Broker.Username, r.Broker.Password, r.Broker.Vhost), r.Queues[0])
	waitFor(t, "both shards, one per worker", func() bool {
		h := e.holders(6001)
		return connected(a) == 2 && h["w1"] == 1 && h["w2"] == 1
	})
	if st := a.Stats(); st.Identifies != 2 {
		t.Fatalf("identifies: %+v", st)
	}
	// Control reached Discord through the rest role: no instance has
	// called REST, yet the active rest process counted requests.
	waitFor(t, "control's calls on the rest process", func() bool {
		resp, err := http.Get(base + "/metrics")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return strings.Contains(string(body), `dgw_rest_requests_total{app="6001"`) &&
			strings.Contains(string(body), `dgw_rest_token_checks_total{result="ok"}`)
	})
	a.SetChannel(g1, map[string]any{"id": "77", "name": "a"})
	nextEvent(t, msgs, "CHANNEL_CREATE")

	// A member request goes to the worker running the guild's shard and
	// its chunks come back to the caller through control.
	rep, chunks := e.command(r.BotKey, g0)
	if rep.Status == control.StatusRejected || chunks != 2 {
		t.Fatalf("member request: %+v, %d chunks", rep, chunks)
	}

	// More intents: control hands both shards over on their workers.
	c2 := e.client(a.Token())
	c2.BotKey = r.BotKey
	if r2 := c2.Register("svc2", "j1", "GUILD_MESSAGES"); r2.Status == control.StatusRejected {
		t.Fatalf("second service: %+v", r2)
	}
	waitFor(t, "the handovers", func() bool {
		n := 0
		for _, s := range a.Sessions() {
			if s.Connected && s.Intents&(1<<9) != 0 {
				n++
			}
		}
		return n == 2
	})

	// The active control stops: the standby takes over; the shards keep
	// their sessions.
	before := a.Stats()
	stopC1()
	waitFor(t, "c2 active", func() bool {
		ls, _ := e.st.Leases(context.Background(), "control")
		return len(ls) == 1 && ls[0].Holder == "c2" && ls[0].Valid
	})
	// Live instances are not saved: as after a restart, they register
	// again when told to.
	if r3 := c.Heartbeat("svc", "i1"); r3.Code != control.CodeUnknownInstance {
		t.Fatalf("heartbeat after the failover: %+v", r3)
	}
	if r3 := c.Register("svc", "i1", "GUILDS"); r3.Status == control.StatusRejected {
		t.Fatalf("register after the failover: %+v", r3)
	}
	a.SetChannel(g0, map[string]any{"id": "78", "name": "b"})
	nextEvent(t, msgs, "CHANNEL_CREATE")
	if after := a.Stats(); after.Identifies != before.Identifies || after.Resumes != before.Resumes {
		t.Fatalf("the failover touched the sessions: %+v -> %+v", before, after)
	}
}

func (e *clusterEnv) rest(id string) (base string, stop func()) {
	addr := freeTCPAddr(e.t)
	cfg := RESTRoleConfig{ID: id, Store: e.db.Open(e.t), Box: e.cfg.Box, Redis: e.rdb, Listen: addr,
		APIURL: e.cfg.Bot.APIURL, LeaseTTL: 3 * time.Second, LeaseRenew: time.Second, Logger: e.cfg.Logger}
	return "http://" + addr, e.goRun("rest "+id, func(ctx context.Context) error { return RunREST(ctx, cfg) })
}

func freeTCPAddr(t *testing.T) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

// Only the active rest process calls Discord; the standby forwards to it,
// and takes over when it stops.
func TestClusterREST(t *testing.T) {
	a := fakediscord.New(fakediscord.Config{Token: "token-6101", ApplicationID: 6101, BotUserID: 6102,
		IdentifyInterval: 10 * time.Millisecond, HeartbeatInterval: time.Second,
		Guilds: []fakediscord.Guild{{ID: 1 << 22}}})
	defer a.Close()
	e := newClusterEnv(t, a)
	r1, stopR1 := e.rest("r1")
	waitFor(t, "r1 active", func() bool {
		ls, _ := e.st.Leases(context.Background(), "rest")
		return len(ls) == 1 && ls[0].Holder == "r1"
	})
	r2, _ := e.rest("r2")
	e.restURL = r2 + "/api/v10" // through the standby, which takes over
	e.control("c1")
	e.worker("w1")
	reg := e.client(a.Token()).Register("svc", "i1", "GUILDS")
	if reg.Status == control.StatusRejected || reg.RestSecret == "" {
		t.Fatalf("register: %+v", reg)
	}
	waitFor(t, "the session", func() bool { return connected(a) == 1 })
	call := func(base string) int {
		req, _ := http.NewRequest("GET", base+"/api/v10/users/@me", nil)
		req.Header.Set("Authorization", "Bot "+reg.RestSecret)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return 0
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	for _, base := range []string{r1, r2} {
		waitFor(t, "REST through "+base, func() bool { return call(base) == 200 })
	}
	waitFor(t, "guild state through the standby", func() bool {
		code, body := stateGet(t, r2+StatePrefix+"/guilds/"+fmt.Sprint(1<<22), "Bot "+reg.RestSecret)
		return code == 200 && strings.Contains(body, `"asOf"`)
	})
	if code := call(r2 + "/x"); code == 200 {
		t.Fatal("bad path accepted")
	}
	stopR1()
	waitFor(t, "r2 takes over", func() bool { return call(r2) == 200 && e.holderOf("rest") == "r2" })
}

func (e *clusterEnv) holderOf(lease string) string {
	ls, _ := e.st.Leases(context.Background(), lease)
	if len(ls) == 1 && ls[0].Valid {
		return ls[0].Holder
	}
	return ""
}

func TestDefaultAdvertise(t *testing.T) {
	host, _ := os.Hostname()
	for addr, want := range map[string]string{
		"127.0.0.1:8833": "http://127.0.0.1:8833",
		"0.0.0.0:8833":   "http://" + net.JoinHostPort(host, "8833"),
		"[::]:8833":      "http://" + net.JoinHostPort(host, "8833"),
	} {
		if got := defaultAdvertise(addr); got != want {
			t.Errorf("%s: %s, want %s", addr, got, want)
		}
	}
}

// A standby control process reports ready (standby) and frees the
// address at once when it becomes active.
func TestStandbyHealth(t *testing.T) {
	addr := freeTCPAddr(t)
	h := startStandbyHealth(addr, slog.Default())
	resp, err := http.Get("http://" + addr + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	code, body := resp.StatusCode, string(b)
	if code != 200 || !strings.Contains(body, `"standby":true`) || !strings.Contains(body, `"ready":true`) {
		t.Fatalf("readyz: %d %s", code, body)
	}
	spectest.Validate(t, "http.openapi.json#/components/schemas/Readiness", []byte(body))
	h.stop()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("the address is still taken: %v", err)
	}
	ln.Close()
}
