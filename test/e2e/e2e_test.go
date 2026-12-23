// Package e2e runs dgw with real TypeScript client processes, the fake
// Discord and RabbitMQ. It needs Docker and Node.js (>= 22.18) with the
// client's dependencies installed (npm ci in clients/typescript).
package e2e

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/gateway"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/internal/membroker"
	"github.com/oriel-beck/dgw/internal/rabbitadmin"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/internal/testutil"
	inst "github.com/oriel-beck/dgw/internal/testutil/instance"
	"github.com/oriel-beck/dgw/internal/testutil/linkclient"
	"github.com/oriel-beck/dgw/spec"
	"github.com/oriel-beck/dgw/spec/spectest"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

var rabbit *testutil.Rabbit

// gatewayMode runs dgw with TRANSPORT=gateway. Every test runs in both
// modes: the client library must behave the same.
var gatewayMode bool

func TestMain(m *testing.M) {
	testutil.RunWithRabbit(m, &rabbit, func() int {
		gatewayMode = true
		fmt.Println("again with TRANSPORT=gateway:")
		return m.Run()
	})
}

var fixture = func() string {
	p, _ := filepath.Abs("../../clients/typescript/test/fixtures/instance.ts")
	return p
}()

func needNode(t *testing.T) {
	t.Helper()
	if !gatewayMode {
		testutil.NeedRabbit(t, rabbit)
	}
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("needs Node.js")
	}
	if _, err := os.Stat(filepath.Join(filepath.Dir(fixture), "../../node_modules/amqplib")); err != nil {
		t.Skip("run npm ci in clients/typescript first")
	}
}

// record is one event as an instance handled it.
type record struct {
	Instance  string `json:"instance"`
	Service   string `json:"service"`
	Name      string `json:"name"`
	MessageID string `json:"messageId"`
	Data      struct {
		ID        string `json:"id"`
		GuildID   string `json:"guild_id"`
		ChannelID string `json:"channel_id"`
		N         int    `json:"n"`
	} `json:"data"`
}

// sink collects records in the order the instances handled them: an
// instance waits for the sink's answer before acknowledging the event.
type sink struct {
	srv *httptest.Server
	mu  sync.Mutex
	all []record
}

func newSink(t *testing.T) *sink {
	s := &sink{}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var rec record
		if err := json.NewDecoder(r.Body).Decode(&rec); err != nil {
			http.Error(w, err.Error(), 400)
			return
		}
		s.mu.Lock()
		s.all = append(s.all, rec)
		s.mu.Unlock()
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *sink) records() []record {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]record(nil), s.all...)
}

// ids returns the distinct event IDs a service (or one instance) handled.
func (s *sink) ids(service, instance string) map[string]int {
	out := map[string]int{}
	for _, r := range s.records() {
		if r.Service == service && (instance == "" || r.Instance == instance) {
			out[r.Data.ID]++
		}
	}
	return out
}

// env is a running dgw with the fake Discord.
type env struct {
	t   *testing.T
	ns  string
	key string // the join key
	// botKey is set once the bot joined; clients then use it.
	botKey string
	srv    *fakediscord.Server
	sink   *sink
	next   atomic.Int64 // event IDs
	addr   string       // dgw's address, in gatewayMode
}

var nsCounter atomic.Int64

const bootstrapPW = "e2e-bootstrap-password"

// clientEnv is what a client process needs: the bootstrap URL, the
// namespace, and the bot key (as BOT_KEY and DGW_BOT_KEY) once the bot
// joined, else the bot token (as BOT_TOKEN and DISCORD_TOKEN) and the join
// key.
func (e *env) clientEnv() []string {
	var env []string
	if gatewayMode {
		env = []string{"DGW_URL=ws://" + e.addr}
	} else {
		env = []string{"AMQP_URL=" + inst.BootstrapURL(rabbit.URL, e.ns, bootstrapPW), "NAMESPACE=" + e.ns}
	}
	if e.botKey != "" {
		return append(env, "BOT_KEY="+e.botKey, "DGW_BOT_KEY="+e.botKey)
	}
	return append(env, "BOT_TOKEN="+e.srv.Token(), "DISCORD_TOKEN="+e.srv.Token(), "JOIN_KEY="+e.key)
}

func startDGW(t *testing.T, intents ...string) *env {
	t.Helper()
	return startDGWWith(t, fakediscord.Config{}, intents...)
}

// startDGWWith runs dgw against a fake Discord with fc (its heartbeat and
// identify intervals are set here).
func startDGWWith(t *testing.T, fc fakediscord.Config, intents ...string) *env {
	t.Helper()
	return startBots(t, fc, true, intents...)
}

// startBots runs dgw's bot manager. With join, the bot joins before it
// returns and its shard is connected; without, the first client process
// joins it.
func startBots(t *testing.T, fc fakediscord.Config, join bool, intents ...string) *env {
	t.Helper()
	needNode(t)
	key, err := joinkey.Generate()
	if err != nil {
		t.Fatal(err)
	}
	hash, err := joinkey.HashMinimum(key)
	if err != nil {
		t.Fatal(err)
	}
	keys, _ := joinkey.Parse(hash)
	tk, _ := joinkey.NewTokenKey()
	box, _ := joinkey.NewBox(tk)
	e := &env{t: t, ns: fmt.Sprintf("e2e%d", nsCounter.Add(1)), key: key, sink: newSink(t)}
	fc.HeartbeatInterval, fc.IdentifyInterval = 500*time.Millisecond, time.Millisecond
	e.srv = fakediscord.New(fc)
	t.Cleanup(e.srv.Close)
	st, err := store.OpenSQLite(filepath.Join(t.TempDir(), "dgw.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	mask, err := spec.ParseNames(intents)
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	if os.Getenv("DGW_TEST_LOG") != "" {
		log = slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	cfg := gateway.BotsConfig{Bot: gateway.Config{
		APIURL: e.srv.URL() + "/api/v10", Namespace: e.ns,
		Intents: mask, IdentifyInterval: 10 * time.Millisecond,
		Session: func(c *session.Config) { c.MinBackoff = 20 * time.Millisecond },
		Control: func(c *control.Config) {
			c.HeartbeatInterval, c.InstanceTimeout = time.Second, 3*time.Second
			// The TypeScript client's requests and dgw's replies match spec/.
			c.Observe = func(req []byte, reply control.Reply) {
				if err := spectest.Check("control/request.schema.json", req); err != nil {
					t.Error(err)
				}
				b, _ := json.Marshal(reply)
				if err := spectest.Check("control/reply.schema.json", b); err != nil {
					t.Error(err)
				}
			}
		},
	}, Store: st, JoinKeys: keys, Box: box, AllowTokens: true, Logger: log}
	if gatewayMode {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		e.addr = ln.Addr().String()
		ln.Close()
		cfg.Bot.RESTListen = e.addr
		cfg.Memory = membroker.New(membroker.Config{Logger: log})
	} else {
		admin, err := rabbitadmin.New(rabbit.AdminURL)
		if err != nil {
			t.Fatal(err)
		}
		cfg.Bot.AMQPURL, cfg.Admin, cfg.BootstrapPassword = rabbit.URL, admin, bootstrapPW
	}
	go func() { done <- gateway.RunBots(ctx, cfg) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			t.Error("dgw did not stop")
		}
	})
	if !join {
		return e
	}
	// The bot joins with a first registration, as its first instance
	// would; that service is removed again.
	if gatewayMode {
		e.joinGateway()
		return e
	}
	c := inst.Dial(t, inst.BootstrapURL(rabbit.URL, e.ns, bootstrapPW), inst.VhostURL(rabbit.URL, gateway.BootstrapVhost(e.ns)),
		e.ns, e.srv.Token(), key)
	r := c.Register("e2e-join", "join")
	if r.Status == control.StatusRejected || r.BotKey == "" {
		t.Fatalf("joining the bot: %+v", r)
	}
	e.botKey = r.BotKey
	if r := c.Do(map[string]any{"type": "unregister", "service": "e2e-join", "instanceId": "join", "removeService": true}); r.Status == control.StatusRejected {
		t.Fatalf("unregister: %+v", r)
	}
	waitFor(t, "the shard", func() bool {
		ss := e.srv.Sessions()
		return len(ss) == 1 && ss[0].Connected
	})
	return e
}

// joinGateway joins the bot over dgw's gateway, as startBots does over
// RabbitMQ.
func (e *env) joinGateway() {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var c *linkclient.Client
	waitFor(e.t, "dgw's gateway", func() bool {
		var err error
		c, err = linkclient.Dial(ctx, "http://"+e.addr, linkclient.Options{})
		return err == nil
	})
	defer c.Kill()
	id := func(typ string, bot map[string]any) map[string]any {
		return map[string]any{"type": typ, "service": "e2e-join", "instanceId": "join", "bot": bot}
	}
	reg := id("register", map[string]any{"token": e.srv.Token()})
	reg["joinKey"], reg["intents"] = e.key, []string{}
	r, err := c.Request(ctx, reg)
	if err != nil || r.Status == control.StatusRejected || r.BotKey == "" {
		e.t.Fatalf("joining the bot: %+v %v", r, err)
	}
	e.botKey = r.BotKey
	un := id("unregister", map[string]any{"key": e.botKey})
	un["removeService"] = true
	if r, err := c.Request(ctx, un); err != nil || r.Status == control.StatusRejected {
		e.t.Fatalf("unregister: %+v %v", r, err)
	}
	waitFor(e.t, "the shard", func() bool {
		ss := e.srv.Sessions()
		return len(ss) == 1 && ss[0].Connected
	})
}

// instance is one client process.
type instance struct {
	ready string // the "ready ..." line
	// lines are its other stdout lines (the oldest are dropped if unread).
	lines chan string
	label string
	cmd   *exec.Cmd
	out   *lockedBuffer
}

type lockedBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// start runs an instance and waits until it has registered.
func (e *env) start(label, service, intents string, extra ...string) *instance {
	e.t.Helper()
	cmd := exec.Command("node", fixture)
	cmd.Env = append(append(os.Environ(), e.clientEnv()...), "SERVICE="+service,
		"INTENTS="+intents, "SINK_URL="+e.sink.srv.URL, "LABEL="+label)
	cmd.Env = append(cmd.Env, extra...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		e.t.Fatal(err)
	}
	in := &instance{label: label, cmd: cmd, out: &lockedBuffer{}, lines: make(chan string, 16)}
	cmd.Stderr = in.out
	if err := cmd.Start(); err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	e.t.Cleanup(func() {
		if e.t.Failed() {
			e.t.Logf("%s stderr:\n%s", label, in.out.String())
		}
	})
	ready := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			if strings.HasPrefix(sc.Text(), "ready ") {
				ready <- sc.Text()
				continue
			}
			select {
			case in.lines <- sc.Text():
			default:
			}
		}
	}()
	select {
	case line := <-ready:
		e.t.Logf("%s %s", label, line)
		in.ready = line
	case <-time.After(30 * time.Second):
		e.t.Fatalf("%s did not register; stderr:\n%s", label, in.out.String())
	}
	return in
}

// stop sends SIGTERM (a clean close) or SIGKILL and waits for the exit.
func (in *instance) stop(t *testing.T, sig syscall.Signal) {
	t.Helper()
	_ = in.cmd.Process.Signal(sig)
	done := make(chan struct{})
	go func() { _ = in.cmd.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatalf("%s did not stop", in.label)
	}
}

// guildMessage dispatches MESSAGE_CREATE in guild g with counter n and
// returns its ID.
func (e *env) guildMessage(g uint64, n int) string {
	id := strconv.FormatInt(e.next.Add(1), 10)
	gid := g << 22
	e.srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: gid, Data: map[string]any{
		"id": id, "guild_id": strconv.FormatUint(gid, 10), "channel_id": "1", "content": "hi", "n": n,
	}})
	return id
}

// directMessage dispatches MESSAGE_CREATE in a DM channel.
func (e *env) directMessage() string {
	id := strconv.FormatInt(e.next.Add(1), 10)
	e.srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", Scope: spec.ScopeDM, Data: map[string]any{
		"id": id, "channel_id": strconv.FormatInt(77<<22+e.next.Load(), 10), "content": "dm",
	}})
	return id
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// waitIDs waits until service has handled every id.
func (e *env) waitIDs(service string, ids []string) {
	e.t.Helper()
	waitFor(e.t, fmt.Sprintf("%d events for %s", len(ids), service), func() bool {
		got := e.sink.ids(service, "")
		for _, id := range ids {
			if got[id] == 0 {
				return false
			}
		}
		return true
	})
}

// The milestone 5 check: two instances of one service split events, and
// two services each get a copy.
func TestSplitAndCopy(t *testing.T) {
	e := startDGW(t, "GUILD_MESSAGES", "MESSAGE_CONTENT")
	e.start("a1", "alpha", "GUILD_MESSAGES", "PARTITIONS=4")
	e.start("a2", "alpha", "GUILD_MESSAGES", "PARTITIONS=4")
	e.start("b1", "beta", "GUILD_MESSAGES")
	time.Sleep(1500 * time.Millisecond) // a1 learns at its next heartbeat that a2 took half

	var ids []string
	for i := 0; i < 200; i++ {
		ids = append(ids, e.guildMessage(uint64(i%50+1), i))
	}
	e.waitIDs("alpha", ids)
	e.waitIDs("beta", ids)
	a1, a2 := e.sink.ids("alpha", "a1"), e.sink.ids("alpha", "a2")
	if len(a1) == 0 || len(a2) == 0 {
		t.Fatalf("not split: a1 %d, a2 %d", len(a1), len(a2))
	}
	for id := range a1 {
		if a2[id] > 0 {
			t.Errorf("event %s went to both instances", id)
		}
	}
	t.Logf("alpha: a1 %d, a2 %d; beta %d", len(a1), len(a2), len(e.sink.ids("beta", "")))
}

// The milestone 5 check: a service goes offline, returns and receives
// what it missed, after a clean stop and after kill -9.
func TestOfflineCatchUp(t *testing.T) {
	e := startDGW(t, "GUILD_MESSAGES", "MESSAGE_CONTENT")
	in := e.start("v1", "gamma", "GUILD_MESSAGES")
	first := []string{e.guildMessage(1, 0)}
	e.waitIDs("gamma", first)

	in.stop(t, syscall.SIGTERM)
	var missed []string
	for i := 0; i < 50; i++ {
		missed = append(missed, e.guildMessage(uint64(i%5+1), i))
	}
	in = e.start("v2", "gamma", "GUILD_MESSAGES")
	e.waitIDs("gamma", missed)

	in.stop(t, syscall.SIGKILL)
	var missed2 []string
	for i := 0; i < 50; i++ {
		missed2 = append(missed2, e.guildMessage(uint64(i%5+1), i))
	}
	e.start("v3", "gamma", "GUILD_MESSAGES")
	e.waitIDs("gamma", missed2)
}

// The milestone 5 check: each guild's events stay in order with 8
// partitions while instances come and go (clean stops and kill -9).
func TestGuildOrderWithChurn(t *testing.T) {
	e := startDGW(t, "GUILD_MESSAGES", "MESSAGE_CONTENT")
	const guilds, total = 24, 2400
	start := func(label string) *instance {
		return e.start(label, "delta", "GUILD_MESSAGES", "PARTITIONS=8", "HANDLER_DELAY_MS=2")
	}
	i1 := start("i1")

	var ids []string
	var mu sync.Mutex
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		counts := make([]int, guilds)
		for i := 0; i < total; i++ {
			g := i % guilds
			id := e.guildMessage(uint64(g+1), counts[g])
			counts[g]++
			mu.Lock()
			ids = append(ids, id)
			mu.Unlock()
			time.Sleep(4 * time.Millisecond)
		}
	}()
	time.Sleep(time.Second)
	i2 := start("i2")
	time.Sleep(time.Second)
	start("i3")
	time.Sleep(time.Second)
	i1.stop(t, syscall.SIGTERM)
	time.Sleep(time.Second)
	i2.stop(t, syscall.SIGKILL)
	start("i4")
	<-sent
	mu.Lock()
	all := append([]string(nil), ids...)
	mu.Unlock()
	e.waitIDs("delta", all)

	// Per guild, every new counter must be higher than every one seen
	// before. A repeat (redelivery after kill -9) is allowed.
	last := map[string]int{}
	seen := map[string]bool{}
	byInstance := map[string]int{}
	repeats := 0
	for _, r := range e.sink.records() {
		if r.Service != "delta" {
			continue
		}
		byInstance[r.Instance]++
		if seen[r.Data.ID] {
			repeats++
			continue
		}
		seen[r.Data.ID] = true
		g := r.Data.GuildID
		if prev, ok := last[g]; ok && r.Data.N <= prev {
			t.Errorf("guild %s: %d after %d (instance %s)", g, r.Data.N, prev, r.Instance)
		}
		last[g] = r.Data.N
	}
	t.Logf("%d events over %d guilds; handled per instance %v; %d repeats", total, guilds, byInstance, repeats)
	if len(byInstance) < 3 {
		t.Errorf("only %d instances handled events; the test did not move partitions", len(byInstance))
	}
}

// The milestone 5 check: a service with only GUILD_MESSAGES never receives
// a direct message, while one with DIRECT_MESSAGES does.
func TestNoDirectMessages(t *testing.T) {
	e := startDGW(t, "GUILD_MESSAGES", "DIRECT_MESSAGES", "MESSAGE_CONTENT")
	e.start("g1", "guildonly", "GUILD_MESSAGES")
	e.start("d1", "dms", "DIRECT_MESSAGES")
	var guildIDs, dmIDs []string
	for i := 0; i < 20; i++ {
		guildIDs = append(guildIDs, e.guildMessage(uint64(i+1), i))
		dmIDs = append(dmIDs, e.directMessage())
	}
	e.waitIDs("guildonly", guildIDs)
	e.waitIDs("dms", dmIDs)
	time.Sleep(500 * time.Millisecond) // anything misrouted would have arrived by now
	got := e.sink.ids("guildonly", "")
	for _, id := range dmIDs {
		if got[id] > 0 {
			t.Errorf("guildonly received direct message %s", id)
		}
	}
	if n := len(e.sink.ids("dms", "")); n != len(dmIDs) {
		t.Errorf("dms got %d events; want only the %d direct messages", n, len(dmIDs))
	}
}

// A client asking for an intent dgw does not have yet is told it is
// pending, and gets the events once dgw has logged in again with it.
func TestNewIntentArrives(t *testing.T) {
	e := startDGW(t, "GUILDS")
	in := e.start("n1", "newintent", "GUILDS,GUILD_MESSAGES")
	if !strings.HasSuffix(in.ready, " pending") {
		t.Fatalf("registered as %q; want pending", in.ready)
	}
	waitFor(t, "the shard to log in with GUILD_MESSAGES", func() bool {
		want, _ := spec.ParseNames([]string{"GUILDS", "GUILD_MESSAGES"})
		for _, s := range e.srv.Sessions() {
			if s.Connected && s.Intents == want {
				return true
			}
		}
		return false
	})
	e.waitIDs("newintent", []string{e.guildMessage(1, 0)})
}
