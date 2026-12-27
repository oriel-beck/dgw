package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/internal/membroker"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/testutil"
	"github.com/oriel-beck/dgw/internal/testutil/linkclient"
	"github.com/oriel-beck/dgw/spec/spectest"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

// gwEnv is the bot manager with TRANSPORT=gateway: no RabbitMQ anywhere.
type gwEnv struct {
	t    *testing.T
	cfg  BotsConfig
	db   testutil.StoreDB
	key  string
	base string // http://host:port
	logs *syncBuffer
}

func newGatewayEnv(t *testing.T, tweak func(*BotsConfig), fakes ...*fakediscord.Server) *gwEnv {
	t.Helper()
	key, _ := joinkey.Generate()
	hash, _ := joinkey.HashMinimum(key)
	keys, _ := joinkey.Parse(hash)
	tk, _ := joinkey.NewTokenKey()
	box, _ := joinkey.NewBox(tk)
	multi := fakediscord.NewMulti(fakes...)
	t.Cleanup(multi.Close)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	e := &gwEnv{t: t, db: testutil.NewSQLiteDB(t), key: key, base: "http://" + addr, logs: &syncBuffer{}}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("dgw:\n%s", e.logs.String())
		}
	})
	e.cfg = BotsConfig{
		Bot: Config{APIURL: multi.URL() + "/api/v10", Namespace: "g", RESTListen: addr,
			IdentifyInterval: 10 * time.Millisecond, ShutdownTimeout: 2 * time.Second,
			Session: func(c *session.Config) { c.MinBackoff = 20 * time.Millisecond },
			Control: func(c *control.Config) {
				c.InstanceTimeout, c.ExpiryInterval, c.HeartbeatInterval = 5*time.Second, 20*time.Millisecond, time.Second
			}},
		JoinKeys: keys, Box: box, CheckInterval: 50 * time.Millisecond, RetryMin: 100 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(e.logs, nil)),
	}
	if tweak != nil {
		tweak(&e.cfg)
	}
	return e
}

func (e *gwEnv) run() (stop func()) {
	cfg := e.cfg
	cfg.Store = e.db.Open(e.t)
	cfg.Memory = membroker.New(membroker.Config{Logger: cfg.Logger})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- RunBots(ctx, cfg) }()
	stop = sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				e.t.Errorf("RunBots: %v", err)
			}
		case <-time.After(30 * time.Second):
			e.t.Error("the bot manager did not stop")
		}
	})
	e.t.Cleanup(stop)
	return stop
}

// gwClient is a connection that records events per queue. Every frame both
// ways is checked against the spec.
type gwClient struct {
	*linkclient.Client
	t       *testing.T
	mu      sync.Mutex
	events  []linkclient.Frame
	other   []linkclient.Frame
	autoAck bool
}

func (e *gwEnv) client(autoAck bool) *gwClient {
	e.t.Helper()
	g := &gwClient{t: e.t, autoAck: autoAck}
	check := func(ref string) func([]byte) {
		return func(b []byte) {
			if err := spectest.Check(ref, b); err != nil {
				e.t.Error(err)
			}
		}
	}
	waitUntil(e.t, "the connection to dgw", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c, err := linkclient.Dial(ctx, e.base, linkclient.Options{
			OnFrame: check("gateway.schema.json#/$defs/fromDgw"), OnSend: check("gateway.schema.json#/$defs/toDgw"),
			OnEvent: func(c *linkclient.Client, f linkclient.Frame) {
				g.mu.Lock()
				g.events = append(g.events, f)
				ack := g.autoAck
				g.mu.Unlock()
				if ack {
					_ = c.Ack(f.Queue, f.Tag)
				}
			},
			OnOther: func(f linkclient.Frame) { g.mu.Lock(); g.other = append(g.other, f); g.mu.Unlock() },
		})
		g.Client = c
		return err == nil
	})
	e.t.Cleanup(g.Kill)
	return g
}

func (g *gwClient) do(req map[string]any) control.Reply {
	g.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	r, err := g.Request(ctx, req)
	if err != nil {
		g.t.Fatal(err)
	}
	return r
}

func reg(auth, joinKey string, more map[string]any) map[string]any {
	r := map[string]any{"type": "register", "service": "s", "instanceId": "i1", "intents": []string{"GUILD_MESSAGES"}}
	if strings.HasPrefix(auth, "dgwk_") {
		r["bot"] = map[string]any{"key": auth}
	} else {
		r["bot"], r["joinKey"] = map[string]any{"token": auth}, joinKey
	}
	for k, v := range more {
		r[k] = v
	}
	return r
}

// take waits for n events and returns them, forgetting them.
func (g *gwClient) take(n int) []linkclient.Frame {
	g.t.Helper()
	var out []linkclient.Frame
	waitUntil(g.t, fmt.Sprintf("%d events", n), func() bool {
		g.mu.Lock()
		defer g.mu.Unlock()
		if len(g.events) < n {
			return false
		}
		out, g.events = g.events[:n], g.events[n:]
		return true
	})
	return out
}

func (g *gwClient) code(code string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return slices.ContainsFunc(g.other, func(f linkclient.Frame) bool { return f.Op == "error" && f.Code == code })
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); !cond(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func say(srv *fakediscord.Server, guild uint64, id int) {
	srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: guild, Data: map[string]any{
		"id": fmt.Sprint(id), "guild_id": fmt.Sprint(guild), "channel_id": "7", "content": "<@>"}})
}

func msgIDs(fs []linkclient.Frame) []int {
	var out []int
	for _, f := range fs {
		var d struct {
			ID int `json:"id,string"`
		}
		_ = json.Unmarshal(f.D, &d)
		out = append(out, d.ID)
	}
	return out
}

const gwGuild = 1 << 22

// One connection runs two bots; another connection cannot consume their
// queues, not even with a bot of its own.
func TestGatewayTransport(t *testing.T) {
	a, b, c := fakeBot(101, gwGuild), fakeBot(102, 2*gwGuild), fakeBot(103, 3*gwGuild)
	defer a.Close()
	defer b.Close()
	defer c.Close()
	e := newGatewayEnv(t, nil, a, b, c)
	e.run()
	g := e.client(true)
	ra, rb := g.do(reg("token-101", e.key, nil)), g.do(reg("token-102", e.key, nil))
	if ra.Status == control.StatusRejected || rb.Status == control.StatusRejected || ra.Broker != nil ||
		len(ra.Queues) != 1 || ra.Queues[0] == rb.Queues[0] {
		t.Fatalf("replies %+v\n%+v", ra, rb)
	}
	for _, q := range []string{ra.Queues[0], rb.Queues[0]} {
		if err := g.Consume(q, 10); err != nil {
			t.Fatal(err)
		}
	}
	for _, srv := range []*fakediscord.Server{a, b} {
		waitUntil(t, "GUILD_MESSAGES", func() bool {
			ss := srv.Sessions()
			return slices.ContainsFunc(ss, func(s fakediscord.SessionInfo) bool { return s.Connected && s.Intents&(1<<9) != 0 })
		})
	}
	say(a, gwGuild, 1)
	say(b, 2*gwGuild, 2)
	got := g.take(2)
	ids := msgIDs(got)
	slices.Sort(ids)
	if !slices.Equal(ids, []int{1, 2}) || got[0].Type != "MESSAGE_CREATE" || got[0].Pos == "" || got[0].At == 0 {
		t.Fatalf("events %+v", got)
	}

	// Replies say how long Discord took to acknowledge the bot's own.
	for _, s := range a.Sessions() {
		if s.Connected {
			if err := a.RequestHeartbeat(s.ID); err != nil {
				t.Fatal(err)
			}
		}
	}
	waitUntil(t, "the latency", func() bool {
		r := g.do(reg(ra.BotKey, "", nil))
		return len(r.GatewayLatencyMs) == 1 && r.GatewayLatencyMs[0] != nil && *r.GatewayLatencyMs[0] > 0
	})

	resp, err := http.Get(e.base + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	metrics, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	for _, want := range []string{"dgw_instance_connections 1", "dgw_memory_held_bytes ", `dgw_memory_waiting_events{app="101"} 0`,
		`dgw_memory_dropped_events_total{app="102"} 0`} {
		if !strings.Contains(string(metrics), want) {
			t.Errorf("/metrics has no %q", want)
		}
	}

	other := e.client(true)
	other.do(reg("token-103", e.key, nil))
	if err := other.Consume(ra.Queues[0], 10); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, "the refusal", func() bool { return other.code("QUEUE_NOT_ALLOWED") })

	// A new instance needs only the bot key; a wrong join key gets nothing.
	if r := other.do(reg("token-101", "wrong-join-key-wrong-join-key-wrong", nil)); r.Code != control.CodeJoinKeyInvalid {
		t.Errorf("wrong join key: %+v", r)
	}
	if r := other.do(reg(ra.BotKey, "", map[string]any{"instanceId": "i2"})); r.Status == control.StatusRejected {
		t.Errorf("bot key: %+v", r)
	}
}

// startOne runs one bot with a consumer that acknowledges by hand.
func startOne(t *testing.T, srv *fakediscord.Server, e *gwEnv, auth string, autoAck bool, prefetch int) (*gwClient, control.Reply) {
	t.Helper()
	g := e.client(autoAck)
	var r control.Reply
	waitUntil(t, "GUILD_MESSAGES", func() bool {
		r = g.do(reg(auth, e.key, nil))
		return r.Status == control.StatusActive
	})
	if err := g.Consume(r.Queues[0], prefetch); err != nil {
		t.Fatal(err)
	}
	return g, r
}

// A runner that dies in the middle of handling events loses none: the next
// connection gets them again, in order.
func TestGatewayRunnerCrash(t *testing.T) {
	a := fakeBot(111, gwGuild)
	defer a.Close()
	e := newGatewayEnv(t, nil, a)
	e.run()
	g, r := startOne(t, a, e, "token-111", false, 4)
	for i := 1; i <= 10; i++ {
		say(a, gwGuild, i)
	}
	got := g.take(4)
	if err := g.Ack(got[0].Queue, got[0].Tag, got[1].Tag); err != nil {
		t.Fatal(err)
	}
	g.take(2) // 5 and 6, never acknowledged
	g.Kill()
	for i := 11; i <= 12; i++ {
		say(a, gwGuild, i)
	}
	g2 := e.client(true)
	if r2 := g2.do(reg(r.BotKey, "", nil)); r2.Status != control.StatusActive {
		t.Fatalf("%+v", r2)
	}
	_ = g2.Consume(r.Queues[0], 4)
	got = g2.take(10)
	if ids := msgIDs(got); !slices.Equal(ids, []int{3, 4, 5, 6, 7, 8, 9, 10, 11, 12}) {
		t.Fatalf("after the crash: %v", ids)
	}
	if !got[0].Redelivered || got[9].Redelivered {
		t.Error("redelivered flags are wrong")
	}
}

// dgw's memory is gone after a restart, but Discord replays every event no
// instance acknowledged.
func TestGatewayRestartReplays(t *testing.T) {
	a := fakeBot(121, gwGuild)
	defer a.Close()
	e := newGatewayEnv(t, nil, a)
	stop := e.run()
	g, r := startOne(t, a, e, "token-121", false, 100)
	for i := 1; i <= 8; i++ {
		say(a, gwGuild, i)
	}
	got := g.take(8)
	_ = g.Ack(got[0].Queue, got[0].Tag, got[1].Tag, got[2].Tag)
	first := map[string]bool{}
	for _, f := range got {
		first[f.ID] = true
	}
	stop() // waits ShutdownTimeout for the rest, in vain
	say(a, gwGuild, 9)
	e.run()
	g2, _ := startOne(t, a, e, r.BotKey, true, 100)
	got = g2.take(6)
	if ids := msgIDs(got); !slices.Equal(ids, []int{4, 5, 6, 7, 8, 9}) {
		t.Fatalf("after the restart: %v", ids)
	}
	if !first[got[0].ID] {
		t.Error("a replayed event has another id: clients could not skip duplicates")
	}
	if st := a.Stats(); st.Identifies > 2 || st.Resumes == 0 {
		t.Errorf("the session was not resumed: %+v", st)
	}
}

// While dgw runs, a reconnect to Discord does not repeat events that wait
// in memory.
func TestGatewayReconnectDoesNotRepeat(t *testing.T) {
	a := fakeBot(131, gwGuild)
	defer a.Close()
	e := newGatewayEnv(t, nil, a)
	e.run()
	g, _ := startOne(t, a, e, "token-131", false, 3)
	for i := 1; i <= 5; i++ {
		say(a, gwGuild, i)
	}
	got := g.take(3)
	for _, s := range a.Sessions() {
		if s.Connected {
			_ = a.Disconnect(s.ID, 4000)
		}
	}
	say(a, gwGuild, 6)
	waitUntil(t, "the resume", func() bool { return a.Stats().Resumes > 0 })
	g.mu.Lock()
	g.autoAck = true
	g.mu.Unlock()
	_ = g.Ack(got[0].Queue, got[0].Tag, got[1].Tag, got[2].Tag)
	if ids := msgIDs(g.take(3)); !slices.Equal(ids, []int{4, 5, 6}) {
		t.Fatalf("after the reconnect: %v", ids)
	}
	time.Sleep(200 * time.Millisecond)
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.events) != 0 {
		t.Errorf("repeated: %v", msgIDs(g.events))
	}
}

// A replaced bot key stops working for connections that registered with it.
func TestGatewayRotateRevokes(t *testing.T) {
	a := fakeBot(141, gwGuild)
	defer a.Close()
	e := newGatewayEnv(t, func(c *BotsConfig) { c.RotateGrace = 300 * time.Millisecond }, a)
	e.run()
	g, r := startOne(t, a, e, "token-141", true, 10)
	say(a, gwGuild, 1)
	g.take(1)
	op := e.client(true)
	rot := op.do(map[string]any{"type": "rotate_credentials", "service": "s", "instanceId": "op",
		"bot": map[string]any{"key": r.BotKey}, "joinKey": e.key})
	if rot.BotKey == "" || rot.BotKey == r.BotKey {
		t.Fatalf("%+v", rot)
	}
	say(a, gwGuild, 2)
	g.take(1) // within the grace period
	time.Sleep(600 * time.Millisecond)
	say(a, gwGuild, 3)
	if err := op.Consume(r.Queues[0], 10); err != nil {
		t.Fatal(err)
	}
	if ids := msgIDs(op.take(1)); ids[0] != 3 {
		t.Fatalf("the new key's connection got %v", ids)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.events) != 0 {
		t.Error("the old key's connection still gets events")
	}
}
