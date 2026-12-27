package control

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/internal/testutil"
	"github.com/oriel-beck/dgw/spec"
	"github.com/oriel-beck/dgw/spec/spectest"
)

var rabbit *testutil.Rabbit

func TestMain(m *testing.M) { testutil.RunWithRabbit(m, &rabbit) }

func logger() *slog.Logger {
	if os.Getenv("DGW_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

var nsCounter atomic.Int64

// harness is a control server plus a client connection, in a fresh
// namespace.
type harness struct {
	t     *testing.T
	names broker.Names
	st    store.Store
	cfg   Config
	conn  *amqp.Connection
	ch    *amqp.Channel
	reply <-chan amqp.Delivery
	stop  func()
}

func newHarness(t *testing.T, tweak func(*Config)) *harness {
	t.Helper()
	testutil.NeedRabbit(t, rabbit)
	ns := fmt.Sprintf("ctl%d", nsCounter.Add(1))
	st := testutil.NewStoreDB(t).Open(t)
	intents, _ := spec.ParseNames([]string{"GUILDS", "GUILD_MESSAGES", "DIRECT_MESSAGES", "MESSAGE_CONTENT"})
	h := &harness{t: t, names: broker.Names{Namespace: ns}, st: st}
	h.cfg = Config{AMQPURL: rabbit.URL, Names: h.names, Store: st, Intents: intents,
		ShardsReady: func() (int, int) { return 1, 1 }, ExpiryInterval: 20 * time.Millisecond,
		MinBackoff: 20 * time.Millisecond, Logger: logger()}
	if tweak != nil {
		tweak(&h.cfg)
		h.st = h.cfg.Store
	}
	h.start()

	conn, err := amqp.Dial(rabbit.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	h.conn = conn
	h.ch, _ = conn.Channel()
	h.reply, err = h.ch.Consume("amq.rabbitmq.reply-to", "", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "control to start", func() bool { return h.consumers(h.names.ControlQueue()) > 0 })
	return h
}

// start runs a control server on the harness's store.
func (h *harness) start() {
	srv, err := New(context.Background(), h.cfg)
	if err != nil {
		h.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = srv.Run(ctx) }()
	h.stop = func() { cancel(); <-done }
	h.t.Cleanup(h.stop)
	if h.conn != nil {
		waitFor(h.t, "control to start", func() bool { return h.consumers(h.names.ControlQueue()) > 0 })
	}
}

var corr atomic.Int64

// do sends a request and waits for the reply.
func (h *harness) do(req map[string]any) Reply {
	h.t.Helper()
	if _, ok := req["v"]; !ok {
		req["v"] = 1
	}
	// The bot manager checks these; a bot's control server ignores them.
	if _, ok := req["bot"]; !ok {
		// A bot's control server sees the bot manager's requests, which
		// carry the bot key (the manager has checked it already).
		req["bot"] = map[string]any{"key": "dgwk_" + strings.Repeat("k", 43)}
	}
	body, _ := json.Marshal(req)
	id := fmt.Sprint(corr.Add(1))
	err := h.ch.PublishWithContext(context.Background(), h.names.Control(), broker.ControlKey, false, false,
		amqp.Publishing{ReplyTo: "amq.rabbitmq.reply-to", CorrelationId: id, Body: body})
	if err != nil {
		h.t.Fatal(err)
	}
	for {
		select {
		case d, ok := <-h.reply:
			if !ok {
				h.t.Fatal("reply channel closed")
			}
			if d.CorrelationId != id {
				continue
			}
			var r Reply
			if err := json.Unmarshal(d.Body, &r); err != nil {
				h.t.Fatal(err)
			}
			// Every reply matches the spec, and so does every request dgw
			// did not refuse as malformed.
			spectest.Validate(h.t, "control/reply.schema.json", d.Body)
			if r.Code != CodeBadRequest && r.Code != CodeUnsupportedVersion {
				spectest.Validate(h.t, "control/request.schema.json", body)
			}
			return r
		case <-time.After(10 * time.Second):
			h.t.Fatalf("no reply to %s", body)
		}
	}
}

func (h *harness) register(svc, inst string, extra map[string]any) Reply {
	h.t.Helper()
	req := map[string]any{"type": "register", "service": svc, "instanceId": inst, "intents": []string{"GUILD_MESSAGES"}}
	for k, v := range extra {
		req[k] = v
	}
	return h.do(req)
}

// publish sends an event as a shard would.
func (h *harness) publish(key string) {
	h.t.Helper()
	err := h.ch.PublishWithContext(context.Background(), h.names.Events(), key, false, false,
		amqp.Publishing{Body: []byte(key)})
	if err != nil {
		h.t.Fatal(err)
	}
}

// drain returns the bodies (routing keys) waiting in queue q.
func (h *harness) drain(q string) []string {
	h.t.Helper()
	time.Sleep(100 * time.Millisecond) // let publishes land
	ch, err := h.conn.Channel()
	if err != nil {
		h.t.Fatal(err)
	}
	defer ch.Close()
	var out []string
	for {
		d, ok, err := ch.Get(q, true)
		if err != nil {
			h.t.Fatalf("get %s: %v", q, err)
		}
		if !ok {
			return out
		}
		out = append(out, string(d.Body))
	}
}

// consumers returns the number of consumers on queue q (0 if missing).
func (h *harness) consumers(q string) int {
	ch, err := h.conn.Channel()
	if err != nil {
		h.t.Fatal(err)
	}
	defer ch.Close()
	st, err := ch.QueueDeclarePassive(q, false, false, false, false, nil)
	if err != nil {
		return 0
	}
	return st.Consumers
}

// exists reports whether queue q exists.
func (h *harness) exists(q string) bool {
	ch, err := h.conn.Channel()
	if err != nil {
		h.t.Fatal(err)
	}
	defer ch.Close()
	_, err = ch.QueueDeclarePassive(q, false, false, false, false, nil)
	return err == nil
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestGatewayLatency(t *testing.T) {
	h := newHarness(t, func(c *Config) {
		c.Latencies = func() []time.Duration { return []time.Duration{42 * time.Millisecond, 0, time.Microsecond} }
	})
	h.register("mod", "i1", nil)
	r := h.do(map[string]any{"type": "heartbeat", "service": "mod", "instanceId": "i1"})
	if l := r.GatewayLatencyMs; len(l) != 3 || l[0] == nil || *l[0] != 42 || l[1] != nil || l[2] == nil || *l[2] != 1 {
		t.Fatalf("latencies %+v", l)
	}
}

func TestRegisterAndRoute(t *testing.T) {
	h := newHarness(t, nil)
	r := h.register("mod", "i1", map[string]any{"events": []string{"MESSAGE_CREATE", "INTERACTION_CREATE", "USER_UPDATE"}})
	q := h.names.PartitionQueue("mod", 0)
	if r.Status != StatusActive || !slices.Equal(r.Queues, []string{q}) || !slices.Equal(r.Partitions, []int{0}) ||
		r.InteractionsQueue != h.names.InteractionsQueue("mod") || r.ShardsReady != "1/1" || r.HeartbeatSeconds != 15 {
		t.Fatalf("reply %+v", r)
	}
	for _, k := range []string{
		"MESSAGE_CREATE.guild.1.4194304",
		"MESSAGE_CREATE.dm.3.12345",      // GUILD_MESSAGES only: no direct messages
		"MESSAGE_DELETE.guild.1.4194304", // not in events
		"USER_UPDATE.global.0.0",
		"INTERACTION_CREATE.guild.1.4194304",
	} {
		h.publish(k)
	}
	if got := h.drain(q); !slices.Equal(got, []string{"MESSAGE_CREATE.guild.1.4194304", "USER_UPDATE.global.0.0"}) {
		t.Fatalf("events queue: %v", got)
	}
	if got := h.drain(r.InteractionsQueue); !slices.Equal(got, []string{"INTERACTION_CREATE.guild.1.4194304"}) {
		t.Fatalf("interactions queue: %v", got)
	}
}

// The reply tells instances where the REST proxy is, and its secret when
// dgw generated it.
func TestRestInReply(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.RestURL, c.RestSecret = "http://dgw:8833/api/v10", "gen" })
	r := h.register("mod", "i1", map[string]any{"events": []string{"MESSAGE_CREATE"}})
	if r.RestURL != "http://dgw:8833/api/v10" || r.RestSecret != "gen" {
		t.Fatalf("reply %+v", r)
	}
}

func TestPartitionsBySlot(t *testing.T) {
	h := newHarness(t, nil)
	r := h.register("part", "i1", map[string]any{"partitions": 8})
	if len(r.Queues) != 8 {
		t.Fatalf("reply %+v", r)
	}
	for _, slot := range []int{0, 9, 63} {
		h.publish(fmt.Sprintf("MESSAGE_CREATE.guild.%d.1", slot))
	}
	for p := 0; p < 8; p++ {
		got := h.drain(h.names.PartitionQueue("part", p))
		var want []string
		for _, slot := range []int{0, 9, 63} {
			if slot%8 == p {
				want = append(want, fmt.Sprintf("MESSAGE_CREATE.guild.%d.1", slot))
			}
		}
		if !slices.Equal(got, want) {
			t.Errorf("partition %d: %v, want %v", p, got, want)
		}
	}
}

func TestRejections(t *testing.T) {
	h := newHarness(t, nil)
	if r := h.register("rej", "i1", map[string]any{"intents": []string{"GUILD_MEMBERS"}}); r.Code != CodeIntentNotAllowed ||
		!slices.Equal(r.MissingIntents, []string{"GUILD_MEMBERS"}) {
		t.Errorf("not configured: %+v", r)
	}
	if r := h.register("rej", "i1", map[string]any{"events": []string{"GUILD_CREATE"}}); r.Code != CodeEventNotCovered {
		t.Errorf("uncovered: %+v", r)
	}
	if r := h.register("rej", "i1", map[string]any{"v": 9}); r.Code != CodeUnsupportedVersion || !slices.Equal(r.SupportedVersions, []int{1}) {
		t.Errorf("version: %+v", r)
	}
	if r := h.register("rej", "i1", nil); r.Status != StatusActive {
		t.Fatalf("register: %+v", r)
	}
	if r := h.register("rej", "i2", map[string]any{"partitions": 2}); r.Code != CodeQueueConfigConflict {
		t.Errorf("conflict: %+v", r)
	}
	if r := h.do(map[string]any{"type": "heartbeat", "service": "rej", "instanceId": "nobody"}); r.Code != CodeUnknownInstance {
		t.Errorf("unknown instance: %+v", r)
	}
}

// Instances of one service split the partitions; when one goes silent its
// partitions move to the others.
func TestAssignmentAndExpiry(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.InstanceTimeout = 300 * time.Millisecond })
	beat := func(id string) Reply {
		return h.do(map[string]any{"type": "heartbeat", "service": "svc", "instanceId": id})
	}
	a := h.register("svc", "a", map[string]any{"partitions": 4})
	if !slices.Equal(a.Partitions, []int{0, 1, 2, 3}) {
		t.Fatalf("a alone: %v", a.Partitions)
	}
	b := h.register("svc", "b", map[string]any{"partitions": 4})
	if !slices.Equal(b.Partitions, []int{1, 3}) || !slices.Equal(beat("a").Partitions, []int{0, 2}) {
		t.Fatalf("split: b %v", b.Partitions)
	}
	// Only a keeps beating; b expires.
	waitFor(t, "b to expire", func() bool { return len(beat("a").Partitions) == 4 })
	if r := beat("b"); r.Code != CodeUnknownInstance {
		t.Fatalf("expired b: %+v", r)
	}
}

// The bindings are the union of the live instances' wants.
func TestBindingUnion(t *testing.T) {
	h := newHarness(t, nil)
	q := h.names.PartitionQueue("u", 0)
	h.register("u", "a", map[string]any{"events": []string{"MESSAGE_CREATE"}})
	h.register("u", "b", map[string]any{"events": []string{"MESSAGE_DELETE"}})
	h.publish("MESSAGE_CREATE.guild.1.1")
	h.publish("MESSAGE_DELETE.guild.1.1")
	if got := h.drain(q); len(got) != 2 {
		t.Fatalf("union: %v", got)
	}
	h.do(map[string]any{"type": "unregister", "service": "u", "instanceId": "b"})
	h.publish("MESSAGE_CREATE.guild.1.1")
	h.publish("MESSAGE_DELETE.guild.1.1")
	if got := h.drain(q); !slices.Equal(got, []string{"MESSAGE_CREATE.guild.1.1"}) {
		t.Fatalf("after b left: %v", got)
	}
	// With no instances left the bindings stay, so nothing is missed.
	h.do(map[string]any{"type": "unregister", "service": "u", "instanceId": "a"})
	h.publish("MESSAGE_CREATE.guild.1.1")
	if got := h.drain(q); len(got) != 1 {
		t.Fatalf("no instances: %v", got)
	}
}

// Registrations survive a restart of control, and stale bindings saved
// before it are removed afterwards.
// The store is closed and reopened, as a process restart would.
func TestRestart(t *testing.T) {
	testutil.EachStore(t, testRestart)
}

func testRestart(t *testing.T, db testutil.StoreDB) {
	h := newHarness(t, func(c *Config) { c.Store = db.Open(t) })
	h.register("r", "a", map[string]any{"events": []string{"MESSAGE_CREATE"}})
	h.register("r", "b", map[string]any{"events": []string{"MESSAGE_DELETE"}})
	h.stop()
	h.st.Close()
	h.cfg.Store = db.Open(t)
	h.st = h.cfg.Store
	h.start()
	if r := h.do(map[string]any{"type": "heartbeat", "service": "r", "instanceId": "a"}); r.Status != StatusActive {
		t.Fatalf("heartbeat after restart: %+v", r)
	}
	h.do(map[string]any{"type": "unregister", "service": "r", "instanceId": "b"})
	h.publish("MESSAGE_DELETE.guild.1.1")
	if got := h.drain(h.names.PartitionQueue("r", 0)); len(got) != 0 {
		t.Fatalf("stale binding: %v", got)
	}
}

func TestServiceRemoval(t *testing.T) {
	h := newHarness(t, func(c *Config) { c.ServiceTTL = 300 * time.Millisecond })
	h.register("gone", "a", map[string]any{"events": []string{"INTERACTION_CREATE", "MESSAGE_CREATE"}})
	h.register("kept", "a", nil)
	q := h.names.PartitionQueue("gone", 0)
	if !h.exists(q) || !h.exists(h.names.InteractionsQueue("gone")) {
		t.Fatal("queues missing")
	}
	h.do(map[string]any{"type": "unregister", "service": "gone", "instanceId": "a"})
	waitFor(t, "the service TTL", func() bool { return !h.exists(q) })
	if h.exists(h.names.InteractionsQueue("gone")) {
		t.Fatal("interactions queue left")
	}
	if svs, _ := h.st.LoadServices(context.Background()); len(svs) != 1 || svs[0].Name != "kept" {
		t.Fatalf("saved: %+v", svs)
	}
	h.do(map[string]any{"type": "unregister", "service": "kept", "instanceId": "a", "removeService": true})
	if h.exists(h.names.PartitionQueue("kept", 0)) {
		t.Fatal("removeService left the queue")
	}
}

// In broadcast mode every instance gets every event.
func TestBroadcast(t *testing.T) {
	h := newHarness(t, nil)
	a := h.register("bc", "a", map[string]any{"mode": "broadcast"})
	b := h.register("bc", "b", map[string]any{"mode": "broadcast"})
	if len(a.Queues) != 1 || len(b.Queues) != 1 || a.Queues[0] == b.Queues[0] || len(a.Partitions) != 0 {
		t.Fatalf("queues %v %v", a, b)
	}
	h.publish("MESSAGE_CREATE.guild.1.1")
	for _, q := range []string{a.Queues[0], b.Queues[0]} {
		if got := h.drain(q); len(got) != 1 {
			t.Errorf("%s: %v", q, got)
		}
	}
	h.do(map[string]any{"type": "unregister", "service": "bc", "instanceId": "b"})
	if h.exists(b.Queues[0]) {
		t.Fatal("unregistered instance queue left")
	}
}

// A queue that exists with other settings (an operator changed a default)
// is reported, not replaced.
func TestQueueArgsConflict(t *testing.T) {
	h := newHarness(t, nil)
	ch, _ := h.conn.Channel()
	defer ch.Close()
	if _, err := ch.QueueDeclare(h.names.PartitionQueue("odd", 0), true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	r := h.register("odd", "a", nil)
	if r.Code != CodeQueueConfigConflict || !strings.Contains(r.Message, "PRECONDITION_FAILED") {
		t.Fatalf("reply %+v", r)
	}
	// Control keeps working.
	if r := h.register("fine", "a", nil); r.Status != StatusActive {
		t.Fatalf("after conflict: %+v", r)
	}
}
