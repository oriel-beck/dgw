package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/internal/testutil"
	"github.com/oriel-beck/dgw/spec"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

var rabbit *testutil.Rabbit

func TestMain(m *testing.M) { testutil.RunWithRabbit(m, &rabbit) }

func logger() *slog.Logger {
	if os.Getenv("DGW_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, nil))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// env is a running gateway against a fake Discord, with a queue bound to
// every event.
type env struct {
	t     *testing.T
	srv   *fakediscord.Server
	msgs  <-chan amqp.Delivery
	ch    *amqp.Channel
	done  chan error
	store store.Store
}

func startGateway(t *testing.T, ns string, fcfg fakediscord.Config, intents ...string) *env {
	t.Helper()
	return startGatewayWith(t, ns, fcfg, nil, intents...)
}

// startGatewayWith lets the test change the gateway's settings.
func startGatewayWith(t *testing.T, ns string, fcfg fakediscord.Config, tweak func(*Config), intents ...string) *env {
	t.Helper()
	testutil.NeedRabbit(t, rabbit)
	if fcfg.HeartbeatInterval == 0 {
		fcfg.HeartbeatInterval = 200 * time.Millisecond
	}
	srv := fakediscord.New(fcfg)
	t.Cleanup(srv.Close)

	conn, err := amqp.Dial(rabbit.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	names := broker.Names{Namespace: ns}
	if err := broker.DeclareExchanges(ch, names); err != nil {
		t.Fatal(err)
	}
	q := ns + ".test"
	if _, err := ch.QueueDeclare(q, true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := ch.QueueBind(q, "#", names.Events(), false, nil); err != nil {
		t.Fatal(err)
	}

	mask, err := spec.ParseNames(intents)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	e := &env{t: t, srv: srv, ch: ch, done: make(chan error, 1), store: openStore(t)}
	cfg := Config{
		Token: srv.Token(), APIURL: srv.URL() + "/api/v10", AMQPURL: rabbit.URL, Namespace: ns,
		Intents: mask, IdentifyInterval: 10 * time.Millisecond, Logger: logger(), Store: e.store,
		Session: func(c *session.Config) { c.MinBackoff = 20 * time.Millisecond }, box: testBox(),
	}
	if tweak != nil {
		tweak(&cfg)
		e.store = cfg.Store
	}
	go func() { e.done <- Run(ctx, cfg) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-e.done:
		case <-time.After(20 * time.Second):
			t.Error("gateway did not stop")
		}
	})
	waitFor(t, "sessions", func() bool {
		n := 0
		for _, s := range srv.Sessions() {
			if s.Connected {
				n++
			}
		}
		return n == max(fcfg.Shards, 1)
	})
	e.consume(q)
	return e
}

// bot is the store of the fake server's bot.
func (e *env) bot() store.Store { return e.store.App(e.srv.ApplicationID()) }

func (e *env) consume(q string) {
	msgs, err := e.ch.Consume(q, "", false, false, false, false, nil)
	if err != nil {
		e.t.Fatal(err)
	}
	e.msgs = msgs
}

func (e *env) next() amqp.Delivery {
	e.t.Helper()
	select {
	case d := <-e.msgs:
		_ = d.Ack(false)
		return d
	case <-time.After(15 * time.Second):
		e.t.Fatal("no message")
	}
	return amqp.Delivery{}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// The milestone 3 check: guild, direct-message and global events arrive
// under the right routing keys, with their properties.
func TestRoutingKeysEndToEnd(t *testing.T) {
	e := startGateway(t, "e2e", fakediscord.Config{},
		"GUILDS", "GUILD_MESSAGES", "DIRECT_MESSAGES", "MESSAGE_CONTENT")
	sid := e.srv.Sessions()[0].ID

	const guild = "81384788765712384"     // slot 2
	const dmChannel = "41771983423143937" // slot 38
	cases := []struct {
		ev      fakediscord.Event
		wantKey string
	}{
		{fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 81384788765712384,
			Data: json.RawMessage(`{"id":"10","guild_id":"` + guild + `","channel_id":"5","content":"guild"}`)},
			"MESSAGE_CREATE.guild.2." + guild},
		{fakediscord.Event{Name: "MESSAGE_CREATE", Scope: spec.ScopeDM,
			Data: json.RawMessage(`{"id":"11","channel_id":"` + dmChannel + `","content":"dm"}`)},
			"MESSAGE_CREATE.dm.38." + dmChannel},
		{fakediscord.Event{Name: "GUILD_UPDATE", GuildID: 81384788765712384,
			Data: json.RawMessage(`{"id":"` + guild + `","name":"renamed"}`)},
			"GUILD_UPDATE.guild.2." + guild},
		{fakediscord.Event{Name: "USER_UPDATE",
			Data: json.RawMessage(`{"id":"1001","username":"fakebot"}`)},
			"USER_UPDATE.global.0.0"},
		{fakediscord.Event{Name: "INTERACTION_CREATE", GuildID: 81384788765712384,
			Data: json.RawMessage(`{"id":"12","guild_id":"` + guild + `","channel_id":"5","type":2}`)},
			"INTERACTION_CREATE.guild.2." + guild},
		{fakediscord.Event{Name: "SOME_FUTURE_EVENT",
			Data: json.RawMessage(`{"x": [1, 2]}`)},
			"SOME_FUTURE_EVENT.global.0.0"},
	}
	for i, c := range cases {
		e.srv.Dispatch(c.ev)
		d := e.next()
		if d.RoutingKey != c.wantKey {
			t.Errorf("%s: routing key %s, want %s", c.ev.Name, d.RoutingKey, c.wantKey)
		}
		if d.Exchange != "e2e.events" || d.Type != c.ev.Name || string(d.Body) != string(c.ev.Data.(json.RawMessage)) {
			t.Errorf("%s: exchange %s type %s body %s", c.ev.Name, d.Exchange, d.Type, d.Body)
		}
		seq := i + 2 // READY is 1
		if d.MessageId != fmt.Sprintf("%s:%d", sid, seq) || d.DeliveryMode != amqp.Persistent ||
			d.ContentType != "application/json" || time.Since(d.Timestamp) > time.Minute {
			t.Errorf("%s: properties %+v", c.ev.Name, d)
		}
		pos, _ := d.Headers["x-dgw-pos"].(string)
		if d.Headers["x-dgw-v"] != int32(1) || d.Headers["x-dgw-shard"] != "0/1" || !strings.HasSuffix(pos, fmt.Sprintf("-%d", seq)) {
			t.Errorf("%s: headers %v", c.ev.Name, d.Headers)
		}
		if ms, ok := d.Headers["x-dgw-received-ms"].(int64); !ok || time.Since(time.UnixMilli(ms)) > time.Minute ||
			ms/1000 != d.Timestamp.Unix() {
			t.Errorf("%s: x-dgw-received-ms %v (%T), timestamp %v", c.ev.Name, d.Headers["x-dgw-received-ms"], d.Headers["x-dgw-received-ms"], d.Timestamp)
		}
	}
}

// With several shards each guild's events come from its own shard.
func TestShardsPublish(t *testing.T) {
	e := startGateway(t, "shards", fakediscord.Config{Shards: 4, MaxConcurrency: 4}, "GUILD_MESSAGES")
	for shard := 0; shard < 4; shard++ {
		gid := uint64(shard+4) << 22 // shard = (gid >> 22) % 4
		e.srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: gid,
			Data: map[string]any{"id": fmt.Sprint(shard), "guild_id": fmt.Sprint(gid)}})
		d := e.next()
		if want := fmt.Sprintf("%d/4", shard); d.Headers["x-dgw-shard"] != want {
			t.Fatalf("guild on shard %d published by %v", shard, d.Headers["x-dgw-shard"])
		}
		if want := fmt.Sprintf("MESSAGE_CREATE.guild.%d.%d", (shard+4)%64, gid); d.RoutingKey != want {
			t.Fatalf("key %s, want %s", d.RoutingKey, want)
		}
	}
}

// RabbitMQ closing the gateway's connection loses nothing: every event
// arrives at least once.
func TestBrokerReconnect(t *testing.T) {
	e := startGateway(t, "reconnect", fakediscord.Config{}, "GUILD_MESSAGES")
	// The test's own connection is closed too. Its consumer acks
	// manually, so anything it had not acked goes back to the durable
	// queue, which is read again afterwards.
	const n = 400
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		for i := 0; i < n; i++ {
			e.srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22,
				Data: map[string]any{"id": fmt.Sprint(i), "guild_id": "4194304"}})
			time.Sleep(10 * time.Millisecond)
		}
	}()
	time.Sleep(time.Second)
	rabbit.CloseConnections(t)
	<-sent

	conn, err := amqp.Dial(rabbit.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, _ := conn.Channel()
	msgs, err := ch.Consume("reconnect.test", "", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	deadline := time.After(30 * time.Second)
	for len(seen) < n {
		select {
		case d := <-msgs:
			var m struct {
				ID string `json:"id"`
			}
			_ = json.Unmarshal(d.Body, &m)
			seen[m.ID] = true
		case <-deadline:
			t.Fatalf("got %d of %d events", len(seen), n)
		}
	}
}

// The milestone 4 check: stopping and starting RabbitMQ loses nothing while
// the session is still resumable. With small limits the session pauses
// (closes with 4200) until the broker is back, then resumes.
func TestBrokerOutage(t *testing.T) {
	for _, tc := range []struct {
		name  string
		tweak func(*Config)
	}{
		{"roomy", nil},
		{"tight", func(c *Config) { c.MaxPendingBytes, c.QueueBytes = 8<<10, 8<<10 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ns := "outage-" + tc.name
			e := startGatewayWith(t, ns, fakediscord.Config{}, tc.tweak, "GUILD_MESSAGES", "MESSAGE_CONTENT")
			const n = 600
			sent := make(chan struct{})
			go func() {
				defer close(sent)
				for i := 0; i < n; i++ {
					e.srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22,
						Data: map[string]any{"id": fmt.Sprint(i), "guild_id": "4194304",
							"content": strings.Repeat("x", 100)}})
					time.Sleep(10 * time.Millisecond)
				}
			}()
			time.Sleep(time.Second)
			rabbit.Restart(t, 3*time.Second)
			<-sent

			// The test's channel died with the broker; read the durable queue again.
			conn, err := amqp.Dial(rabbit.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			ch, _ := conn.Channel()
			msgs, err := ch.Consume(ns+".test", "", true, false, false, false, nil)
			if err != nil {
				t.Fatal(err)
			}
			seen := map[string]string{}
			deadline := time.After(30 * time.Second)
			for len(seen) < n {
				select {
				case d := <-msgs:
					var m struct {
						ID string `json:"id"`
					}
					_ = json.Unmarshal(d.Body, &m)
					if prev, ok := seen[m.ID]; ok && prev != d.MessageId {
						t.Fatalf("event %s arrived as %s and %s", m.ID, prev, d.MessageId)
					}
					seen[m.ID] = d.MessageId
				case <-deadline:
					t.Fatalf("got %d of %d events", len(seen), n)
				}
			}
			st := e.srv.Stats()
			t.Logf("identifies %d, resumes %d", st.Identifies, st.Resumes)
			if st.Identifies != 1 {
				t.Fatalf("%d logins; the session must survive the outage", st.Identifies)
			}
			if tc.tweak != nil && st.Resumes == 0 {
				t.Fatal("the session never paused; the limits are not small enough to test it")
			}
		})
	}
}

// A refused session stops the gateway with Discord's error.
func TestDisallowedIntentStops(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	srv := fakediscord.New(fakediscord.Config{NoPrivileged: true})
	defer srv.Close()
	mask, _ := spec.ParseNames([]string{"GUILD_MEMBERS"})
	err := Run(context.Background(), Config{box: testBox(),
		Token: srv.Token(), APIURL: srv.URL() + "/api/v10", AMQPURL: rabbit.URL, Namespace: "refused",
		Intents: mask, Logger: logger(), Store: openStore(t),
	})
	var ce *session.CloseError
	if !errors.As(err, &ce) || ce.Code != 4014 {
		t.Fatalf("Run returned %v", err)
	}
}

// openStore opens an empty store: SQLite, or PostgreSQL with
// DGW_TEST_STORE=postgres.
func openStore(t *testing.T) store.Store {
	t.Helper()
	return testutil.NewStoreDB(t).Open(t)
}

// An instance registers through control and gets events from the fake
// Discord in its partition queue.
func TestRegistration(t *testing.T) {
	e := startGateway(t, "reg", fakediscord.Config{}, "GUILD_MESSAGES")
	names := broker.Names{Namespace: "reg"}
	replies, err := e.ch.Consume("amq.rabbitmq.reply-to", "", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	body := `{"type":"register","v":1,"service":"echo","instanceId":"i1","intents":["GUILD_MESSAGES"]}`
	var r control.Reply
	waitFor(t, "a reply from control", func() bool {
		if err := e.ch.PublishWithContext(context.Background(), names.Control(), broker.ControlKey, false, false,
			amqp.Publishing{ReplyTo: "amq.rabbitmq.reply-to", Body: []byte(body)}); err != nil {
			t.Fatal(err)
		}
		select {
		case d := <-replies:
			_ = json.Unmarshal(d.Body, &r)
			return true
		case <-time.After(time.Second):
			return false // control not consuming yet; the request expired unrouted
		}
	})
	if r.Status != control.StatusActive || len(r.Queues) != 1 || r.ShardsReady != "1/1" {
		t.Fatalf("reply %+v", r)
	}
	e.srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22,
		Data: map[string]any{"id": "1", "guild_id": "4194304"}})
	msgs, err := e.ch.Consume(r.Queues[0], "", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case d := <-msgs:
		if d.Type != "MESSAGE_CREATE" {
			t.Fatalf("got %s", d.Type)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("no event in the service queue")
	}
}

// Everything the gateway saves is under the bot's application ID.
func TestStateKeyedByApplication(t *testing.T) {
	testutil.EachStore(t, func(t *testing.T, db testutil.StoreDB) { testStateKeyedByApplication(t, db) })
}

func testStateKeyedByApplication(t *testing.T, db testutil.StoreDB) {
	ns := "appkey-" + db.Kind
	e := startGatewayWith(t, ns, fakediscord.Config{ApplicationID: 4242, Guilds: []fakediscord.Guild{{ID: 1 << 22}}},
		func(c *Config) { c.Store = db.Open(t) }, "GUILDS")
	newRPC(t, ns).register("svc", "i1", "GUILDS")
	ctx := context.Background()
	waitFor(t, "saved state", func() bool {
		sh, _ := e.store.App(4242).LoadShards(ctx)
		c, _ := e.store.App(4242).LoadCache(ctx)
		return len(sh) == 1 && sh[0].SessionID != "" && len(c) > 0
	})
	if apps, err := e.store.Apps(ctx); err != nil || len(apps) != 1 || apps[0] != 4242 {
		t.Fatalf("apps %v %v", apps, err)
	}
	for _, key := range []string{"rest.secret", "cache.self"} {
		if _, ok, _ := e.store.App(4242).LoadValue(ctx, key); !ok {
			t.Errorf("%s not saved under the application", key)
		}
	}
	if sv, _ := e.store.App(4242).LoadServices(ctx); len(sv) != 1 {
		t.Errorf("services %+v", sv)
	}
	if sh, _ := e.store.LoadShards(ctx); len(sh) != 0 {
		t.Errorf("shards saved outside the application: %+v", sh)
	}
}

// The bot's exchanges, queues and status messages live in its own
// endpoint (here a vhost and user of its own), while control requests stay
// on AMQP_URL.
func TestBotEndpoint(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	rabbit.Ctl(t, "add_vhost", "dgw-4243")
	rabbit.Ctl(t, "add_user", "dgw-4243", "botpass")
	rabbit.Ctl(t, "set_permissions", "-p", "dgw-4243", "dgw-4243", ".*", ".*", ".*")
	u, err := url.Parse(rabbit.URL)
	if err != nil {
		t.Fatal(err)
	}
	u.User, u.Path = url.UserPassword("dgw-4243", "botpass"), "/dgw-4243"
	botURL := u.String()

	srv := fakediscord.New(fakediscord.Config{ApplicationID: 4243, HeartbeatInterval: 200 * time.Millisecond,
		Guilds: []fakediscord.Guild{{ID: 1 << 22}}})
	t.Cleanup(srv.Close)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	var asked atomic.Uint64
	go func() {
		done <- Run(ctx, Config{box: testBox(), Token: srv.Token(), APIURL: srv.URL() + "/api/v10", AMQPURL: rabbit.URL,
			Namespace: "botep", IdentifyInterval: 10 * time.Millisecond, Logger: logger(), Store: openStore(t),
			Intents: 1 | 1<<9, // GUILDS, GUILD_MESSAGES
			Session: func(c *session.Config) { c.MinBackoff = 20 * time.Millisecond },
			Broker: func(_ context.Context, appID uint64) (broker.Endpoint, error) {
				asked.Store(appID)
				return broker.Endpoint{URL: botURL, Names: broker.Names{Namespace: "botep"}}, nil
			}})
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})

	rep := newRPC(t, "botep").register("svc", "i1", "GUILDS", "GUILD_MESSAGES")
	if asked.Load() != 4243 || len(rep.Queues) != 1 {
		t.Fatalf("asked for %d; reply %+v", asked.Load(), rep)
	}
	conn, err := amqp.Dial(botURL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	ch, _ := conn.Channel()
	msgs, err := ch.Consume(rep.Queues[0], "", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("the reply's queue is not in the bot's vhost: %v", err)
	}
	srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22,
		Data: map[string]any{"id": "7", "guild_id": "4194304", "channel_id": "5", "content": "hi"}})
	select {
	case d := <-msgs:
		if d.Type != "MESSAGE_CREATE" {
			t.Fatalf("got %s", d.Type)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("no event in the bot's vhost")
	}

	// The default vhost holds only control: no events exchange, no queues.
	dconn, err := amqp.Dial(rabbit.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { dconn.Close() })
	for _, ex := range []string{"botep.events", "botep.status", "botep.s.svc"} {
		c, _ := dconn.Channel()
		if err := c.ExchangeDeclarePassive(ex, "topic", true, false, false, false, nil); err == nil {
			t.Errorf("%s exists on the control vhost", ex)
		}
	}
	c, _ := dconn.Channel()
	if _, err := c.QueueDeclarePassive(rep.Queues[0], true, false, false, false, nil); err == nil {
		t.Errorf("%s exists on the control vhost", rep.Queues[0])
	}
}

var (
	testBoxOnce sync.Once
	testBoxV    *joinkey.Box
)

// testBox seals the REST secrets of bots that tests run without the bot
// manager.
func testBox() *joinkey.Box {
	testBoxOnce.Do(func() {
		tk, _ := joinkey.NewTokenKey()
		testBoxV, _ = joinkey.NewBox(tk)
	})
	return testBoxV
}
