package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/internal/rabbitadmin"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/testutil"
	"github.com/oriel-beck/dgw/internal/testutil/instance"
	"github.com/oriel-beck/dgw/spec/spectest"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

var botsNS atomic.Int64

// botsEnv is the bot manager against fake bots behind one fake Discord
// address, with per-bot vhosts unless a test picks prefix isolation.
type botsEnv struct {
	t     *testing.T
	ns    string
	key   string
	multi *fakediscord.Multi
	db    testutil.StoreDB
	cfg   BotsConfig
	logs  *syncBuffer
	admin *rabbitadmin.Client
	// instanceTimeout is control's (default 5s).
	instanceTimeout time.Duration
}

const bootstrapPW = "bootstrap-password"

func newBotsEnv(t *testing.T, tweak func(*BotsConfig), fakes ...*fakediscord.Server) *botsEnv {
	t.Helper()
	testutil.NeedRabbit(t, rabbit)
	key, _ := joinkey.Generate()
	hash, err := joinkey.HashMinimum(key)
	if err != nil {
		t.Fatal(err)
	}
	keys, _ := joinkey.Parse(hash)
	tk, _ := joinkey.NewTokenKey()
	box, _ := joinkey.NewBox(tk)
	admin, err := rabbitadmin.New(rabbit.AdminURL)
	if err != nil {
		t.Fatal(err)
	}
	multi := fakediscord.NewMulti(fakes...)
	t.Cleanup(multi.Close)
	e := &botsEnv{t: t, ns: fmt.Sprintf("bt%d", botsNS.Add(1)), key: key, multi: multi,
		db: testutil.NewSQLiteDB(t), logs: &syncBuffer{}, admin: admin, instanceTimeout: 5 * time.Second}
	e.cfg = BotsConfig{
		Bot: Config{APIURL: multi.URL() + "/api/v10", AMQPURL: rabbit.URL, Namespace: e.ns,
			IdentifyInterval: 10 * time.Millisecond,
			Session:          func(c *session.Config) { c.MinBackoff = 20 * time.Millisecond },
			Control: func(c *control.Config) {
				c.InstanceTimeout, c.ExpiryInterval, c.HeartbeatInterval = e.instanceTimeout, 20*time.Millisecond, time.Second
				c.Observe = func(req []byte, reply control.Reply) {
					b, _ := json.Marshal(reply)
					spectest.Validate(t, "control/reply.schema.json", b)
				}
			}},
		JoinKeys: keys, Box: box, Admin: admin, BootstrapPassword: bootstrapPW, AllowTokens: true,
		CheckInterval: 50 * time.Millisecond, RetryMin: 100 * time.Millisecond,
		Logger: slog.New(slog.NewTextHandler(e.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
	}
	if os.Getenv("DGW_TEST_LOG") != "" {
		e.cfg.Logger = slog.New(slog.NewTextHandler(ioMulti{e.logs, os.Stderr}, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	if tweak != nil {
		tweak(&e.cfg)
	}
	return e
}

type ioMulti struct {
	a, b interface{ Write([]byte) (int, error) }
}

func (m ioMulti) Write(p []byte) (int, error) { m.a.Write(p); return m.b.Write(p) }

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// run starts the manager on a new handle to the store; stop stops it.
func (e *botsEnv) run() (stop func()) {
	t := e.t
	cfg := e.cfg
	cfg.Store = e.db.Open(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- RunBots(ctx, cfg) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("RunBots: %v", err)
				}
			case <-time.After(30 * time.Second):
				t.Error("the bot manager did not stop")
			}
		})
	}
	t.Cleanup(stop)
	return stop
}

// amqpURL is RabbitMQ's address with this login and vhost ("" keeps
// rabbit.URL's).
func amqpURL(user, password, vhost string) string {
	u, _ := url.Parse(rabbit.URL)
	if user != "" {
		u.User = url.UserPassword(user, password)
		u.Path = "/" + vhost
	}
	return u.String()
}

// client connects like an instance: with the bootstrap login (or, with
// prefix isolation, rabbit.URL's), waiting for control to listen.
func (e *botsEnv) client(token string) *instance.Client {
	e.t.Helper()
	conn := instance.BootstrapURL(rabbit.URL, e.ns, bootstrapPW)
	watch := instance.VhostURL(rabbit.URL, BootstrapVhost(e.ns))
	if e.cfg.Isolation == IsolationPrefix {
		conn, watch = rabbit.URL, rabbit.URL
	}
	return instance.Dial(e.t, conn, watch, e.ns, token, e.key)
}

// consume reads a queue with a bot's login.
func consume(t *testing.T, u, queue string) <-chan amqp.Delivery {
	t.Helper()
	conn, err := amqp.Dial(u)
	if err != nil {
		t.Fatalf("connecting with the bot's login: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	ch, _ := conn.Channel()
	msgs, err := ch.Consume(queue, "", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("consuming %s: %v", queue, err)
	}
	return msgs
}

func nextEvent(t *testing.T, msgs <-chan amqp.Delivery, name string) amqp.Delivery {
	t.Helper()
	deadline := time.After(15 * time.Second)
	for {
		select {
		case d := <-msgs:
			if d.Type == name {
				return d
			}
		case <-deadline:
			t.Fatalf("no %s event", name)
		}
	}
}

func fakeBot(app uint64, guild uint64) *fakediscord.Server {
	return fakediscord.New(fakediscord.Config{Token: fmt.Sprintf("token-%d", app), ApplicationID: app,
		BotUserID: app + 1, IdentifyInterval: 10 * time.Millisecond, HeartbeatInterval: time.Second,
		Guilds: []fakediscord.Guild{{ID: guild}}})
}

func connected(srv *fakediscord.Server) int {
	n := 0
	for _, s := range srv.Sessions() {
		if s.Connected {
			n++
		}
	}
	return n
}

func (e *botsEnv) vhostExists(app uint64) bool {
	ok, err := e.admin.VhostExists(context.Background(), fmt.Sprintf("%s-%d", e.ns, app))
	if err != nil {
		e.t.Fatal(err)
	}
	return ok
}

// A bot joins with the key and its token alone; a second bot starts with
// no operator action and the first sees no change. Each bot's login and
// REST secret reach only that bot, and no token, key or password is
// logged or saved in plain text.
func TestBotsJoin(t *testing.T) {
	a, b := fakeBot(5001, 1<<22), fakeBot(5002, 2<<22)
	defer a.Close()
	defer b.Close()
	e := newBotsEnv(t, nil, a, b)
	e.run()

	ca := e.client(a.Token())
	ra := ca.Register("svc", "i1", "GUILDS")
	if ra.Status == control.StatusRejected || ra.ApplicationID != "5001" || ra.Broker == nil || ra.RestSecret == "" {
		t.Fatalf("register: %+v", ra)
	}
	if ra.Broker.Vhost != e.ns+"-5001" || ra.Broker.Username != e.ns+"-5001" || len(ra.Broker.Password) < 40 {
		t.Fatalf("login %+v", ra.Broker)
	}
	loginA := amqpURL(ra.Broker.Username, ra.Broker.Password, ra.Broker.Vhost)
	msgsA := consume(t, loginA, ra.Queues[0])
	waitFor(t, "bot A's session", func() bool { return connected(a) == 1 })
	a.SetChannel(1<<22, map[string]any{"id": "77", "name": "a"})
	nextEvent(t, msgsA, "CHANNEL_CREATE")

	// A second bot: its shards start, the first bot's session stays.
	before := a.Stats()
	cb := e.client(b.Token())
	rb := cb.Register("svc", "i1", "GUILDS")
	if rb.ApplicationID != "5002" || rb.Broker == nil || rb.RestSecret == ra.RestSecret {
		t.Fatalf("second bot: %+v", rb)
	}
	waitFor(t, "bot B's session", func() bool { return connected(b) == 1 })
	msgsB := consume(t, amqpURL(rb.Broker.Username, rb.Broker.Password, rb.Broker.Vhost), rb.Queues[0])
	b.SetChannel(2<<22, map[string]any{"id": "78", "name": "b"})
	nextEvent(t, msgsB, "CHANNEL_CREATE")
	if after := a.Stats(); after.Identifies != before.Identifies || after.Resumes != before.Resumes || connected(a) != 1 {
		t.Fatalf("bot A changed when B joined: %+v -> %+v", before, after)
	}

	// A's login cannot open B's vhost, nor create queues in its own.
	if _, err := amqp.Dial(amqpURL(ra.Broker.Username, ra.Broker.Password, rb.Broker.Vhost)); err == nil {
		t.Fatal("bot A's login opened bot B's vhost")
	}
	conn, _ := amqp.Dial(loginA)
	defer conn.Close()
	ch, _ := conn.Channel()
	if _, err := ch.QueueDeclare("mine", false, true, false, false, nil); err == nil {
		t.Fatal("bot A's login declared a queue")
	}
	// Each REST secret reaches its own bot only.
	base := strings.TrimSuffix(ra.RestURL, "/api/v10")
	for _, c := range []struct {
		secret string
		srv    *fakediscord.Server
		app    string
	}{{ra.RestSecret, a, "5001"}, {rb.RestSecret, b, "5002"}} {
		code, body := stateGet(t, base+StatePrefix+"/self", "Bot "+c.secret)
		if code != 200 || !strings.Contains(body, `"`+c.app+`"`) {
			t.Fatalf("self with %s's secret: %d %s", c.app, code, body)
		}
		n := c.srv.RESTStats().Requests
		req, _ := http.NewRequest("GET", base+"/api/v10/users/@me", nil)
		req.Header.Set("Authorization", "Bot "+c.secret)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if code := resp.StatusCode; code != 200 {
			t.Fatalf("REST with %s's secret: %d", c.app, code)
		}
		if c.srv.RESTStats().Requests != n+1 {
			t.Fatalf("bot %s's REST call did not reach its own token", c.app)
		}
	}
	if code, _ := stateGet(t, base+StatePrefix+"/self", "Bot wrong"); code != 401 {
		t.Fatalf("wrong secret: %d", code)
	}

	// Later requests carry the bot key.
	if !regexp.MustCompile(`^dgwk_[A-Za-z0-9_-]{43}$`).MatchString(ra.BotKey) || ra.BotKey == rb.BotKey {
		t.Fatalf("bot keys %q %q", ra.BotKey, rb.BotKey)
	}
	if r := ca.Heartbeat("svc", "i1"); r.Status == control.StatusRejected {
		t.Fatalf("heartbeat: %+v", r)
	}

	// Nothing secret in the logs or the state file.
	secrets := []string{a.Token(), b.Token(), e.key, ra.Broker.Password, rb.Broker.Password, bootstrapPW, ra.BotKey, rb.BotKey}
	logs := e.logs.String()
	files, _ := filepath.Glob(filepath.Join(filepath.Dir(e.db.Path()), "*"))
	var saved []byte
	for _, f := range files {
		b, _ := os.ReadFile(f)
		saved = append(saved, b...)
	}
	if len(saved) == 0 {
		t.Fatal("no state file read")
	}
	for _, s := range secrets {
		if strings.Contains(logs, s) {
			t.Errorf("a secret (%.6s...) is in the logs", s)
		}
		if bytes.Contains(saved, []byte(s)) {
			t.Errorf("a secret (%.6s...) is saved in plain text", s)
		}
	}
}

// Wrong keys, rejected tokens and plain AMQP create nothing; wrong keys
// from one reply address are refused for a minute after 5.
func TestJoinRefused(t *testing.T) {
	a := fakeBot(5011, 1<<22)
	defer a.Close()
	e := newBotsEnv(t, nil, a)
	stop := e.run()
	c := e.client(a.Token())
	nothing := func(what string) {
		t.Helper()
		if e.vhostExists(5011) {
			t.Fatalf("%s: a vhost was created", what)
		}
		st := e.db.Open(t)
		if apps, _ := st.Apps(context.Background()); len(apps) != 0 {
			t.Fatalf("%s: state saved for %v", what, apps)
		}
		if a.Stats().Identifies != 0 {
			t.Fatalf("%s: logged in", what)
		}
	}
	reg := func(c *instance.Client, key string) control.Reply {
		return c.Do(map[string]any{"type": "register", "service": "svc", "instanceId": "i1", "intents": []string{"GUILDS"}, "joinKey": key})
	}
	if r := reg(c, strings.Repeat("x", 43)); r.Code != control.CodeJoinKeyInvalid {
		t.Fatalf("wrong key: %+v", r)
	}
	if r := reg(c, "short"); r.Code != control.CodeJoinKeyInvalid {
		t.Fatalf("short key: %+v", r)
	}
	bad := e.client("token-wrong")
	if r := bad.Register("svc", "i1", "GUILDS"); r.Code != control.CodeBotTokenInvalid {
		t.Fatalf("rejected token: %+v", r)
	}
	nothing("refused registrations")
	for range 3 {
		reg(c, strings.Repeat("y", 43))
	}
	// The fifth failure blocks this reply address, even for the right key.
	if r := reg(c, e.key); r.Code != control.CodeJoinRateLimited || r.RetryAfterMs < 50_000 {
		t.Fatalf("after 5 wrong keys: %+v", r)
	}
	if !strings.Contains(e.logs.String(), "wrong join key") || strings.Contains(e.logs.String(), strings.Repeat("y", 43)) {
		t.Fatal("failures must be logged, without the key")
	}
	nothing("rate limited")
	// Another connection still joins.
	if r := e.client(a.Token()).Register("svc", "i1", "GUILDS"); r.ApplicationID != "5011" {
		t.Fatalf("right key from another address: %+v", r)
	}
	stop()

	// Over plain AMQP to a public address, nothing is accepted.
	b := fakeBot(5012, 1<<22)
	defer b.Close()
	e2 := newBotsEnv(t, func(c *BotsConfig) { c.AllowTokens = false }, b)
	e2.run()
	if r := e2.client(b.Token()).Register("svc", "i1", "GUILDS"); r.Code != control.CodeInsecureTransport {
		t.Fatalf("plain AMQP: %+v", r)
	}
	if e2.vhostExists(5012) || b.Stats().Identifies != 0 {
		t.Fatal("plain AMQP created the bot")
	}
}

// A bot with no live instance for BOT_TTL leaves: sessions closed with
// 1000, then its token, state, queues, vhost and users deleted. unregister
// with removeBot makes another leave at once.
func TestBotsLeave(t *testing.T) {
	a, b := fakeBot(5021, 1<<22), fakeBot(5022, 2<<22)
	defer a.Close()
	defer b.Close()
	e := newBotsEnv(t, func(c *BotsConfig) { c.BotTTL = 1500 * time.Millisecond }, a, b)
	e.instanceTimeout = 400 * time.Millisecond
	e.run()
	ca, cb := e.client(a.Token()), e.client(b.Token())
	if r := ca.Register("svc", "i1", "GUILDS"); r.ApplicationID != "5021" {
		t.Fatalf("%+v", r)
	}
	start := time.Now() // A's last request: from here A goes silent
	rb := cb.Register("svc", "i1", "GUILDS")
	waitFor(t, "both sessions", func() bool { return connected(a) == 1 && connected(b) == 1 })
	// B keeps sending heartbeats; A goes silent.
	hb, stopHB := context.WithCancel(context.Background())
	defer stopHB()
	go func() {
		for hb.Err() == nil {
			cb.Heartbeat("svc", "i1")
			time.Sleep(100 * time.Millisecond)
		}
	}()
	gone := func(srv *fakediscord.Server, app uint64) bool {
		ss := srv.Sessions()
		return !e.vhostExists(app) && len(ss) > 0 && !ss[0].Connected && !ss[0].Resumable
	}
	waitFor(t, "bot A to leave", func() bool { return gone(a, 5021) })
	if took := time.Since(start); took < 1500*time.Millisecond {
		t.Fatalf("left %v after its last request, before BOT_TTL", took)
	}
	// The saved state goes last, so a crash halfway leaves the record to
	// finish from.
	st := e.db.Open(t)
	waitFor(t, "the saved state deleted", func() bool {
		apps, _ := st.Apps(context.Background())
		for _, app := range apps {
			if app == 5021 {
				return false
			}
		}
		return true
	})
	if users, _ := e.admin.Users(context.Background(), e.ns+"-5021"); len(users) != 0 {
		t.Fatalf("users left behind: %v", users)
	}
	if r := ca.Heartbeat("svc", "i1"); r.Code != control.CodeBotKeyInvalid {
		t.Fatalf("heartbeat after leaving: %+v", r)
	}
	if connected(b) != 1 || !e.vhostExists(5022) {
		t.Fatal("bot B was affected")
	}
	stopHB()
	if r := cb.Do(map[string]any{"type": "unregister", "service": "svc", "instanceId": "i1", "removeBot": true}); r.Status != control.StatusRemoved {
		t.Fatalf("removeBot: %+v", r)
	}
	waitFor(t, "bot B to leave at once", func() bool { return gone(b, 5022) })
	if _, err := amqp.Dial(amqpURL(rb.Broker.Username, rb.Broker.Password, rb.Broker.Vhost)); err == nil {
		t.Fatal("bot B's login still works")
	}
	// The bot joins again from scratch.
	if r := e.client(a.Token()).Register("svc", "i2", "GUILDS"); r.ApplicationID != "5021" || r.Broker == nil {
		t.Fatalf("joining again: %+v", r)
	}
}

// Restarting dgw inside BOT_TTL resumes every bot: no logins.
func TestBotsRedeploy(t *testing.T) {
	a := fakeBot(5031, 1<<22)
	defer a.Close()
	e := newBotsEnv(t, nil, a)
	stop := e.run()
	ca := e.client(a.Token())
	ra := ca.Register("svc", "i1", "GUILDS")
	waitFor(t, "the session", func() bool { return connected(a) == 1 })
	time.Sleep(300 * time.Millisecond) // a save
	stop()
	before := a.Stats()
	e.run()
	waitFor(t, "the resume", func() bool { return a.Stats().Resumes > before.Resumes && connected(a) == 1 })
	if a.Stats().Identifies != before.Identifies {
		t.Fatal("the restart logged in again")
	}
	// The instance carries on: same bot key, login and queue.
	ca = e.client("")
	ca.BotKey = ra.BotKey
	if r := ca.Heartbeat("svc", "i1"); r.Status == control.StatusRejected {
		t.Fatalf("heartbeat after the restart: %+v", r)
	}
	msgs := consume(t, amqpURL(ra.Broker.Username, ra.Broker.Password, ra.Broker.Vhost), ra.Queues[0])
	a.SetChannel(1<<22, map[string]any{"id": "79", "name": "x"})
	nextEvent(t, msgs, "CHANNEL_CREATE")
}

// rotate_credentials sets a new login; the old one works for the grace
// period, then its user is deleted.
func TestRotateCredentials(t *testing.T) {
	a := fakeBot(5041, 1<<22)
	defer a.Close()
	e := newBotsEnv(t, func(c *BotsConfig) { c.RotateGrace = 1500 * time.Millisecond }, a)
	e.run()
	ca := e.client(a.Token())
	ra := ca.Register("svc", "i1", "GUILDS")
	old := amqpURL(ra.Broker.Username, ra.Broker.Password, ra.Broker.Vhost)
	r := ca.Do(map[string]any{"type": "rotate_credentials", "service": "svc", "instanceId": "i1"})
	if r.Status != control.StatusOK || r.Broker == nil || r.Broker.Username == ra.Broker.Username || r.Broker.Password == ra.Broker.Password {
		t.Fatalf("rotate: %+v", r)
	}
	consume(t, amqpURL(r.Broker.Username, r.Broker.Password, r.Broker.Vhost), ra.Queues[0])
	if c, err := amqp.Dial(old); err != nil {
		t.Fatalf("the old login stopped at once: %v", err)
	} else {
		c.Close()
	}
	waitFor(t, "the old login to stop", func() bool {
		c, err := amqp.Dial(old)
		if err == nil {
			c.Close()
		}
		return err != nil
	})
	// Later registrations get the new login.
	if r2 := ca.Register("svc", "i2", "GUILDS"); r2.Broker == nil || r2.Broker.Password != r.Broker.Password {
		t.Fatalf("register after rotating: %+v", r2)
	}
}

// A token Discord starts rejecting stops only that bot; heartbeats then
// get BOT_TOKEN_INVALID until it registers with a working token.
func TestRevokedTokenStopsOneBot(t *testing.T) {
	a, b := fakeBot(5051, 1<<22), fakeBot(5052, 2<<22)
	defer a.Close()
	defer b.Close()
	e := newBotsEnv(t, nil, a, b)
	e.run()
	ca, cb := e.client(a.Token()), e.client(b.Token())
	ca.Register("svc", "i1", "GUILDS")
	rb := cb.Register("svc", "i1", "GUILDS")
	waitFor(t, "both sessions", func() bool { return connected(a) == 1 && connected(b) == 1 })
	before := b.Stats()
	// A reset token: Discord drops the session and refuses to resume it.
	a.SetTokenValid(false)
	for _, s := range a.Sessions() {
		_ = a.Disconnect(s.ID, 4000)
	}
	waitFor(t, "BOT_TOKEN_INVALID", func() bool { return ca.Heartbeat("svc", "i1").Code == control.CodeBotTokenInvalid })
	if r := cb.Heartbeat("svc", "i1"); r.Status == control.StatusRejected || connected(b) != 1 || b.Stats().Identifies != before.Identifies {
		t.Fatalf("bot B was affected: %+v", r)
	}
	_ = rb
	a.SetTokenValid(true)
	// The operator registers once with the (again) working token; the
	// bot key stays the same, since the token did not change.
	key := ca.BotKey
	ca.BotKey = ""
	if r := ca.Register("svc", "i1", "GUILDS"); r.Status == control.StatusRejected || r.BotKey != key {
		t.Fatalf("register with the working token: %+v", r)
	}
	waitFor(t, "bot A back", func() bool { return connected(a) == 1 })
}

// A token register works on every connect: later instances may register
// with the token and join key, or with the bot key. The token is refused
// on other requests, rotate_credentials renews the key (the old one works
// for RotateGrace), and a new token replaces the key at once.
func TestBotKey(t *testing.T) {
	a := fakeBot(5061, 1<<22)
	defer a.Close()
	e := newBotsEnv(t, func(c *BotsConfig) { c.RotateGrace = 1500 * time.Millisecond }, a)
	e.run()
	ca := e.client(a.Token())
	k1 := ca.Register("svc", "i1", "GUILDS").BotKey
	if k1 == "" {
		t.Fatal("no bot key")
	}

	// A second instance with only the bot key: no token, no join key.
	cb := e.client("")
	cb.BotKey = k1
	r := cb.Register("svc", "i2", "GUILDS")
	if r.Status == control.StatusRejected || r.ApplicationID != "5061" || r.BotKey != k1 || r.Broker == nil || r.RestSecret == "" {
		t.Fatalf("register with the bot key: %+v", r)
	}
	// A later instance may register with the token and join key again.
	ct := e.client(a.Token())
	rt := ct.Register("svc", "i-token", "GUILDS")
	if rt.Status == control.StatusRejected || rt.ApplicationID != "5061" || rt.BotKey != k1 {
		t.Fatalf("register again with the token: %+v", rt)
	}
	if r := ct.Heartbeat("svc", "i-token"); r.Status == control.StatusRejected {
		t.Fatalf("heartbeat after a token register: %+v", r)
	}
	if r := cb.DoUnchecked(map[string]any{"type": "heartbeat", "service": "svc", "instanceId": "i2", "bot": map[string]any{"token": a.Token()}}); r.Code != control.CodeBadRequest {
		t.Fatalf("heartbeat with the token: %+v", r)
	}
	if r := cb.DoUnchecked(map[string]any{"type": "heartbeat", "service": "svc", "instanceId": "i2", "bot": map[string]any{"token": a.Token(), "key": k1}}); r.Code != control.CodeBadRequest {
		t.Fatalf("heartbeat with both: %+v", r)
	}
	unknown := e.client("")
	unknown.BotKey = "dgwk_" + strings.Repeat("A", 43)
	if r := unknown.Heartbeat("svc", "i2"); r.Code != control.CodeBotKeyInvalid {
		t.Fatalf("unknown key: %+v", r)
	}
	if r := cb.Do(map[string]any{"type": "rotate_credentials", "service": "svc", "instanceId": "i2", "joinKey": "wrong-wrong-wrong-wrong-wrong-wrong"}); r.Code != control.CodeJoinKeyInvalid {
		t.Fatalf("rotate without the join key: %+v", r)
	}

	// Rotate with the key: a new key; the old one works for RotateGrace.
	r = cb.Do(map[string]any{"type": "rotate_credentials", "service": "svc", "instanceId": "i2"})
	k2 := r.BotKey
	if r.Status != control.StatusOK || k2 == "" || k2 == k1 {
		t.Fatalf("rotate: %+v", r)
	}
	if r := ca.Heartbeat("svc", "i1"); r.Status == control.StatusRejected {
		t.Fatalf("the old key within the grace: %+v", r)
	}
	waitFor(t, "the old key to expire", func() bool { return ca.Heartbeat("svc", "i1").Code == control.CodeBotKeyInvalid })
	if r := cb.Heartbeat("svc", "i2"); r.Status == control.StatusRejected {
		t.Fatalf("the new key: %+v", r)
	}

	// A reset token: registering with the new one replaces the key at once.
	a.SetToken("token-5061-new")
	cn := e.client("token-5061-new")
	r = cn.Register("svc", "i3", "GUILDS")
	k3 := r.BotKey
	if r.Status == control.StatusRejected || k3 == "" || k3 == k2 {
		t.Fatalf("register with the new token: %+v", r)
	}
	if r := cb.Heartbeat("svc", "i2"); r.Code != control.CodeBotKeyInvalid {
		t.Fatalf("the key before the new token: %+v", r)
	}
	waitFor(t, "a session with the new token", func() bool { return connected(a) == 1 })
}

// With ISOLATION=prefix every bot shares AMQP_URL's vhost under its own
// prefix; the reply has no login of its own.
func TestPrefixIsolation(t *testing.T) {
	a := fakeBot(5061, 1<<22)
	defer a.Close()
	e := newBotsEnv(t, func(c *BotsConfig) { c.Isolation, c.Admin = IsolationPrefix, nil }, a)
	e.run()
	ca := e.client(a.Token())
	r := ca.Register("svc", "i1", "GUILDS")
	if r.ApplicationID != "5061" || r.Broker != nil || r.Queues[0] != e.ns+"-5061.q.svc.0" {
		t.Fatalf("%+v", r)
	}
	msgs := consume(t, rabbit.URL, r.Queues[0])
	waitFor(t, "the session", func() bool { return connected(a) == 1 })
	a.SetChannel(1<<22, map[string]any{"id": "80", "name": "p"})
	nextEvent(t, msgs, "CHANNEL_CREATE")
	if r := ca.Do(map[string]any{"type": "unregister", "service": "svc", "instanceId": "i1", "removeBot": true}); r.Status != control.StatusRemoved {
		t.Fatalf("%+v", r)
	}
	conn, _ := amqp.Dial(rabbit.URL)
	defer conn.Close()
	waitFor(t, "the bot's queue deleted", func() bool {
		ch, _ := conn.Channel()
		defer ch.Close()
		_, err := ch.QueueDeclarePassive(r.Queues[0], false, false, false, false, nil)
		return err != nil
	})
}
