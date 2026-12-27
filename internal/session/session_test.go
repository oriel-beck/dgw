package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/spec"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

func TestMain(m *testing.M) {
	invalidSessionDelay = func() time.Duration { return 10 * time.Millisecond }
	os.Exit(m.Run())
}

func testLogger() *slog.Logger {
	if os.Getenv("DGW_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func intents(t *testing.T, names ...string) uint64 {
	t.Helper()
	m, err := spec.ParseNames(names)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

type harness struct {
	t      *testing.T
	srv    *fakediscord.Server
	s      *Session
	events chan Event
	states chan State
	done   chan error
	cancel context.CancelFunc
}

// start runs a session against a new fake server. Heartbeats every 100ms.
func start(t *testing.T, fcfg fakediscord.Config, mod func(*Config)) *harness {
	t.Helper()
	if fcfg.HeartbeatInterval == 0 {
		fcfg.HeartbeatInterval = 100 * time.Millisecond
		// The fake does not drop a session for one late heartbeat under
		// load; tests of missing heartbeats set their own.
		if fcfg.HeartbeatTimeout == 0 {
			fcfg.HeartbeatTimeout = 2 * time.Second
		}
	}
	if fcfg.IdentifyInterval == 0 {
		fcfg.IdentifyInterval = time.Millisecond
	}
	srv := fakediscord.New(fcfg)
	t.Cleanup(srv.Close)
	return startOn(t, srv, mod)
}

func startOn(t *testing.T, srv *fakediscord.Server, mod func(*Config)) *harness {
	t.Helper()
	h := &harness{t: t, srv: srv, events: make(chan Event, 10000), states: make(chan State, 1000), done: make(chan error, 1)}
	cfg := Config{
		Token:      srv.Token(),
		GatewayURL: srv.GatewayURL(),
		Intents:    intents(t, "GUILDS", "GUILD_MESSAGES", "DIRECT_MESSAGES", "MESSAGE_CONTENT"),
		Handler:    func(ev Event) { h.events <- ev },
		OnState:    func(st State) { h.states <- st },
		MinBackoff: 10 * time.Millisecond,
		MaxBackoff: 100 * time.Millisecond,
		Logger:     testLogger(),
	}
	if mod != nil {
		mod(&cfg)
	}
	h.s = New(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	h.cancel = cancel
	go func() { h.done <- h.s.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-h.done:
		case <-time.After(15 * time.Second):
			t.Error("Run did not return")
		}
	})
	return h
}

func (h *harness) waitState(kind StateKind) State {
	h.t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		select {
		case st := <-h.states:
			if st.Kind == kind {
				return st
			}
		case <-deadline:
			h.t.Fatalf("timed out waiting for state %s", kind)
		}
	}
}

// nextEvent returns the next event other than READY, RESUMED and
// GUILD_CREATE.
func (h *harness) nextEvent() Event {
	h.t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		select {
		case ev := <-h.events:
			switch ev.Name {
			case "READY", "RESUMED", "GUILD_CREATE":
				continue
			}
			return ev
		case <-deadline:
			h.t.Fatal("timed out waiting for an event")
		}
	}
}

func (h *harness) expectMessages(ids ...string) {
	h.t.Helper()
	for _, id := range ids {
		ev := h.nextEvent()
		var m struct {
			ID string `json:"id"`
		}
		_ = json.Unmarshal(ev.Data, &m)
		if ev.Name != "MESSAGE_CREATE" || m.ID != id {
			h.t.Fatalf("expected message %s, got %s %s", id, ev.Name, ev.Data)
		}
	}
}

func (h *harness) sessionID() string {
	h.t.Helper()
	for _, si := range h.srv.Sessions() {
		if si.Connected {
			return si.ID
		}
	}
	h.t.Fatal("no connected session")
	return ""
}

func (h *harness) send(id string) {
	h.srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22,
		Data: map[string]any{"id": id, "content": "m" + id, "author": map[string]any{"id": "7"}}})
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Unknown events pass through and the payload bytes are unchanged.
func TestEventsPassThroughUnchanged(t *testing.T) {
	for _, noZstd := range []bool{false, true} {
		t.Run(fmt.Sprintf("noCompression=%t", noZstd), func(t *testing.T) {
			h := start(t, fakediscord.Config{}, func(c *Config) { c.NoCompression = noZstd })
			h.waitState(StateReady)
			raw := `{"z":1,  "guild_id":"81384788765712384","channel_id":"5", "nested":{"id":"9"},` +
				`"text":"שלום \"q\"","big":12345678901234567890,"arr":[ 1 ,2]}`
			h.srv.Dispatch(fakediscord.Event{Name: "BRAND_NEW_EVENT", GuildID: 81384788765712384, Data: json.RawMessage(raw)})
			ev := h.nextEvent()
			if ev.Name != "BRAND_NEW_EVENT" || string(ev.Data) != raw {
				t.Fatalf("got %s %s", ev.Name, ev.Data)
			}
			if ev.GuildID != 81384788765712384 || ev.ChannelID != 5 || ev.ID != 0 || ev.SessionID == "" || ev.Seq == 0 {
				t.Fatalf("event fields %+v", ev)
			}
		})
	}
}

func TestReconnectRequest(t *testing.T) {
	h := start(t, fakediscord.Config{}, nil)
	h.waitState(StateReady)
	h.send("1")
	h.expectMessages("1")
	if err := h.srv.SendReconnect(h.sessionID()); err != nil {
		t.Fatal(err)
	}
	h.send("2") // may arrive before or after the reconnect; never lost
	h.waitState(StateResumed)
	h.send("3")
	h.expectMessages("2", "3")
	st := h.srv.Stats()
	if st.Identifies != 1 || st.Resumes != 1 || st.ResumesOffURL != 0 {
		t.Fatalf("stats %+v", st)
	}
}

func TestInvalidSession(t *testing.T) {
	t.Run("resumable", func(t *testing.T) {
		h := start(t, fakediscord.Config{}, nil)
		h.waitState(StateReady)
		if err := h.srv.SendInvalidSession(h.sessionID(), true); err != nil {
			t.Fatal(err)
		}
		h.waitState(StateResumed)
		if st := h.srv.Stats(); st.Identifies != 1 || st.Resumes != 1 {
			t.Fatalf("stats %+v", st)
		}
	})
	t.Run("not resumable", func(t *testing.T) {
		h := start(t, fakediscord.Config{}, nil)
		first := h.waitState(StateReady)
		if err := h.srv.SendInvalidSession(h.sessionID(), false); err != nil {
			t.Fatal(err)
		}
		lost := h.waitState(StateSessionLost)
		second := h.waitState(StateReady)
		if lost.SessionID != first.SessionID || second.SessionID == first.SessionID {
			t.Fatalf("lost %s, ready %s then %s", lost.SessionID, first.SessionID, second.SessionID)
		}
		h.send("1")
		h.expectMessages("1")
		if st := h.srv.Stats(); st.Identifies != 2 || st.Resumes != 0 {
			t.Fatalf("stats %+v", st)
		}
	})
}

// A connection whose heartbeats are not acknowledged is dropped and resumed.
func TestMissedHeartbeatAcks(t *testing.T) {
	h := start(t, fakediscord.Config{}, nil)
	h.waitState(StateReady)
	if err := h.srv.SetHeartbeatAck(h.sessionID(), false); err != nil {
		t.Fatal(err)
	}
	h.send("1")
	disc := h.waitState(StateDisconnected)
	if !errors.Is(disc.Err, errZombie) {
		t.Fatalf("disconnect reason %v", disc.Err)
	}
	h.waitState(StateResumed)
	h.send("2")
	h.expectMessages("1", "2")
	if st := h.srv.Stats(); st.Identifies != 1 || st.Resumes != 1 {
		t.Fatalf("stats %+v", st)
	}
}

// The latency is known from the first ACK on, and only while connected.
func TestLatency(t *testing.T) {
	h := start(t, fakediscord.Config{HeartbeatInterval: time.Hour, HeartbeatTimeout: time.Hour}, nil)
	h.waitState(StateReady)
	if d := h.s.Latency(); d != 0 {
		t.Fatalf("%v before any heartbeat", d)
	}
	if err := h.srv.RequestHeartbeat(h.sessionID()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "a latency", func() bool { return h.s.Latency() > 0 })
	if d := h.s.Latency(); d > 5*time.Second {
		t.Fatalf("latency %v", d)
	}
}

func TestHeartbeatRequest(t *testing.T) {
	h := start(t, fakediscord.Config{HeartbeatInterval: time.Hour, HeartbeatTimeout: time.Hour}, nil)
	h.waitState(StateReady)
	before := h.srv.Stats().Heartbeats
	if err := h.srv.RequestHeartbeat(h.sessionID()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "a heartbeat", func() bool { return h.srv.Stats().Heartbeats > before })
}

// Every documented close code, plus a dropped connection and server closes
// with 1000/1001.
func TestCloseCodes(t *testing.T) {
	cases := []struct {
		code int
		want string // resume, login or fatal
	}{
		{0, "resume"}, {1000, "resume"}, {1001, "resume"},
		{4000, "resume"}, {4001, "resume"}, {4002, "resume"}, {4003, "resume"},
		{4005, "resume"}, {4008, "resume"},
		{4007, "login"}, {4009, "login"},
		{4004, "fatal"}, {4010, "fatal"}, {4011, "fatal"}, {4012, "fatal"}, {4013, "fatal"}, {4014, "fatal"},
	}
	for _, tc := range cases {
		t.Run(fmt.Sprint(tc.code), func(t *testing.T) {
			h := start(t, fakediscord.Config{}, nil)
			h.waitState(StateReady)
			h.send("1")
			h.expectMessages("1")
			if err := h.srv.Disconnect(h.sessionID(), tc.code); err != nil {
				t.Fatal(err)
			}
			switch tc.want {
			case "resume":
				h.send("2") // sent while reconnecting
				h.waitState(StateResumed)
				h.send("3")
				h.expectMessages("2", "3")
				if st := h.srv.Stats(); st.Identifies != 1 || st.Resumes != 1 {
					t.Fatalf("stats %+v", st)
				}
			case "login":
				h.waitState(StateSessionLost)
				h.waitState(StateReady)
				h.send("2")
				h.expectMessages("2")
				if st := h.srv.Stats(); st.Identifies != 2 || st.Resumes != 0 {
					t.Fatalf("stats %+v", st)
				}
			case "fatal":
				select {
				case err := <-h.done:
					var ce *CloseError
					if !errors.As(err, &ce) || ce.Code != tc.code || !ce.Fatal() {
						t.Fatalf("Run returned %v", err)
					}
					h.done <- err // for cleanup
				case <-time.After(10 * time.Second):
					t.Fatal("Run did not stop")
				}
				if st := h.srv.Stats(); st.Connections != 1 {
					t.Fatalf("reconnected after a fatal code: %+v", st)
				}
			}
		})
	}
}

func TestDisallowedIntentStops(t *testing.T) {
	h := start(t, fakediscord.Config{NoPrivileged: true}, func(c *Config) {
		c.Intents = intents(t, "GUILDS", "GUILD_MEMBERS")
	})
	select {
	case err := <-h.done:
		var ce *CloseError
		if !errors.As(err, &ce) || ce.Code != 4014 {
			t.Fatalf("Run returned %v", err)
		}
		h.done <- err
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not stop")
	}
}

// Identifies refused for max_concurrency get Invalid Session and are retried.
func TestIdentifyRateLimitRetried(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 100 * time.Millisecond, HeartbeatTimeout: 2 * time.Second, IdentifyInterval: 200 * time.Millisecond, Shards: 2})
	t.Cleanup(srv.Close)
	a := startOn(t, srv, func(c *Config) { c.ShardID, c.ShardCount = 0, 1 })
	b := startOn(t, srv, func(c *Config) { c.ShardID, c.ShardCount = 0, 1 })
	a.waitState(StateReady)
	b.waitState(StateReady)
	if st := srv.Stats(); st.Identifies != 2 {
		t.Fatalf("stats %+v", st)
	}
}

func TestWaitIdentify(t *testing.T) {
	var calls, released int
	var mu sync.Mutex
	h := start(t, fakediscord.Config{}, func(c *Config) {
		c.WaitIdentify = func(ctx context.Context, shard int) (func(), error) {
			mu.Lock()
			defer mu.Unlock()
			calls++
			if calls > 1 {
				return nil, errors.New("budget exhausted")
			}
			return func() {
				mu.Lock()
				defer mu.Unlock()
				released++
			}, nil
		}
	})
	h.waitState(StateReady)
	mu.Lock()
	if released != 1 {
		t.Fatalf("permit released %d times after the identify, want 1", released)
	}
	mu.Unlock()
	// A resume needs no permit; a new login does.
	if err := h.srv.SendReconnect(h.sessionID()); err != nil {
		t.Fatal(err)
	}
	h.waitState(StateResumed)
	if err := h.srv.SendInvalidSession(h.sessionID(), false); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-h.done:
		if err == nil || err.Error() != "login not permitted: budget exhausted" {
			t.Fatalf("Run returned %v", err)
		}
		h.done <- err
	case <-time.After(10 * time.Second):
		t.Fatal("Run did not stop")
	}
	if calls != 2 {
		t.Fatalf("WaitIdentify called %d times", calls)
	}
}

// WaitConnect gates every connection, resumes included: the reconnect
// waits until it allows one.
func TestWaitConnect(t *testing.T) {
	var allowed atomic.Bool
	allowed.Store(true)
	var calls atomic.Int32
	h := start(t, fakediscord.Config{}, func(c *Config) {
		c.MinBackoff, c.MaxBackoff = 10*time.Millisecond, 20*time.Millisecond
		c.WaitConnect = func(ctx context.Context) error {
			calls.Add(1)
			for !allowed.Load() {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(10 * time.Millisecond):
				}
			}
			return nil
		}
	})
	h.waitState(StateReady)
	allowed.Store(false)
	if err := h.srv.SendReconnect(h.sessionID()); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	if st := h.srv.Stats(); st.Resumes != 0 {
		t.Fatalf("resumed while not allowed: %+v", st)
	}
	allowed.Store(true)
	h.waitState(StateResumed)
	if calls.Load() < 2 {
		t.Fatalf("WaitConnect called %d times", calls.Load())
	}
}

// Stopping closes with a resumable code; a new Session resumes from the
// saved state with no login and gets what was missed.
func TestShutdownAndResumeFromState(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 100 * time.Millisecond, HeartbeatTimeout: 2 * time.Second})
	t.Cleanup(srv.Close)
	h := startOn(t, srv, nil)
	h.waitState(StateReady)
	h.send("1")
	h.expectMessages("1")
	h.cancel()
	if err := <-h.done; err != nil {
		t.Fatalf("Run returned %v", err)
	}
	h.done <- nil
	saved := h.s.State()
	waitFor(t, "disconnect", func() bool { return !srv.Sessions()[0].Connected })
	if si := srv.Sessions()[0]; !si.Resumable || srv.Stats().BadCloses != 0 {
		t.Fatalf("session after shutdown %+v, stats %+v", si, srv.Stats())
	}

	h.send("2") // while no process runs
	h2 := startOn(t, srv, func(c *Config) { c.Resume = &saved })
	h2.waitState(StateResumed)
	h2.expectMessages("2")
	if st := srv.Stats(); st.Identifies != 1 || st.Resumes != 1 {
		t.Fatalf("stats %+v", st)
	}
}

func TestCloseNormalEndsSession(t *testing.T) {
	h := start(t, fakediscord.Config{}, nil)
	h.waitState(StateReady)
	h.s.Close(1000)
	if err := <-h.done; err != nil {
		t.Fatal(err)
	}
	h.done <- nil
	waitFor(t, "session end", func() bool { return !h.srv.Sessions()[0].Resumable })
}

// A resume starts from ResumeSeq, so unconfirmed events are replayed with
// their original sequence numbers.
func TestResumeSeq(t *testing.T) {
	var confirmed int64
	var mu sync.Mutex
	h := start(t, fakediscord.Config{}, func(c *Config) {
		c.ResumeSeq = func() int64 { mu.Lock(); defer mu.Unlock(); return confirmed }
	})
	h.waitState(StateReady)
	h.send("1")
	ev1 := h.nextEvent()
	mu.Lock()
	confirmed = ev1.Seq // 1 is confirmed, 2 and 3 are not
	mu.Unlock()
	h.send("2")
	h.send("3")
	ev2, ev3 := h.nextEvent(), h.nextEvent()
	if err := h.srv.Disconnect(h.sessionID(), 0); err != nil {
		t.Fatal(err)
	}
	h.waitState(StateResumed)
	r2, r3 := h.nextEvent(), h.nextEvent()
	if r2.Seq != ev2.Seq || r3.Seq != ev3.Seq || string(r2.Data) != string(ev2.Data) {
		t.Fatalf("replay %d %d, want %d %d", r2.Seq, r3.Seq, ev2.Seq, ev3.Seq)
	}
}

// A handler that blocks does not delay heartbeats, so the connection is not
// taken for a zombie.
func TestSlowHandlerDoesNotBlockHeartbeats(t *testing.T) {
	release := make(chan struct{})
	h := start(t, fakediscord.Config{}, func(c *Config) {
		inner := c.Handler
		c.Handler = func(ev Event) {
			if ev.Name == "MESSAGE_CREATE" {
				<-release
			}
			inner(ev)
		}
	})
	h.waitState(StateReady)
	h.send("1")
	h.send("2")
	time.Sleep(time.Second) // 10 heartbeat intervals
	close(release)
	h.expectMessages("1", "2")
	if st := h.srv.Stats(); st.Connections != 1 {
		t.Fatalf("reconnected while the handler was slow: %+v", st)
	}
}

// When the queue is over MaxQueueBytes the connection pauses (resumable)
// and resumes once the handler catches up, losing nothing.
func TestBackpressure(t *testing.T) {
	release := make(chan struct{})
	h := start(t, fakediscord.Config{}, func(c *Config) {
		c.MaxQueueBytes = 2000
		inner := c.Handler
		c.Handler = func(ev Event) {
			<-release
			inner(ev)
		}
	})
	waitFor(t, "login", func() bool { return len(h.srv.Sessions()) == 1 })
	for i := 1; i <= 50; i++ {
		h.send(fmt.Sprint(i))
	}
	h.waitState(StateDisconnected)
	close(release)
	var want []string
	for i := 1; i <= 50; i++ {
		want = append(want, fmt.Sprint(i))
	}
	h.expectMessages(want...)
	h.waitState(StateResumed)
	if st := h.srv.Stats(); st.Identifies != 1 || st.Resumes < 1 {
		t.Fatalf("stats %+v", st)
	}
}

// Resuming a saved session that Discord no longer knows falls back to a
// login and reports the lost session.
func TestResumeOfExpiredSessionLogsIn(t *testing.T) {
	saved := ResumeState{SessionID: "gone", ResumeURL: "", Seq: 40}
	h := start(t, fakediscord.Config{}, func(c *Config) { c.Resume = &saved })
	if lost := h.waitState(StateSessionLost); lost.SessionID != "gone" {
		t.Fatalf("lost %+v", lost)
	}
	h.waitState(StateReady)
	h.send("1")
	h.expectMessages("1")
	if st := h.srv.Stats(); st.FailedResumes != 1 || st.Identifies != 1 {
		t.Fatalf("stats %+v", st)
	}
}

// Connections that fail before READY are retried with backoff.
func TestRetriesFailedLogins(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 100 * time.Millisecond, HeartbeatTimeout: 2 * time.Second, IdentifyInterval: time.Millisecond})
	t.Cleanup(srv.Close)
	srv.FailNextIdentify(4000)
	srv.FailNextIdentify(4008)
	h := startOn(t, srv, nil)
	h.waitState(StateReady)
	if st := srv.Stats(); st.Connections != 3 || st.Identifies != 1 {
		t.Fatalf("stats %+v", st)
	}
}

// Commands go out on the live connection; other opcodes and a session
// without a connection are refused.
func TestSend(t *testing.T) {
	h := start(t, fakediscord.Config{Guilds: []fakediscord.Guild{{ID: 1 << 22, Members: 3}}}, nil)
	h.waitState(StateReady)
	if err := h.s.Send(context.Background(), 2, json.RawMessage(`{}`)); err == nil {
		t.Fatal("opcode 2 sent")
	}
	if err := h.s.Send(context.Background(), 8, json.RawMessage(`{"guild_id":"4194304","query":"","limit":0,"nonce":"x"}`)); err != nil {
		t.Fatal(err)
	}
	if ev := h.nextEvent(); ev.Name != "GUILD_MEMBERS_CHUNK" {
		t.Fatalf("got %s", ev.Name)
	}
	presence := json.RawMessage(`{"since":null,"activities":[],"status":"idle","afk":false}`)
	if err := h.s.Send(context.Background(), 3, presence); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the commands", func() bool { return len(h.srv.Commands()) == 2 })
	if c := h.srv.Commands()[1]; c.Op != 3 || string(c.Data) != string(presence) {
		t.Fatalf("command %+v", c)
	}
	_ = h.srv.Disconnect(h.sessionID(), 4000)
	h.waitState(StateDisconnected)
	waitFor(t, "no live connection", func() bool {
		return errors.Is(h.s.Send(context.Background(), 3, presence), ErrNotConnected)
	})
}
