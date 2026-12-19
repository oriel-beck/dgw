package shard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/spec"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

// counting is a publisher that confirms at once and keeps every event.
type counting struct {
	mu   sync.Mutex
	msgs []broker.Message
}

func (c *counting) Publish(_ context.Context, m broker.Message) error {
	c.mu.Lock()
	c.msgs = append(c.msgs, m)
	c.mu.Unlock()
	if m.Confirmed != nil {
		m.Confirmed()
	}
	return nil
}

func (c *counting) snapshot() []broker.Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]broker.Message(nil), c.msgs...)
}

// settle waits until nothing was published for d.
func (c *counting) settle(d time.Duration) {
	last := -1
	for {
		c.mu.Lock()
		n := len(c.msgs)
		c.mu.Unlock()
		if n == last {
			return
		}
		last = n
		time.Sleep(d)
	}
}

// waitAll waits until every event in want (by eventKey) was published at
// least that many times, or d passed.
func (c *counting) waitAll(want map[string]int, d time.Duration) {
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		got := map[string]int{}
		for _, m := range c.snapshot() {
			got[eventKey(m.Publishing.Type, m.Publishing.Body)]++
		}
		done := true
		for k, n := range want {
			if got[k] < n {
				done = false
				break
			}
		}
		if done {
			return
		}
	}
}

func mustIntents(names ...string) uint64 {
	m, err := spec.ParseNames(names)
	if err != nil {
		panic(err)
	}
	return m
}

// eventKey identifies a dispatched event in what was published. Message
// content is left out: it depends on MESSAGE_CONTENT.
func eventKey(name string, data []byte) string {
	var m map[string]any
	if err := json.Unmarshal(data, &m); err != nil {
		return name + string(data)
	}
	delete(m, "content")
	b, _ := json.Marshal(m)
	return name + string(b)
}

// sent is one dispatched event.
type sent struct {
	key   string
	name  string
	scope spec.Scope
	at    time.Time
}

// traffic dispatches a mix of events at a fixed rate: guild messages and
// edits, reactions added, removed and added again (identical payloads),
// direct messages and typing.
type traffic struct {
	srv  *fakediscord.Server
	rng  *rand.Rand
	mu   sync.Mutex
	sent []sent
	n    int
}

func (tr *traffic) one() {
	tr.n++
	n := strconv.Itoa(tr.n)
	g := uint64(1+tr.rng.IntN(3)) << 22
	gs := strconv.FormatUint(g, 10)
	var ev fakediscord.Event
	switch r := tr.rng.IntN(10); {
	case r < 4:
		ev = fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: g,
			Data: map[string]any{"id": n, "guild_id": gs, "channel_id": "5", "content": "m" + n}}
	case r < 5:
		ev = fakediscord.Event{Name: "MESSAGE_UPDATE", GuildID: g,
			Data: map[string]any{"id": strconv.Itoa(1 + tr.rng.IntN(tr.n)), "guild_id": gs, "channel_id": "5",
				"edited_timestamp": time.Unix(int64(tr.n), 0).UTC().Format(time.RFC3339), "content": "e" + n}}
	case r < 7:
		// The same few reactions over and over.
		name := "MESSAGE_REACTION_ADD"
		if tr.rng.IntN(2) == 0 {
			name = "MESSAGE_REACTION_REMOVE"
		}
		ev = fakediscord.Event{Name: name, GuildID: g, Data: map[string]any{"message_id": "1", "guild_id": gs,
			"channel_id": "5", "user_id": strconv.Itoa(tr.rng.IntN(2)), "emoji": map[string]any{"name": "x", "id": nil}}}
	case r < 9:
		ev = fakediscord.Event{Name: "MESSAGE_CREATE", Scope: spec.ScopeDM,
			Data: map[string]any{"id": n, "channel_id": "6", "content": "d" + n}}
	default:
		ev = fakediscord.Event{Name: "TYPING_START", GuildID: g,
			Data: map[string]any{"guild_id": gs, "channel_id": "5", "user_id": n}}
	}
	scope := ev.Scope
	if scope == "" {
		scope = spec.ScopeGuild
	}
	d, _ := json.Marshal(ev.Data)
	tr.mu.Lock()
	tr.sent = append(tr.sent, sent{key: eventKey(ev.Name, d), name: ev.Name, scope: scope, at: time.Now()})
	tr.mu.Unlock()
	tr.srv.Dispatch(ev)
}

// run dispatches at rate events per second until stop is closed.
func (tr *traffic) run(rate int, stop <-chan struct{}) {
	tick := time.NewTicker(time.Second / time.Duration(rate))
	defer tick.Stop()
	for {
		select {
		case <-stop:
			return
		case <-tick.C:
			tr.one()
		}
	}
}

// The milestone 7 check: a handover under 200 events per second loses
// nothing, over 50 seeded runs. Each run picks the guilds (some
// unavailable, which makes the switch wait for the burst timeout), each
// session's latency, the new intents (some removed) and when the handover
// starts. Lost means an event both sessions should get, or one only the new
// session should get sent after the switch, that was never published.
func TestHandoverLosesNothing(t *testing.T) {
	const runs, rate = 50, 200
	var dups, total, switches atomic.Int64
	for seed := range uint64(runs) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			t.Parallel()
			d, n := handoverRun(t, seed, rate)
			dups.Add(int64(d))
			total.Add(int64(n))
			switches.Add(1)
		})
	}
	t.Cleanup(func() {
		t.Logf("%d handovers, %d events checked, %d published twice", switches.Load(), total.Load(), dups.Load())
	})
}

func handoverRun(t *testing.T, seed uint64, rate int) (dups, checked int) {
	rng := rand.New(rand.NewPCG(seed, 7))
	var guilds []fakediscord.Guild
	for i := range rng.IntN(4) {
		guilds = append(guilds, fakediscord.Guild{ID: uint64(i+1) << 22, Unavailable: rng.IntN(4) == 0})
	}
	lat := []time.Duration{time.Duration(rng.IntN(40)) * time.Millisecond, time.Duration(rng.IntN(40)) * time.Millisecond}
	var logins atomic.Int32
	srv := fakediscord.New(fakediscord.Config{IdentifyInterval: time.Millisecond, Guilds: guilds,
		Latency: func(string, int) time.Duration { return lat[min(int(logins.Add(1))-1, 1)] }})
	defer srv.Close()

	from := mustIntents("GUILDS", "GUILD_MESSAGES", "GUILD_MESSAGE_REACTIONS", "DIRECT_MESSAGES")
	to := from | mustIntents("MESSAGE_CONTENT", "GUILD_MESSAGE_TYPING")
	if rng.IntN(3) == 0 {
		to &^= mustIntents("DIRECT_MESSAGES")
	}
	if rng.IntN(4) == 0 {
		to &^= mustIntents("GUILDS") // no burst at all
	}
	pub := &counting{}
	sh := New(Config{
		Token: srv.Token(), GatewayURL: srv.GatewayURL(), Intents: from,
		Names: broker.Names{Namespace: "dgw"}, Publisher: pub,
		Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
		Session: func(c *session.Config) { c.MinBackoff = 10 * time.Millisecond },
		// The plan's windows scaled down 10x, so a run takes seconds.
		BurstTimeout: 1500 * time.Millisecond, BufferWindow: time.Second,
		FingerprintWindow: 2 * time.Second, CompareWindow: time.Second, ContentHold: 200 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() { _ = sh.Run(ctx); close(runDone) }()
	defer func() { cancel(); <-runDone }()
	waitFor(t, sh.Connected)

	tr := &traffic{srv: srv, rng: rand.New(rand.NewPCG(seed, 8))}
	stop := make(chan struct{})
	trDone := make(chan struct{})
	go func() { tr.run(rate, stop); close(trDone) }()
	time.Sleep(time.Duration(200+rng.IntN(500)) * time.Millisecond)
	started := time.Now()
	if err := sh.Handover(context.Background(), to); err != nil {
		t.Fatalf("seed %d: handover: %v", seed, err)
	}
	switched := time.Now()
	time.Sleep(time.Duration(300+rng.IntN(1200)) * time.Millisecond)
	close(stop)
	<-trDone
	// Wait for every expected event (up to 5s), not for a quiet moment:
	// under load the last ones can come later.
	expect := map[string]int{}
	tr.mu.Lock()
	for _, s := range tr.sent {
		if inOld, inNew := spec.Allowed(s.name, s.scope, from), spec.Allowed(s.name, s.scope, to); inOld && inNew || inNew && s.at.After(switched) {
			expect[s.key]++
		}
	}
	tr.mu.Unlock()
	pub.waitAll(expect, 5*time.Second)
	pub.settle(200 * time.Millisecond)

	if sh.Intents() != to {
		t.Fatalf("seed %d: intents %d, want %d", seed, sh.Intents(), to)
	}
	got := map[string]int{}
	noContent := map[string]bool{}
	creates := 0
	for _, m := range pub.snapshot() {
		if m.Publishing.Type == "GUILD_CREATE" {
			creates++
			continue
		}
		k := eventKey(m.Publishing.Type, m.Publishing.Body)
		got[k]++
		var msg struct {
			Content *string `json:"content"`
		}
		if contentEvent(m.Publishing.Type) && json.Unmarshal(m.Publishing.Body, &msg) == nil && msg.Content != nil && *msg.Content == "" {
			noContent[k] = true
		}
	}
	// Neither session's burst is published.
	if creates != 0 {
		t.Errorf("seed %d: %d GUILD_CREATE published, want 0", seed, creates)
	}
	want := map[string]int{}
	// With MESSAGE_CONTENT added and nothing dropped, messages sent after
	// the switch carry their content: the new session's copy is published,
	// not the old session's.
	hold := to&from == from
	tr.mu.Lock()
	for _, s := range tr.sent {
		inOld, inNew := spec.Allowed(s.name, s.scope, from), spec.Allowed(s.name, s.scope, to)
		if (inOld && inNew) || (inNew && s.at.After(switched)) {
			want[s.key]++
			checked++
		}
		if hold && s.at.After(switched) && noContent[s.key] {
			t.Errorf("seed %d: %s sent after the switch was published without content", seed, s.key)
		}
	}
	tr.mu.Unlock()
	for k, w := range want {
		if got[k] < w {
			t.Errorf("seed %d: %s published %d times, sent %d (handover %v after the start, took %v)",
				seed, k, got[k], w, started.Sub(started), switched.Sub(started))
		}
		if got[k] > w {
			dups += got[k] - w
		}
	}
	return dups, checked
}

// The milestone 7 check: a new session that fails before the switch leaves
// the old one publishing, with nothing lost and no gap announced.
func TestHandoverFailureKeepsOld(t *testing.T) {
	from := mustIntents("GUILDS", "GUILD_MESSAGES", "GUILD_MESSAGE_REACTIONS", "DIRECT_MESSAGES")
	cases := []struct {
		name string
		cfg  fakediscord.Config
		to   uint64
		// fail makes the new session fail; it returns the context for
		// Handover.
		fail    func(t *testing.T, srv *fakediscord.Server, old string) context.Context
		wantErr func(error) bool
	}{{
		name: "refused",
		cfg:  fakediscord.Config{NoPrivileged: true},
		to:   from | mustIntents("GUILD_MEMBERS"),
		fail: func(*testing.T, *fakediscord.Server, string) context.Context { return context.Background() },
		wantErr: func(err error) bool {
			var ce *session.CloseError
			return errors.As(err, &ce) && ce.Code == 4014
		},
	}, {
		name: "lost during the burst",
		// The unavailable guild holds the burst open.
		cfg: fakediscord.Config{Guilds: []fakediscord.Guild{{ID: 1 << 22, Unavailable: true}}},
		to:  from | mustIntents("MESSAGE_CONTENT"),
		fail: func(t *testing.T, srv *fakediscord.Server, old string) context.Context {
			go func() {
				var id string
				waitFor(t, func() bool {
					for _, s := range srv.Sessions() {
						if s.ID != old && s.Connected {
							id = s.ID
							return true
						}
					}
					return false
				})
				time.Sleep(200 * time.Millisecond)
				_ = srv.SendInvalidSession(id, false)
			}()
			return context.Background()
		},
		wantErr: func(err error) bool { return err != nil && strings.Contains(err.Error(), "lost before the switch") },
	}, {
		name: "never ready",
		// The new session waits for a login permit that never comes.
		cfg: fakediscord.Config{},
		to:  from | mustIntents("MESSAGE_CONTENT"),
		fail: func(t *testing.T, _ *fakediscord.Server, _ string) context.Context {
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			t.Cleanup(cancel)
			return ctx
		},
		wantErr: func(err error) bool { return errors.Is(err, context.DeadlineExceeded) },
	}}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			c.cfg.IdentifyInterval = time.Millisecond
			srv := fakediscord.New(c.cfg)
			defer srv.Close()
			pub := &counting{}
			var logins atomic.Int32
			sh := New(Config{
				Token: srv.Token(), GatewayURL: srv.GatewayURL(), Intents: from,
				Names: broker.Names{Namespace: "dgw"}, Publisher: pub,
				Logger:  slog.New(slog.NewTextHandler(io.Discard, nil)),
				Session: func(c *session.Config) { c.MinBackoff = 10 * time.Millisecond },
				WaitIdentify: func(ctx context.Context, _ int) (func(), error) {
					if logins.Add(1) > 1 && c.name == "never ready" {
						<-ctx.Done()
						return nil, ctx.Err()
					}
					return nil, nil
				},
			})
			ctx, cancel := context.WithCancel(context.Background())
			runDone := make(chan struct{})
			go func() { _ = sh.Run(ctx); close(runDone) }()
			defer func() { cancel(); <-runDone }()
			waitFor(t, func() bool { return sh.Connected() && sh.State().SessionID != "" })
			old := sh.State()

			tr := &traffic{srv: srv, rng: rand.New(rand.NewPCG(1, 2))}
			stop := make(chan struct{})
			trDone := make(chan struct{})
			go func() { tr.run(200, stop); close(trDone) }()
			time.Sleep(200 * time.Millisecond)
			err := sh.Handover(c.fail(t, srv, old.SessionID), c.to)
			if !c.wantErr(err) {
				t.Fatalf("handover: %v", err)
			}
			time.Sleep(300 * time.Millisecond)
			close(stop)
			<-trDone
			pub.settle(200 * time.Millisecond)

			if st := sh.State(); st.SessionID != old.SessionID || st.Intents != from || !sh.Connected() {
				t.Fatalf("after: %+v", st)
			}
			// The failed session is gone; the old one was never closed.
			waitFor(t, func() bool {
				for _, s := range srv.Sessions() {
					if s.ID != old.SessionID && s.Connected {
						return false
					}
				}
				return true
			})
			if srv.Stats().BadCloses > 1 {
				t.Fatalf("stats %+v", srv.Stats())
			}
			got := map[string]int{}
			for _, m := range pub.snapshot() {
				if m.RoutingKey == "events.gap" {
					t.Fatalf("gap announced: %s", m.Publishing.Body)
				}
				got[eventKey(m.Publishing.Type, m.Publishing.Body)]++
			}
			want := map[string]int{}
			n := 0
			tr.mu.Lock()
			for _, s := range tr.sent {
				if spec.Allowed(s.name, s.scope, from) {
					want[s.key]++
					n++
				}
			}
			tr.mu.Unlock()
			for k, w := range want {
				if got[k] != w {
					t.Errorf("%s published %d times, sent %d", k, got[k], w)
				}
			}
			t.Logf("%d events, all published once", n)
		})
	}
}

// A held message whose copy the new session delivers too late is published
// anyway, once, and the old session closes after the held ones are out.
func TestContentHoldReleased(t *testing.T) {
	var logins atomic.Int32
	lat := []time.Duration{0, 400 * time.Millisecond}
	srv := fakediscord.New(fakediscord.Config{IdentifyInterval: time.Millisecond, Guilds: []fakediscord.Guild{{ID: 1 << 22}},
		Latency: func(string, int) time.Duration { return lat[min(int(logins.Add(1))-1, 1)] }})
	defer srv.Close()
	from := mustIntents("GUILDS", "GUILD_MESSAGES")
	pub := &counting{}
	closed := make(chan struct{})
	sh := New(Config{
		Token: srv.Token(), GatewayURL: srv.GatewayURL(), Intents: from,
		Names: broker.Names{Namespace: "dgw"}, Publisher: pub,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		Session:      func(c *session.Config) { c.MinBackoff = 10 * time.Millisecond },
		BurstTimeout: 1500 * time.Millisecond, BufferWindow: time.Second,
		FingerprintWindow: 2 * time.Second, CompareWindow: 1500 * time.Millisecond, ContentHold: 100 * time.Millisecond,
		OnHandover: func(s HandoverStep) {
			if s == StepClosed {
				close(closed)
			}
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() { _ = sh.Run(ctx); close(runDone) }()
	defer func() { cancel(); <-runDone }()
	waitFor(t, sh.Connected)
	if err := sh.Handover(context.Background(), from|mustIntents("MESSAGE_CONTENT")); err != nil {
		t.Fatal(err)
	}
	const n = 20
	for i := range n {
		srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22, Data: map[string]any{
			"id": strconv.Itoa(1000 + i), "guild_id": strconv.Itoa(1 << 22), "channel_id": "5", "content": "hi"}})
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("old session not closed")
	}
	pub.settle(200 * time.Millisecond)
	got := map[string]int{}
	for _, m := range pub.snapshot() {
		if m.Publishing.Type == "MESSAGE_CREATE" {
			var msg struct{ ID, Content string }
			_ = json.Unmarshal(m.Publishing.Body, &msg)
			got[msg.ID]++
			if msg.Content != "" {
				t.Errorf("message %s published with content: the new session's copy should have been too late", msg.ID)
			}
		}
	}
	for i := range n {
		if id := strconv.Itoa(1000 + i); got[id] != 1 {
			t.Errorf("message %s published %d times, want 1", id, got[id])
		}
	}
}
