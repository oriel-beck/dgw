package shard

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/spec"
	"github.com/oriel-beck/dgw/spec/spectest"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

type recorder struct {
	auto bool // confirm every message at once
	mu   sync.Mutex
	msgs []broker.Message
	ch   chan broker.Message
}

func (r *recorder) Publish(_ context.Context, m broker.Message) error {
	r.mu.Lock()
	r.msgs = append(r.msgs, m)
	r.mu.Unlock()
	if r.auto && m.Confirmed != nil {
		m.Confirmed()
	}
	r.ch <- m
	return nil
}

func (r *recorder) next(t *testing.T) broker.Message {
	t.Helper()
	select {
	case m := <-r.ch:
		return m
	case <-time.After(10 * time.Second):
		t.Fatal("no message published")
	}
	return broker.Message{}
}

// counter returns a NextEpoch that counts up from start.
func counter(start int64) func(context.Context) (int64, error) {
	var mu sync.Mutex
	next := start
	return func(context.Context) (int64, error) {
		mu.Lock()
		defer mu.Unlock()
		next++
		return next - 1, nil
	}
}

func run(t *testing.T, srv *fakediscord.Server, rec *recorder, epoch int64) *Shard {
	t.Helper()
	return runWith(t, srv, rec, func(c *Config) { c.NextEpoch = counter(epoch) })
}

func runWith(t *testing.T, srv *fakediscord.Server, rec *recorder, mod func(*Config)) *Shard {
	t.Helper()
	sh, stop := start(t, srv, rec, mod)
	t.Cleanup(stop)
	return sh
}

// start runs a shard; stop cancels it and waits for Run to return.
func start(t *testing.T, srv *fakediscord.Server, rec *recorder, mod func(*Config)) (*Shard, func()) {
	t.Helper()
	intents, _ := spec.ParseNames([]string{"GUILDS", "GUILD_MESSAGES", "DIRECT_MESSAGES", "MESSAGE_CONTENT"})
	cfg := Config{
		ID: 0, Count: 1, Token: srv.Token(), GatewayURL: srv.GatewayURL(), Intents: intents,
		Names: broker.Names{Namespace: "dgw"}, Publisher: rec,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Session: func(c *session.Config) {
			c.MinBackoff = 10 * time.Millisecond
		},
	}
	if mod != nil {
		mod(&cfg)
	}
	sh := New(cfg)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = sh.Run(ctx); close(done) }()
	var once sync.Once
	return sh, func() { once.Do(func() { cancel(); <-done }) }
}

func TestMessageProperties(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 100 * time.Millisecond, HeartbeatTimeout: 2 * time.Second})
	defer srv.Close()
	rec := &recorder{ch: make(chan broker.Message, 100)}
	run(t, srv, rec, 500)

	waitFor(t, func() bool { return len(srv.Sessions()) == 1 })
	data := `{"id":"9","guild_id":"81384788765712384","channel_id":"5", "content":"x"}`
	before := time.Now().Truncate(time.Second)
	srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 81384788765712384, Data: json.RawMessage(data)})
	m := rec.next(t)
	sid := srv.Sessions()[0].ID

	p := m.Publishing
	if m.Exchange != "dgw.events" || m.RoutingKey != "MESSAGE_CREATE.guild.2.81384788765712384" {
		t.Fatalf("exchange %s key %s", m.Exchange, m.RoutingKey)
	}
	if string(p.Body) != data || p.Type != "MESSAGE_CREATE" || p.MessageId != sid+":2" ||
		p.ContentType != "application/json" || p.DeliveryMode != 2 || p.Timestamp.Before(before) {
		t.Fatalf("publishing %+v body %s", p, p.Body)
	}
	if p.Headers["x-dgw-v"] != int32(1) || p.Headers["x-dgw-shard"] != "0/1" || p.Headers["x-dgw-pos"] != "500-2" {
		t.Fatalf("headers %v", p.Headers)
	}
	ms, _ := p.Headers["x-dgw-received-ms"].(int64)
	if ms != p.Timestamp.UnixMilli() || ms < before.UnixMilli() || ms > time.Now().UnixMilli() {
		t.Fatalf("x-dgw-received-ms %v, timestamp %v", p.Headers["x-dgw-received-ms"], p.Timestamp)
	}
	// The headers are exactly those spec/amqp.json lists.
	var contract struct {
		Messages struct {
			Event struct {
				Headers map[string]any `json:"headers"`
			} `json:"event"`
		} `json:"messages"`
	}
	spectest.ReadJSON(t, "amqp.json", &contract)
	var got, want []string
	for k := range p.Headers {
		got = append(got, k)
	}
	for k := range contract.Messages.Event.Headers {
		want = append(want, k)
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("headers %v, spec/amqp.json lists %v", got, want)
	}
}

// A new login moves to a higher epoch; a resume keeps it. READY and RESUMED
// are not published.
func TestEpochs(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 100 * time.Millisecond, HeartbeatTimeout: 2 * time.Second, IdentifyInterval: time.Millisecond})
	defer srv.Close()
	rec := &recorder{auto: true, ch: make(chan broker.Message, 100)}
	run(t, srv, rec, 7)
	waitFor(t, func() bool { return len(srv.Sessions()) == 1 })

	send := func(id string) broker.Message {
		srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22,
			Data: map[string]any{"id": id, "guild_id": "4194304"}})
		for {
			if m := rec.next(t); m.Exchange == "dgw.events" { // skip events.gap
				return m
			}
		}
	}
	pos := func(m broker.Message) string { return m.Publishing.Headers["x-dgw-pos"].(string) }

	if p := pos(send("1")); p != "7-2" { // first epoch from the store
		t.Fatalf("pos %s", p)
	}
	sid := srv.Sessions()[0].ID
	_ = srv.SendReconnect(sid) // resume: same epoch
	waitFor(t, func() bool { return srv.Stats().Resumes == 1 })
	if p := pos(send("2")); p != "7-4" { // RESUMED took seq 3
		t.Fatalf("pos after resume %s", p)
	}
	_ = srv.SendInvalidSession(sid, false) // new login: next epoch
	waitFor(t, func() bool { return srv.Stats().Identifies == 2 })
	if p := pos(send("3")); p != "8-2" {
		t.Fatalf("pos after new login %s", p)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for _, m := range rec.msgs {
		if strings.HasPrefix(m.RoutingKey, "READY") || strings.HasPrefix(m.RoutingKey, "RESUMED") {
			t.Fatalf("published %s", m.RoutingKey)
		}
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// The confirmed sequence follows publisher confirms, and State reports it
// with the session.
func TestConfirmedSequence(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 100 * time.Millisecond, HeartbeatTimeout: 2 * time.Second})
	defer srv.Close()
	rec := &recorder{ch: make(chan broker.Message, 100)}
	sh := run(t, srv, rec, 1)
	waitFor(t, func() bool { return sh.State().SessionID != "" })
	for i := 0; i < 3; i++ {
		srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22, Data: map[string]any{"guild_id": "4194304"}})
	}
	m1, m2, m3 := rec.next(t), rec.next(t), rec.next(t)
	if got := sh.Confirmed(); got != 1 { // only READY
		t.Fatalf("confirmed %d before any confirm", got)
	}
	m2.Confirmed()
	if got := sh.Confirmed(); got != 1 {
		t.Fatalf("confirmed %d with seq 2 unconfirmed", got)
	}
	m1.Confirmed()
	m3.Confirmed()
	st := sh.State()
	if st.Seq != 4 || st.SessionID != srv.Sessions()[0].ID || st.ResumeURL != srv.ResumeURL() || st.Epoch != 1 ||
		st.ShardID != 0 || st.ShardCount != 1 {
		t.Fatalf("state %+v", st)
	}

	// A reconnect resumes from the confirmed sequence: nothing replayed.
	srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22, Data: map[string]any{"guild_id": "4194304"}})
	m5 := rec.next(t) // seq 5, never confirmed
	_ = m5
	_ = srv.Disconnect(st.SessionID, 0)
	if again := rec.next(t); again.Publishing.MessageId != m5.Publishing.MessageId {
		t.Fatalf("expected seq 5 replayed with the same message_id, got %s", again.Publishing.MessageId)
	}
}

// A saved session whose intents cover the wanted ones is resumed: no login.
func TestResumeSaved(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 100 * time.Millisecond, HeartbeatTimeout: 2 * time.Second})
	defer srv.Close()
	rec := &recorder{ch: make(chan broker.Message, 100)}
	first, stop := start(t, srv, rec, func(c *Config) { c.NextEpoch = counter(1) })
	waitFor(t, func() bool { return first.State().SessionID != "" })
	waitFor(t, first.Connected)
	stop() // a clean shutdown, as before a restart
	if first.Connected() {
		t.Fatal("connected after stop")
	}
	saved := first.State()

	rec2 := &recorder{ch: make(chan broker.Message, 100)}
	sh := runWith(t, srv, rec2, func(c *Config) { c.Saved = &saved; c.NextEpoch = counter(50) })
	waitFor(t, func() bool { return srv.Stats().Resumes >= 1 })
	waitFor(t, sh.Connected)
	srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22, Data: map[string]any{"guild_id": "4194304"}})
	m := rec2.next(t)
	if pos := m.Publishing.Headers["x-dgw-pos"]; pos != "1-3" { // saved epoch kept; RESUMED was 2
		t.Fatalf("pos %v", pos)
	}
	if st := srv.Stats(); st.Identifies != 1 {
		t.Fatalf("stats %+v", st)
	}
	if sh.State().SessionID != saved.SessionID {
		t.Fatal("session changed")
	}
}

// A saved session is resumed even if it lacks wanted intents: control
// changes them afterwards (resume first, then hand over).
func TestSavedWithFewerIntentsResumes(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 100 * time.Millisecond, HeartbeatTimeout: 2 * time.Second})
	defer srv.Close()
	rec := &recorder{ch: make(chan broker.Message, 100), auto: true}
	first, stop := start(t, srv, rec, func(c *Config) { c.Intents = 1 << 9 })
	waitFor(t, first.Connected)
	stop()
	saved := first.State()
	sh := runWith(t, srv, rec, func(c *Config) { c.Saved = &saved })
	waitFor(t, sh.Connected)
	if st := srv.Stats(); st.Identifies != 1 || st.Resumes != 1 || sh.Intents() != 1<<9 {
		t.Fatalf("stats %+v, intents %d", st, sh.Intents())
	}
}

// A handover opens the new session before closing the old one: no
// events.gap, one login, and the old session ends with 1000.
func TestHandover(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 100 * time.Millisecond, HeartbeatTimeout: 2 * time.Second, IdentifyInterval: time.Millisecond})
	defer srv.Close()
	rec := &recorder{ch: make(chan broker.Message, 100), auto: true}
	gm, _ := spec.ParseNames([]string{"GUILD_MESSAGES"})
	gmdm, _ := spec.ParseNames([]string{"GUILD_MESSAGES", "DIRECT_MESSAGES"})
	var saved []string
	var mu sync.Mutex
	sh := runWith(t, srv, rec, func(c *Config) {
		c.Intents = gm
		c.CompareWindow = 50 * time.Millisecond
		c.SaveNew = func(_ context.Context, st store.ShardState) error {
			mu.Lock()
			defer mu.Unlock()
			saved = append(saved, st.SessionID)
			return nil
		}
	})
	waitFor(t, func() bool { return sh.Connected() && sh.State().SessionID != "" })
	old := sh.State().SessionID
	if err := sh.Handover(context.Background(), gmdm); err != nil {
		t.Fatal(err)
	}
	st := sh.State()
	if sh.Intents() != gmdm || st.Intents != gmdm || st.SessionID == old || !sh.Connected() {
		t.Fatalf("after the handover: %+v", st)
	}
	mu.Lock()
	if len(saved) != 2 || saved[1] != st.SessionID {
		t.Fatalf("saved %v", saved)
	}
	mu.Unlock()
	waitFor(t, func() bool { return srv.Stats().BadCloses == 1 })
	if st := srv.Stats(); st.Identifies != 2 {
		t.Fatalf("stats %+v", st)
	}
	srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", Scope: spec.ScopeDM, Data: map[string]any{"id": "1", "channel_id": "5"}})
	if m := rec.next(t); m.Publishing.Type != "MESSAGE_CREATE" || !strings.HasPrefix(m.Publishing.MessageId, st.SessionID) {
		t.Fatalf("got %s %s", m.RoutingKey, m.Publishing.MessageId)
	}
	select {
	case m := <-rec.ch:
		t.Fatalf("unexpected %s %s", m.RoutingKey, m.Publishing.Body)
	case <-time.After(100 * time.Millisecond):
	}
}

// When Discord refuses the new intents, the old session never stopped: no
// gap and no second login.
func TestHandoverRefused(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 100 * time.Millisecond, HeartbeatTimeout: 2 * time.Second, IdentifyInterval: time.Millisecond, NoPrivileged: true})
	defer srv.Close()
	rec := &recorder{ch: make(chan broker.Message, 100), auto: true}
	gm, _ := spec.ParseNames([]string{"GUILD_MESSAGES"})
	members, _ := spec.ParseNames([]string{"GUILD_MEMBERS"})
	sh := runWith(t, srv, rec, func(c *Config) { c.Intents = gm })
	waitFor(t, func() bool { return sh.Connected() && sh.State().SessionID != "" })
	old := sh.State()
	err := sh.Handover(context.Background(), gm|members)
	var ce *session.CloseError
	if !errors.As(err, &ce) || ce.Code != 4014 {
		t.Fatalf("handover: %v", err)
	}
	if sh.Intents() != gm || sh.State().SessionID != old.SessionID || !sh.Connected() {
		t.Fatalf("after: %+v (was %s), connected %v", sh.State(), old.SessionID, sh.Connected())
	}
	srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22, Data: map[string]any{"id": "1", "guild_id": "4194304"}})
	if m := rec.next(t); m.Publishing.Type != "MESSAGE_CREATE" {
		t.Fatalf("got %s %s", m.RoutingKey, m.Publishing.Type)
	}
	if st := srv.Stats(); st.Identifies != 1 || st.BadCloses != 0 {
		t.Fatalf("stats %+v", st)
	}
	if err := sh.Handover(context.Background(), gm); err != nil {
		t.Fatalf("a later handover: %v", err)
	}
}

// Losing a session while running announces events.gap.
func TestSessionLostAnnouncesGap(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 100 * time.Millisecond, HeartbeatTimeout: 2 * time.Second, IdentifyInterval: time.Millisecond})
	defer srv.Close()
	rec := &recorder{ch: make(chan broker.Message, 100)}
	sh := run(t, srv, rec, 1)
	waitFor(t, func() bool { return sh.State().SessionID != "" })
	old := sh.State().SessionID
	_ = srv.SendInvalidSession(old, false)
	m := rec.next(t)
	if m.RoutingKey != "events.gap" || !strings.Contains(string(m.Publishing.Body), old) {
		t.Fatalf("got %s %s", m.RoutingKey, m.Publishing.Body)
	}
	spectest.Validate(t, "status.schema.json", m.Publishing.Body)
	waitFor(t, func() bool { return sh.State().SessionID != old && sh.State().SessionID != "" })
	if sh.Epoch() != 2 {
		t.Fatalf("epoch %d after a new login", sh.Epoch())
	}
}
