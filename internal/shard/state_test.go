package shard

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/cache"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

type stateRec struct {
	mu      sync.Mutex
	readies int
	applied []string // event names
	pos     []cache.Pos
}

func (s *stateRec) Ready(int, int, json.RawMessage) {
	s.mu.Lock()
	s.readies++
	s.mu.Unlock()
}

func (s *stateRec) Apply(name string, _ json.RawMessage, pos cache.Pos) {
	s.mu.Lock()
	s.applied = append(s.applied, name)
	s.pos = append(s.pos, pos)
	s.mu.Unlock()
}

func (*stateRec) SetVoices(json.RawMessage, cache.Pos) {}
func (*stateRec) DropVoices(int, int)                  {}

func (s *stateRec) names() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.applied...)
}

// The initial GUILD_CREATE burst goes to the cache only; a guild joined
// later is published too, and so are other events.
func TestInitialGuildsNotPublished(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 100 * time.Millisecond, HeartbeatTimeout: 2 * time.Second, Guilds: []fakediscord.Guild{
		{ID: 1 << 22}, {ID: 2 << 22}, {ID: 3 << 22, Unavailable: true},
	}})
	defer srv.Close()
	rec := &recorder{auto: true, ch: make(chan broker.Message, 100)}
	st := &stateRec{}
	runWith(t, srv, rec, func(c *Config) { c.NextEpoch = counter(10); c.State = st })

	waitFor(t, func() bool { return len(st.names()) == 2 })
	if st.readies != 1 {
		t.Fatalf("readies %d", st.readies)
	}
	srv.AddGuild(fakediscord.Guild{ID: 4 << 22})
	m := rec.next(t)
	if m.Publishing.Type != "GUILD_CREATE" {
		t.Fatalf("published %s, want the joined guild's GUILD_CREATE", m.Publishing.Type)
	}
	// The unavailable guild leaves, then is joined again: a join.
	srv.Dispatch(fakediscord.Event{Name: "GUILD_DELETE", GuildID: 3 << 22, Data: json.RawMessage(`{"id":"12582912"}`)})
	if m := rec.next(t); m.Publishing.Type != "GUILD_DELETE" {
		t.Fatalf("published %s", m.Publishing.Type)
	}
	srv.Dispatch(fakediscord.Event{Name: "GUILD_CREATE", GuildID: 3 << 22, Data: json.RawMessage(`{"id":"12582912"}`)})
	if m := rec.next(t); m.Publishing.Type != "GUILD_CREATE" {
		t.Fatalf("published %s", m.Publishing.Type)
	}
	srv.SetChannel(1<<22, map[string]any{"id": "77", "name": "c"})
	if m := rec.next(t); m.Publishing.Type != "CHANNEL_CREATE" {
		t.Fatalf("published %s", m.Publishing.Type)
	}
	want := []string{"GUILD_CREATE", "GUILD_CREATE", "GUILD_CREATE", "GUILD_DELETE", "GUILD_CREATE", "CHANNEL_CREATE"}
	waitFor(t, func() bool { return len(st.names()) == len(want) })
	for i, n := range st.names() {
		if n != want[i] {
			t.Fatalf("applied %v, want %v", st.names(), want)
		}
	}
	st.mu.Lock()
	last := st.pos[len(st.pos)-1]
	st.mu.Unlock()
	if last.Epoch != 10 || last.Seq < 2 {
		t.Fatalf("pos %v", last)
	}
	rec.mu.Lock()
	n := len(rec.msgs)
	rec.mu.Unlock()
	if n != 4 {
		t.Fatalf("%d published, want 4", n)
	}
}

// A chunk claimed by OnChunk is not published; others are.
func TestChunksForDgwNotPublished(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 100 * time.Millisecond, HeartbeatTimeout: 2 * time.Second})
	defer srv.Close()
	rec := &recorder{auto: true, ch: make(chan broker.Message, 100)}
	var mu sync.Mutex
	var claimed []string
	sh := runWith(t, srv, rec, func(c *Config) {
		c.NextEpoch = counter(1)
		c.OnChunk = func(d json.RawMessage) bool {
			var c struct{ Nonce string }
			_ = json.Unmarshal(d, &c)
			if c.Nonce != "mine" {
				return false
			}
			mu.Lock()
			claimed = append(claimed, c.Nonce)
			mu.Unlock()
			return true
		}
	})
	waitFor(t, sh.Connected)
	srv.Dispatch(fakediscord.Event{Name: "GUILD_MEMBERS_CHUNK", GuildID: 1 << 22, Data: json.RawMessage(`{"guild_id":"4194304","nonce":"mine"}`)})
	srv.Dispatch(fakediscord.Event{Name: "GUILD_MEMBERS_CHUNK", GuildID: 1 << 22, Data: json.RawMessage(`{"guild_id":"4194304","nonce":"other"}`)})
	m := rec.next(t)
	if m.Publishing.Type != "GUILD_MEMBERS_CHUNK" || string(m.Publishing.Body) != `{"guild_id":"4194304","nonce":"other"}` {
		t.Fatalf("published %s %s", m.Publishing.Type, m.Publishing.Body)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(claimed) != 1 {
		t.Fatalf("claimed %v", claimed)
	}
	// Both are confirmed, so the session's resume point moves past them.
	waitFor(t, func() bool { return sh.Confirmed() == 3 })
}

// A presence sent with Send is used again by the next login, which would
// otherwise reset it.
func TestPresenceKeptForNewLogin(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 100 * time.Millisecond, HeartbeatTimeout: 2 * time.Second, IdentifyInterval: 1})
	defer srv.Close()
	rec := &recorder{auto: true, ch: make(chan broker.Message, 100)}
	sh := runWith(t, srv, rec, func(c *Config) { c.NextEpoch = counter(1) })
	waitFor(t, func() bool { return sh.Connected() && sh.State().SessionID != "" })
	first := sh.State().SessionID
	if p := srv.Sessions()[0].Presence; p != nil {
		t.Fatalf("first login sent presence %s", p)
	}
	presence := json.RawMessage(`{"since":null,"activities":[{"name":"x","type":0}],"status":"dnd","afk":false}`)
	if err := sh.Send(context.Background(), 3, presence); err != nil {
		t.Fatal(err)
	}
	if err := sh.Send(context.Background(), 1, nil); err == nil {
		t.Fatal("opcode 1 sent")
	}
	waitFor(t, func() bool { return len(srv.Commands()) == 1 })
	if c := srv.Commands()[0]; c.Op != 3 || string(c.Data) != string(presence) {
		t.Fatalf("command %+v", c)
	}
	// Lose the session: the new login carries the presence.
	srv.InvalidateSession(first)
	if err := srv.SendInvalidSession(first, false); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { id := sh.State().SessionID; return id != "" && id != first && sh.Connected() })
	found := false
	for _, s := range srv.Sessions() {
		if s.ID == sh.State().SessionID {
			found = true
			if string(s.Presence) != string(presence) {
				t.Fatalf("new login presence %s", s.Presence)
			}
		}
	}
	if !found {
		t.Fatal("new session not found")
	}
}

// Who is in voice is only known while the session has GUILD_VOICE_STATES,
// also if a handover adds or removes it.
func TestVoicesFollowIntent(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 100 * time.Millisecond, HeartbeatTimeout: 2 * time.Second, IdentifyInterval: time.Millisecond, Guilds: []fakediscord.Guild{
		{ID: 1 << 22, Data: map[string]any{"id": "4194304", "name": "g", "voice_states": []any{map[string]any{"user_id": "1", "channel_id": "11"}}}},
	}})
	defer srv.Close()
	mem := cache.NewMemory(nil, 1, nil)
	rec := &recorder{auto: true, ch: make(chan broker.Message, 100)}
	sh := runWith(t, srv, rec, func(c *Config) {
		c.NextEpoch, c.State, c.Intents, c.CompareWindow = counter(10), mem, guildsIntent, 50*time.Millisecond
	})
	voices := func() int { // -1: not known
		g, ok, _ := mem.Guild(context.Background(), 1<<22)
		if !ok || g.VoiceStates == nil {
			return -1
		}
		return len(*g.VoiceStates)
	}
	waitFor(t, func() bool { _, ok, _ := mem.Guild(context.Background(), 1<<22); return ok })
	if n := voices(); n != -1 {
		t.Fatalf("without the intent: %d", n)
	}
	if err := sh.Handover(context.Background(), guildsIntent|voiceIntent); err != nil {
		t.Fatal(err)
	}
	if n := voices(); n != 1 {
		t.Fatalf("with the intent: %d", n)
	}
	srv.Dispatch(fakediscord.Event{Name: "VOICE_STATE_UPDATE", GuildID: 1 << 22, Data: json.RawMessage(`{"guild_id":"4194304","user_id":"2","channel_id":"11"}`)})
	waitFor(t, func() bool { return voices() == 2 })
	if err := sh.Handover(context.Background(), guildsIntent); err != nil {
		t.Fatal(err)
	}
	if n := voices(); n != -1 {
		t.Fatalf("the intent is gone: %d", n)
	}
}
