package fakediscord

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/spec"
)

func TestHeartbeats(t *testing.T) {
	s := New(Config{HeartbeatInterval: 100 * time.Millisecond})
	defer s.Close()
	c, ready := login(t, s, false, mask(t, "GUILDS"))

	c.send(1, c.lastSeq)
	if p := c.next(); p.Op != 11 {
		t.Fatalf("expected ACK, got op %d", p.Op)
	}

	// The server can ask for a heartbeat.
	if err := s.RequestHeartbeat(ready.SessionID); err != nil {
		t.Fatal(err)
	}
	if p := c.next(); p.Op != 1 {
		t.Fatalf("expected op 1, got %d", p.Op)
	}

	// With ACKs off the client sees no ACK (a zombie connection).
	if err := s.SetHeartbeatAck(ready.SessionID, false); err != nil {
		t.Fatal(err)
	}
	c.send(1, c.lastSeq)
	select {
	case p := <-c.payloads:
		t.Fatalf("unexpected payload op %d", p.Op)
	case <-time.After(60 * time.Millisecond):
	}

	// Stop heartbeating: the server closes with 4009 after 1.5 intervals,
	// and the session ends ("reconnect and start a new one").
	if code := c.waitClose(); code != 4009 {
		t.Fatalf("close code %d, want 4009", code)
	}
	waitDisconnected(t, s, ready.SessionID)
	if si := sessionInfo(t, s, ready.SessionID); si.Resumable {
		t.Fatal("a heartbeat timeout must end the session")
	}
}

func sessionInfo(t *testing.T, s *Server, id string) SessionInfo {
	t.Helper()
	for _, si := range s.Sessions() {
		if si.ID == id {
			return si
		}
	}
	t.Fatalf("no session %s", id)
	return SessionInfo{}
}

func TestIntentFiltering(t *testing.T) {
	s := New(Config{IdentifyInterval: time.Millisecond})
	defer s.Close()
	guildOnly, _ := login(t, s, false, mask(t, "GUILD_MESSAGES"))
	dmOnly, _ := login(t, s, false, mask(t, "DIRECT_MESSAGES"))

	s.Dispatch(Event{Name: "MESSAGE_CREATE", Scope: spec.ScopeDM, Data: msg("dm")})
	if p := dmOnly.nextDispatch(); !jsonHas(p.D, "id", "dm") {
		t.Fatalf("dm session got %s", p.Raw)
	}
	s.Dispatch(Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22, Data: msg("guild")})
	if p := guildOnly.nextDispatch(); !jsonHas(p.D, "id", "guild") {
		t.Fatalf("guild session got %s", p.Raw)
	}
	// Each saw only its own scope.
	guildOnly.expectNothing(50 * time.Millisecond)
	dmOnly.expectNothing(50 * time.Millisecond)

	// Events that need no intent, and unknown events, reach everyone.
	s.Dispatch(Event{Name: "INTERACTION_CREATE", GuildID: 1 << 22, Data: map[string]any{"id": "9"}})
	s.Dispatch(Event{Name: "BRAND_NEW_EVENT", GuildID: 1 << 22, Data: map[string]any{"x": 1}})
	for _, c := range []*testClient{guildOnly, dmOnly} {
		if p := c.nextDispatch(); p.T != "INTERACTION_CREATE" {
			t.Fatalf("got %s", p.T)
		}
		if p := c.nextDispatch(); p.T != "BRAND_NEW_EVENT" {
			t.Fatalf("got %s", p.T)
		}
	}
}

func TestMessageContent(t *testing.T) {
	s := New(Config{IdentifyInterval: time.Millisecond})
	defer s.Close()
	without, _ := login(t, s, false, mask(t, "GUILD_MESSAGES", "DIRECT_MESSAGES"))
	with, _ := login(t, s, false, mask(t, "GUILD_MESSAGES", "MESSAGE_CONTENT"))

	full := map[string]any{
		"id": "1", "content": "secret", "author": map[string]any{"id": "77"},
		"embeds": []any{map[string]any{"title": "x"}}, "attachments": []any{map[string]any{"id": "2"}},
		"components": []any{map[string]any{"type": 1}}, "poll": map[string]any{"question": map[string]any{"text": "?"}},
	}
	s.Dispatch(Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22, Data: full})

	var got map[string]any
	_ = json.Unmarshal(without.nextDispatch().D, &got)
	if got["content"] != "" || len(got["embeds"].([]any)) != 0 || len(got["attachments"].([]any)) != 0 ||
		len(got["components"].([]any)) != 0 || got["poll"] != nil {
		t.Fatalf("content not stripped: %v", got)
	}
	_ = json.Unmarshal(with.nextDispatch().D, &got)
	if got["content"] != "secret" {
		t.Fatalf("content stripped with MESSAGE_CONTENT: %v", got)
	}

	// Exceptions: the bot is mentioned, the bot wrote it, or it is a DM.
	mention := map[string]any{"id": "3", "content": "hey bot", "author": map[string]any{"id": "77"},
		"mentions": []any{map[string]any{"id": "1001"}}}
	own := map[string]any{"id": "4", "content": "mine", "author": map[string]any{"id": "1001"}}
	dm := map[string]any{"id": "5", "content": "private", "author": map[string]any{"id": "77"}}
	s.Dispatch(Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22, Data: mention})
	s.Dispatch(Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22, Data: own})
	s.Dispatch(Event{Name: "MESSAGE_CREATE", Scope: spec.ScopeDM, Data: dm})
	for _, want := range []string{"hey bot", "mine", "private"} {
		_ = json.Unmarshal(without.nextDispatch().D, &got)
		if got["content"] != want {
			t.Fatalf("content %q, want %q", got["content"], want)
		}
	}
}

// Payload bytes reach the client unchanged, apart from the content filter.
func TestPayloadBytesUnchanged(t *testing.T) {
	s := New(Config{})
	defer s.Close()
	c, _ := login(t, s, true, mask(t, "GUILD_MESSAGES", "MESSAGE_CONTENT"))
	raw := json.RawMessage(`{"z":1,  "a":[1,2,{"k":"v"}],"unicode":"שלום","n":12345678901234567890}`)
	s.Dispatch(Event{Name: "SOMETHING_NEW", GuildID: 1 << 22, Data: raw})
	if p := c.nextDispatch(); string(p.D) != string(raw) {
		t.Fatalf("payload changed:\n got %s\nwant %s", p.D, raw)
	}
}
