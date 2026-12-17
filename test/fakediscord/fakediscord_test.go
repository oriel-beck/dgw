package fakediscord

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/spec"
)

func mask(t *testing.T, names ...string) uint64 {
	t.Helper()
	m, err := spec.ParseNames(names)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// guildOnShard returns a guild ID owned by shard of count.
func guildOnShard(shard, count int) uint64 {
	for id := uint64(1 << 22); ; id += 1 << 22 {
		if int((id>>22)%uint64(count)) == shard {
			return id
		}
	}
}

func msg(id string) map[string]any {
	return map[string]any{"id": id, "channel_id": "5", "content": "hi " + id, "author": map[string]any{"id": "77"}}
}

// The milestone 1 check: connect, receive an event, drop, resume and get the
// missed event. Run with and without zstd.
func TestConnectReceiveDropResume(t *testing.T) {
	for _, useZstd := range []bool{false, true} {
		name := "json"
		if useZstd {
			name = "zstd"
		}
		t.Run(name, func(t *testing.T) {
			s := New(Config{})
			defer s.Close()
			intents := mask(t, "GUILDS", "GUILD_MESSAGES", "MESSAGE_CONTENT")
			c, ready := login(t, s, useZstd, intents)
			if ready.ResumeGatewayURL != s.ResumeURL() {
				t.Fatalf("resume url %q", ready.ResumeGatewayURL)
			}

			s.Dispatch(Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22, Data: msg("1")})
			p := c.nextDispatch()
			if p.T != "MESSAGE_CREATE" || !jsonHas(p.D, "id", "1") {
				t.Fatalf("got %s %s", p.T, p.D)
			}
			seq := c.lastSeq

			// Drop the TCP connection without a close frame.
			if err := s.Disconnect(ready.SessionID, 0); err != nil {
				t.Fatal(err)
			}
			c.waitClose()
			waitDisconnected(t, s, ready.SessionID)

			// Missed while disconnected.
			if n := s.Dispatch(Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22, Data: msg("2")}); n != 1 {
				t.Fatalf("dispatched to %d sessions", n)
			}

			c2 := dial(t, ready.ResumeGatewayURL, useZstd)
			c2.hello()
			c2.send(6, map[string]any{"token": s.Token(), "session_id": ready.SessionID, "seq": seq})
			p = c2.nextDispatch()
			if p.T != "MESSAGE_CREATE" || !jsonHas(p.D, "id", "2") || *p.S != seq+1 {
				t.Fatalf("expected replayed message 2 with seq %d, got %s", seq+1, p.Raw)
			}
			if p = c2.nextDispatch(); p.T != "RESUMED" {
				t.Fatalf("expected RESUMED, got %s", p.T)
			}

			// Live events continue on the resumed connection.
			s.Dispatch(Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22, Data: msg("3")})
			if p = c2.nextDispatch(); !jsonHas(p.D, "id", "3") {
				t.Fatalf("got %s", p.Raw)
			}
			st := s.Stats()
			if st.Identifies != 1 || st.Resumes != 1 || st.ResumesOffURL != 0 {
				t.Fatalf("stats %+v", st)
			}
		})
	}
}

func waitDisconnected(t *testing.T, s *Server, id string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, si := range s.Sessions() {
			if si.ID == id && !si.Connected {
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("session still connected")
}

func jsonHas(d json.RawMessage, key, want string) bool {
	var m map[string]any
	if json.Unmarshal(d, &m) != nil {
		return false
	}
	v, _ := m[key].(string)
	return v == want
}
