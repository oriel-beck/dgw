package fakediscord

import (
	"context"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestIdentifyCloseCodes(t *testing.T) {
	guilds := mask(t, "GUILDS")
	cases := []struct {
		name string
		cfg  Config
		run  func(c *testClient, s *Server)
		want websocket.StatusCode
	}{
		{"bad token", Config{}, func(c *testClient, s *Server) { c.identify("wrong", guilds) }, 4004},
		{"unknown intent", Config{}, func(c *testClient, s *Server) { c.identify(s.Token(), guilds|1<<40) }, 4013},
		{"privileged not enabled", Config{NoPrivileged: true}, func(c *testClient, s *Server) {
			c.identify(s.Token(), mask(t, "GUILD_MEMBERS"))
		}, 4014},
		{"invalid shard", Config{}, func(c *testClient, s *Server) { c.identify(s.Token(), guilds, 2, 2) }, 4010},
		{"sharding required", Config{MinShards: 2}, func(c *testClient, s *Server) { c.identify(s.Token(), guilds, 0, 1) }, 4011},
		{"not authenticated", Config{}, func(c *testClient, s *Server) { c.send(3, map[string]any{"status": "online"}) }, 4003},
		{"unknown opcode", Config{}, func(c *testClient, s *Server) { c.send(99, nil) }, 4001},
		{"decode error", Config{}, func(c *testClient, s *Server) {
			_ = c.ws.Write(context.Background(), websocket.MessageText, []byte("{nope"))
		}, 4002},
		{"already authenticated", Config{}, func(c *testClient, s *Server) {
			c.identify(s.Token(), guilds)
			c.nextDispatch()
			c.identify(s.Token(), guilds)
		}, 4005},
		{"privileged only in the app flags", Config{NoPrivileged: true}, func(c *testClient, s *Server) {
			s.SetAppPrivileged(mask(t, "GUILD_MEMBERS"))
			c.identify(s.Token(), mask(t, "GUILD_MEMBERS"))
		}, 4014},
		{"injected failure", Config{}, func(c *testClient, s *Server) {
			s.FailNextIdentify(4014)
			c.identify(s.Token(), guilds)
		}, 4014},
		{"send rate limit", Config{SendLimit: 5}, func(c *testClient, s *Server) {
			for i := 0; i < 6; i++ {
				c.send(1, nil)
			}
		}, 4008},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := New(tc.cfg)
			defer s.Close()
			c := dial(t, s.GatewayURL(), false)
			c.hello()
			tc.run(c, s)
			if code := c.waitClose(); code != tc.want {
				t.Fatalf("close code %d, want %d", code, tc.want)
			}
		})
	}
}

func TestInvalidAPIVersion(t *testing.T) {
	s := New(Config{})
	defer s.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ws, _, err := websocket.Dial(ctx, s.GatewayURL()+"/?v=6&encoding=json", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer ws.CloseNow()
	_, _, err = ws.Read(ctx)
	if code := websocket.CloseStatus(err); code != 4012 {
		t.Fatalf("close code %d (%v), want 4012", code, err)
	}
}

func TestServerCloseKeepsSession(t *testing.T) {
	s := New(Config{})
	defer s.Close()
	c, ready := login(t, s, false, mask(t, "GUILDS"))
	if err := s.Disconnect(ready.SessionID, 4000); err != nil {
		t.Fatal(err)
	}
	if code := c.waitClose(); code != 4000 {
		t.Fatalf("close code %d", code)
	}
	waitDisconnected(t, s, ready.SessionID)
	if !sessionInfo(t, s, ready.SessionID).Resumable {
		t.Fatal("a 4000 close must keep the session")
	}
}

// Closing with 1000 or 1001 ends the session, so a resume fails.
func TestClientNormalCloseEndsSession(t *testing.T) {
	for _, code := range []websocket.StatusCode{websocket.StatusNormalClosure, websocket.StatusGoingAway} {
		s := New(Config{})
		c, ready := login(t, s, false, mask(t, "GUILDS"))
		_ = c.ws.Close(code, "bye")
		waitDisconnected(t, s, ready.SessionID)

		c2 := dial(t, ready.ResumeGatewayURL, false)
		c2.hello()
		c2.send(6, map[string]any{"token": s.Token(), "session_id": ready.SessionID, "seq": c.lastSeq})
		if p := c2.next(); p.Op != 9 || string(p.D) != "false" {
			t.Fatalf("code %d: expected Invalid Session false, got %s", code, p.Raw)
		}
		s.Close()
	}
}

// A client closing with another code keeps the session resumable.
func TestClientOtherCloseKeepsSession(t *testing.T) {
	s := New(Config{})
	defer s.Close()
	c, ready := login(t, s, false, mask(t, "GUILDS"))
	_ = c.ws.Close(4200, "restarting")
	waitDisconnected(t, s, ready.SessionID)
	if !sessionInfo(t, s, ready.SessionID).Resumable {
		t.Fatal("a 4200 close must keep the session")
	}
}

func TestResumeFailures(t *testing.T) {
	t.Run("unknown session", func(t *testing.T) {
		s := New(Config{})
		defer s.Close()
		c := dial(t, s.ResumeURL(), false)
		c.hello()
		c.send(6, map[string]any{"token": s.Token(), "session_id": "nope", "seq": 1})
		if p := c.next(); p.Op != 9 || string(p.D) != "false" {
			t.Fatalf("got %s", p.Raw)
		}
	})
	t.Run("expired", func(t *testing.T) {
		s := New(Config{ResumeWindow: 50 * time.Millisecond})
		defer s.Close()
		c, ready := login(t, s, false, mask(t, "GUILDS"))
		_ = s.Disconnect(ready.SessionID, 0)
		c.waitClose()
		time.Sleep(100 * time.Millisecond)
		c2 := dial(t, ready.ResumeGatewayURL, false)
		c2.hello()
		c2.send(6, map[string]any{"token": s.Token(), "session_id": ready.SessionID, "seq": c.lastSeq})
		if p := c2.next(); p.Op != 9 {
			t.Fatalf("got %s", p.Raw)
		}
	})
	t.Run("seq ahead", func(t *testing.T) {
		s := New(Config{})
		defer s.Close()
		c, ready := login(t, s, false, mask(t, "GUILDS"))
		_ = s.Disconnect(ready.SessionID, 0)
		c.waitClose()
		c2 := dial(t, ready.ResumeGatewayURL, false)
		c2.hello()
		c2.send(6, map[string]any{"token": s.Token(), "session_id": ready.SessionID, "seq": c.lastSeq + 10})
		if code := c2.waitClose(); code != 4007 {
			t.Fatalf("close code %d, want 4007", code)
		}
	})
	t.Run("replay buffer overrun", func(t *testing.T) {
		s := New(Config{ReplayBuffer: 3})
		defer s.Close()
		c, ready := login(t, s, false, mask(t, "GUILD_MESSAGES"))
		_ = s.Disconnect(ready.SessionID, 0)
		c.waitClose()
		waitDisconnected(t, s, ready.SessionID)
		for i := 0; i < 5; i++ {
			s.Dispatch(Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22, Data: msg("x")})
		}
		c2 := dial(t, ready.ResumeGatewayURL, false)
		c2.hello()
		c2.send(6, map[string]any{"token": s.Token(), "session_id": ready.SessionID, "seq": c.lastSeq})
		if p := c2.next(); p.Op != 9 {
			t.Fatalf("got %s", p.Raw)
		}
	})
	t.Run("invalidated", func(t *testing.T) {
		s := New(Config{})
		defer s.Close()
		c, ready := login(t, s, false, mask(t, "GUILDS"))
		if err := s.SendInvalidSession(ready.SessionID, false); err != nil {
			t.Fatal(err)
		}
		if p := c.next(); p.Op != 9 || string(p.D) != "false" {
			t.Fatalf("got %s", p.Raw)
		}
		if sessionInfo(t, s, ready.SessionID).Resumable {
			t.Fatal("session must be invalid")
		}
	})
}

// A resume on a new connection takes the session from the old one.
func TestResumeTakesOverSession(t *testing.T) {
	s := New(Config{})
	defer s.Close()
	old, ready := login(t, s, false, mask(t, "GUILD_MESSAGES"))

	c2 := dial(t, ready.ResumeGatewayURL, false)
	c2.hello()
	c2.send(6, map[string]any{"token": s.Token(), "session_id": ready.SessionID, "seq": old.lastSeq})
	if p := c2.nextDispatch(); p.T != "RESUMED" {
		t.Fatalf("got %s", p.T)
	}
	if code := old.waitClose(); code != 4000 {
		t.Fatalf("old connection close code %d", code)
	}
	s.Dispatch(Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22, Data: msg("after")})
	if p := c2.nextDispatch(); !jsonHas(p.D, "id", "after") {
		t.Fatalf("got %s", p.Raw)
	}
	// The old connection's close must not end the session.
	time.Sleep(20 * time.Millisecond)
	if si := sessionInfo(t, s, ready.SessionID); !si.Connected || !si.Resumable {
		t.Fatalf("session %+v", si)
	}
}

func TestReconnectRequest(t *testing.T) {
	s := New(Config{})
	defer s.Close()
	c, ready := login(t, s, false, mask(t, "GUILDS"))
	if err := s.SendReconnect(ready.SessionID); err != nil {
		t.Fatal(err)
	}
	if p := c.next(); p.Op != 7 {
		t.Fatalf("got %s", p.Raw)
	}
	if err := s.SendInvalidSession(ready.SessionID, true); err != nil {
		t.Fatal(err)
	}
	if p := c.next(); p.Op != 9 || string(p.D) != "true" {
		t.Fatalf("got %s", p.Raw)
	}
	if !sessionInfo(t, s, ready.SessionID).Resumable {
		t.Fatal("a resumable Invalid Session keeps the session")
	}
}

// Enabling a privileged intent at runtime changes the application flags
// and lets the gateway accept it.
func TestSetPrivileged(t *testing.T) {
	s := New(Config{NoPrivileged: true})
	defer s.Close()
	members := mask(t, "GUILD_MEMBERS")
	s.SetPrivileged(members)
	c := dial(t, s.GatewayURL(), false)
	c.hello()
	c.identify(s.Token(), members)
	if ev := c.nextDispatch(); ev.T != "READY" {
		t.Fatalf("got %s", ev.T)
	}
	if f := s.appFlags(); f != 1<<14 {
		t.Fatalf("flags %b", f)
	}
}
