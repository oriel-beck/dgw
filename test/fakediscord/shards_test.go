package fakediscord

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

func TestManyShards(t *testing.T) {
	const count = 4
	var guilds []Guild
	for shard := 0; shard < count; shard++ {
		guilds = append(guilds, Guild{ID: guildOnShard(shard, count)})
	}
	s := New(Config{Shards: count, MaxConcurrency: count, Guilds: guilds})
	defer s.Close()

	clients := make([]*testClient, count)
	for shard := 0; shard < count; shard++ {
		c, ready := login(t, s, shard%2 == 1, mask(t, "GUILDS", "GUILD_MESSAGES"), shard, count)
		if len(ready.Guilds) != 1 || ready.Guilds[0].ID != fmt.Sprint(guilds[shard].ID) {
			t.Fatalf("shard %d READY guilds %v", shard, ready.Guilds)
		}
		if p := c.nextDispatch(); p.T != "GUILD_CREATE" || !jsonHas(p.D, "id", fmt.Sprint(guilds[shard].ID)) {
			t.Fatalf("shard %d: got %s", shard, p.Raw)
		}
		clients[shard] = c
	}
	// Each guild's events go only to its shard.
	for shard := 0; shard < count; shard++ {
		s.Dispatch(Event{Name: "MESSAGE_CREATE", GuildID: guilds[shard].ID, Data: msg(fmt.Sprint(shard))})
	}
	for shard, c := range clients {
		if p := c.nextDispatch(); !jsonHas(p.D, "id", fmt.Sprint(shard)) {
			t.Fatalf("shard %d got %s", shard, p.Raw)
		}
		c.expectNothing(20 * time.Millisecond)
	}
	if st := s.Stats(); st.IdentifyRateLimited != 0 {
		t.Fatalf("rate limited with max_concurrency %d: %+v", count, st)
	}
}

// Several sessions may hold the same shard; each gets every event, with its
// own sequence numbers. Sessions with different shard counts route by their
// own count, as during a reshard.
func TestSeveralSessionsPerShard(t *testing.T) {
	s := New(Config{IdentifyInterval: time.Millisecond})
	defer s.Close()
	a, ra := login(t, s, false, mask(t, "GUILD_MESSAGES"), 0, 2)
	b, rb := login(t, s, true, mask(t, "GUILD_MESSAGES", "GUILD_MESSAGE_REACTIONS"), 0, 2)
	if ra.SessionID == rb.SessionID {
		t.Fatal("sessions share an ID")
	}
	c, _ := login(t, s, false, mask(t, "GUILD_MESSAGES"), 0, 4)

	g := guildOnShard(0, 4) // shard 0 of 2 and of 4
	s.Dispatch(Event{Name: "MESSAGE_CREATE", GuildID: g, Data: msg("both")})
	for _, cl := range []*testClient{a, b, c} {
		if p := cl.nextDispatch(); !jsonHas(p.D, "id", "both") || *p.S != 2 {
			t.Fatalf("got %s", p.Raw)
		}
	}
	// Shard 0 of 2 but shard 2 of 4: only a and b.
	g2 := guildOnShard(2, 4)
	s.Dispatch(Event{Name: "MESSAGE_CREATE", GuildID: g2, Data: msg("half")})
	a.nextDispatch()
	b.nextDispatch()
	c.expectNothing(20 * time.Millisecond)

	// Only b has the reactions intent.
	s.Dispatch(Event{Name: "MESSAGE_REACTION_ADD", GuildID: g, Data: map[string]any{"message_id": "1"}})
	if p := b.nextDispatch(); p.T != "MESSAGE_REACTION_ADD" {
		t.Fatalf("got %s", p.T)
	}
	a.expectNothing(20 * time.Millisecond)
}

func TestLoginLimits(t *testing.T) {
	s := New(Config{SessionStartTotal: 3, MaxConcurrency: 2, IdentifyInterval: 200 * time.Millisecond, Shards: 4})
	defer s.Close()

	gb := gatewayBot(t, s)
	if gb.Shards != 4 || gb.SessionStartLimit.Total != 3 || gb.SessionStartLimit.Remaining != 3 || gb.SessionStartLimit.MaxConcurrency != 2 {
		t.Fatalf("gateway/bot %+v", gb)
	}

	// Shards 0 and 1 are in different buckets: both may log in at once.
	login(t, s, false, mask(t, "GUILDS"), 0, 4)
	login(t, s, false, mask(t, "GUILDS"), 1, 4)
	// Shard 2 shares bucket 0 with shard 0: too soon.
	c := dial(t, s.GatewayURL(), false)
	c.hello()
	c.identify(s.Token(), mask(t, "GUILDS"), 2, 4)
	if p := c.next(); p.Op != 9 || string(p.D) != "false" {
		t.Fatalf("expected Invalid Session, got %s", p.Raw)
	}
	if st := s.Stats(); st.IdentifyRateLimited != 1 || st.Identifies != 2 {
		t.Fatalf("stats %+v", st)
	}
	time.Sleep(210 * time.Millisecond)
	c.identify(s.Token(), mask(t, "GUILDS"), 2, 4)
	if p := c.nextDispatch(); p.T != "READY" {
		t.Fatalf("got %s", p.T)
	}
	if gb = gatewayBot(t, s); gb.SessionStartLimit.Remaining != 0 {
		t.Fatalf("remaining %d", gb.SessionStartLimit.Remaining)
	}

	// Going over the daily budget ends every session and resets the token.
	time.Sleep(210 * time.Millisecond)
	c4 := dial(t, s.GatewayURL(), false)
	c4.hello()
	c4.identify(s.Token(), mask(t, "GUILDS"), 3, 4)
	if code := c4.waitClose(); code != 4004 {
		t.Fatalf("close code %d", code)
	}
	if code := c.waitClose(); code != 4004 {
		t.Fatalf("existing session close code %d", code)
	}
	if st := s.Stats(); st.TokenResets != 1 {
		t.Fatalf("stats %+v", st)
	}
	resp := get(t, s, "/api/v10/gateway/bot", s.Token())
	if resp.StatusCode != 401 {
		t.Fatalf("status %d after token reset", resp.StatusCode)
	}
}

func TestRESTAuthAndApplication(t *testing.T) {
	s := New(Config{Privileged: mask(t, "GUILD_MEMBERS", "MESSAGE_CONTENT")})
	defer s.Close()
	if resp := get(t, s, "/api/v10/gateway/bot", "wrong"); resp.StatusCode != 401 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	resp := get(t, s, "/api/v10/applications/@me", s.Token())
	var app struct {
		ID    string `json:"id"`
		Flags uint64 `json:"flags"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&app)
	if app.ID != "1000" || app.Flags != 1<<14|1<<18 {
		t.Fatalf("app %+v", app)
	}
}

type gatewayBotResp struct {
	URL               string `json:"url"`
	Shards            int    `json:"shards"`
	SessionStartLimit struct {
		Total          int `json:"total"`
		Remaining      int `json:"remaining"`
		ResetAfter     int `json:"reset_after"`
		MaxConcurrency int `json:"max_concurrency"`
	} `json:"session_start_limit"`
}

func gatewayBot(t *testing.T, s *Server) gatewayBotResp {
	t.Helper()
	resp := get(t, s, "/api/v10/gateway/bot", s.Token())
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	var gb gatewayBotResp
	if err := json.NewDecoder(resp.Body).Decode(&gb); err != nil {
		t.Fatal(err)
	}
	if gb.URL != s.GatewayURL() {
		t.Fatalf("url %q", gb.URL)
	}
	return gb
}

func get(t *testing.T, s *Server, path, token string) *http.Response {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, s.URL()+path, nil)
	req.Header.Set("Authorization", "Bot "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func TestCommandsRecorded(t *testing.T) {
	s := New(Config{})
	defer s.Close()
	c, ready := login(t, s, false, mask(t, "GUILDS"))
	c.send(3, map[string]any{"status": "idle", "afk": false, "activities": []any{}, "since": nil})
	c.send(8, map[string]any{"guild_id": "1", "limit": 0, "nonce": "n1"})
	deadline := time.Now().Add(5 * time.Second)
	for len(s.Commands()) < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cmds := s.Commands()
	if len(cmds) != 2 || cmds[0].Op != 3 || cmds[1].Op != 8 || cmds[1].SessionID != ready.SessionID {
		t.Fatalf("commands %+v", cmds)
	}
}

// Latency delays one session's payloads without reordering them.
func TestLatency(t *testing.T) {
	var n atomic.Int32
	s := New(Config{IdentifyInterval: time.Millisecond, Latency: func(string, int) time.Duration {
		if n.Add(1) == 1 {
			return 300 * time.Millisecond // the first session is slow
		}
		return 0
	}})
	defer s.Close()
	slow, _ := login(t, s, false, mask(t, "GUILD_MESSAGES"))
	fast, _ := login(t, s, false, mask(t, "GUILD_MESSAGES"))
	start := time.Now()
	for _, id := range []string{"1", "2", "3"} {
		s.Dispatch(Event{Name: "MESSAGE_CREATE", GuildID: guildOnShard(0, 1), Data: msg(id)})
	}
	for _, id := range []string{"1", "2", "3"} {
		if p := fast.nextDispatch(); !jsonHas(p.D, "id", id) {
			t.Fatalf("fast got %s", p.Raw)
		}
	}
	if d := time.Since(start); d > 200*time.Millisecond {
		t.Fatalf("fast session took %v", d)
	}
	for _, id := range []string{"1", "2", "3"} {
		if p := slow.nextDispatch(); !jsonHas(p.D, "id", id) {
			t.Fatalf("slow got %s", p.Raw)
		}
	}
	if d := time.Since(start); d < 300*time.Millisecond {
		t.Fatalf("slow session took only %v", d)
	}
}

// An unavailable guild is in READY but gets no GUILD_CREATE.
func TestUnavailableGuild(t *testing.T) {
	s := New(Config{Guilds: []Guild{{ID: 1 << 22, Unavailable: true}, {ID: 2 << 22}}})
	defer s.Close()
	c, ready := login(t, s, false, mask(t, "GUILDS"))
	if len(ready.Guilds) != 2 {
		t.Fatalf("READY guilds %v", ready.Guilds)
	}
	if p := c.nextDispatch(); p.T != "GUILD_CREATE" || !jsonHas(p.D, "id", fmt.Sprint(2<<22)) {
		t.Fatalf("got %s", p.Raw)
	}
	c.expectNothing(50 * time.Millisecond)
}
