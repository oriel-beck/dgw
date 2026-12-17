package fakediscord

import (
	"encoding/json"
	"testing"
)

func TestGuildState(t *testing.T) {
	g := uint64(1 << 22)
	s := New(Config{IdentifyInterval: 1, Guilds: []Guild{{ID: g, Data: map[string]any{"name": "G",
		"channels": []any{map[string]any{"id": "10", "name": "general", "type": 0}}}}}})
	defer s.Close()
	c, _ := login(t, s, false, mask(t, "GUILDS"))
	p := c.nextDispatch()
	var gc struct {
		Name     string           `json:"name"`
		Channels []map[string]any `json:"channels"`
	}
	_ = json.Unmarshal(p.D, &gc)
	if p.T != "GUILD_CREATE" || gc.Name != "G" || len(gc.Channels) != 1 {
		t.Fatalf("got %s", p.Raw)
	}

	s.SetChannel(g, map[string]any{"id": "11", "name": "new", "type": 0})
	s.SetChannel(g, map[string]any{"id": "10", "name": "renamed", "type": 0})
	s.DeleteChannel(g, "11")
	s.SetRole(g, map[string]any{"id": "20", "name": "mods"})
	s.DeleteRole(g, "20")
	s.SetThread(g, map[string]any{"id": "30", "parent_id": "10", "type": 11})
	s.UpdateGuild(g, map[string]any{"name": "G2"})
	for _, want := range []string{"CHANNEL_CREATE", "CHANNEL_UPDATE", "CHANNEL_DELETE", "GUILD_ROLE_CREATE", "GUILD_ROLE_DELETE",
		"THREAD_CREATE", "GUILD_UPDATE"} {
		if p := c.nextDispatch(); p.T != want || !jsonHas(p.D, "guild_id", "4194304") && p.T != "GUILD_UPDATE" {
			t.Fatalf("want %s, got %s", want, p.Raw)
		}
	}
	st, _ := s.Guild(g)
	if st.Guild["name"] != "G2" || len(st.Channels) != 1 || st.Channels["10"]["name"] != "renamed" || len(st.Roles) != 0 || len(st.Threads) != 1 {
		t.Fatalf("state %+v", st)
	}

	// A guild joined later is in the next READY and gets a GUILD_CREATE now.
	s.AddGuild(Guild{ID: 2 << 22})
	if p := c.nextDispatch(); p.T != "GUILD_CREATE" || !jsonHas(p.D, "id", "8388608") {
		t.Fatalf("got %s", p.Raw)
	}
	_, ready := login(t, s, false, mask(t, "GUILDS"))
	if len(ready.Guilds) != 2 {
		t.Fatalf("READY guilds %v", ready.Guilds)
	}
}

func TestMemberChunks(t *testing.T) {
	g := uint64(1 << 22)
	s := New(Config{IdentifyInterval: 1, Guilds: []Guild{{ID: g, Members: 2500}}})
	defer s.Close()
	c, _ := login(t, s, false, mask(t, "GUILD_MEMBERS"))
	c.send(8, map[string]any{"guild_id": "4194304", "query": "", "limit": 0, "nonce": "n1"})
	total := 0
	for i := range 3 {
		p := c.nextDispatch()
		var ch struct {
			Members []any  `json:"members"`
			Index   int    `json:"chunk_index"`
			Count   int    `json:"chunk_count"`
			Nonce   string `json:"nonce"`
			GuildID string `json:"guild_id"`
		}
		_ = json.Unmarshal(p.D, &ch)
		if p.T != "GUILD_MEMBERS_CHUNK" || ch.Index != i || ch.Count != 3 || ch.Nonce != "n1" || ch.GuildID != "4194304" {
			t.Fatalf("chunk %d: %s", i, p.Raw)
		}
		total += len(ch.Members)
	}
	if total != 2500 {
		t.Fatalf("%d members", total)
	}
}
