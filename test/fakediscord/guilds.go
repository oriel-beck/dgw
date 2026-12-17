package fakediscord

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
)

// guildState is a guild's live state: what a new GUILD_CREATE carries.
type guildState struct {
	base     map[string]any            // guild fields except the lists
	channels map[string]map[string]any // by ID
	roles    map[string]map[string]any
	threads  map[string]map[string]any
	members  int
	// unavailable guilds get no GUILD_CREATE after READY.
	unavailable bool
}

type guildStore struct {
	mu     sync.Mutex
	guilds map[uint64]*guildState
}

func newGuildState(g Guild) *guildState {
	st := &guildState{base: map[string]any{"name": fmt.Sprintf("Guild %d", g.ID)},
		channels: map[string]map[string]any{}, roles: map[string]map[string]any{}, threads: map[string]map[string]any{},
		members: g.Members, unavailable: g.Unavailable}
	for k, v := range g.Data {
		switch k {
		case "channels", "roles", "threads":
			list, _ := v.([]any)
			for _, o := range list {
				if m, ok := o.(map[string]any); ok {
					st.list(k)[fmt.Sprint(m["id"])] = m
				}
			}
		default:
			st.base[k] = v
		}
	}
	st.base["id"] = strconv.FormatUint(g.ID, 10)
	return st
}

func (st *guildState) list(kind string) map[string]map[string]any {
	switch kind {
	case "channels":
		return st.channels
	case "roles":
		return st.roles
	}
	return st.threads
}

func sortedValues(m map[string]map[string]any) []any {
	out := []any{}
	for _, k := range slices.Sorted(maps.Keys(m)) {
		out = append(out, m[k])
	}
	return out
}

// payload is the GUILD_CREATE data.
func (st *guildState) payload() []byte {
	m := maps.Clone(st.base)
	m["channels"], m["roles"], m["threads"] = sortedValues(st.channels), sortedValues(st.roles), sortedValues(st.threads)
	m["member_count"] = st.members
	b, _ := json.Marshal(m)
	return b
}

// GuildState is a guild as the fake holds it now.
type GuildState struct {
	Guild    map[string]any // without the lists
	Channels map[string]map[string]any
	Roles    map[string]map[string]any
	Threads  map[string]map[string]any
}

// Guild returns a guild's current state (deep copies).
func (s *Server) Guild(id uint64) (GuildState, bool) {
	s.gs.mu.Lock()
	defer s.gs.mu.Unlock()
	st := s.gs.guilds[id]
	if st == nil {
		return GuildState{}, false
	}
	clone := func(m map[string]map[string]any) map[string]map[string]any {
		out := map[string]map[string]any{}
		for k, v := range m {
			out[k] = deepCopy(v)
		}
		return out
	}
	return GuildState{Guild: deepCopy(st.base), Channels: clone(st.channels), Roles: clone(st.roles), Threads: clone(st.threads)}, true
}

func deepCopy(m map[string]any) map[string]any {
	b, _ := json.Marshal(m)
	var out map[string]any
	_ = json.Unmarshal(b, &out)
	return out
}

// guildList returns the guilds the bot is in, by ID.
func (s *Server) guildList() []Guild {
	s.gs.mu.Lock()
	defer s.gs.mu.Unlock()
	var out []Guild
	for _, id := range slices.Sorted(maps.Keys(s.gs.guilds)) {
		out = append(out, Guild{ID: id, Unavailable: s.gs.guilds[id].unavailable})
	}
	return out
}

// guildPayload returns the GUILD_CREATE data of a guild.
func (s *Server) guildPayload(id uint64) []byte {
	s.gs.mu.Lock()
	defer s.gs.mu.Unlock()
	return s.gs.guilds[id].payload()
}

// SetChannel creates or updates a channel (its "id" must be set) and
// dispatches CHANNEL_CREATE or CHANNEL_UPDATE. Threads go through
// SetThread.
func (s *Server) SetChannel(guildID uint64, ch map[string]any) {
	s.set(guildID, "channels", ch, "CHANNEL_CREATE", "CHANNEL_UPDATE")
}

// DeleteChannel deletes a channel and dispatches CHANNEL_DELETE.
func (s *Server) DeleteChannel(guildID uint64, id string) {
	s.del(guildID, "channels", id, "CHANNEL_DELETE", nil)
}

// SetRole creates or updates a role and dispatches GUILD_ROLE_CREATE or
// GUILD_ROLE_UPDATE.
func (s *Server) SetRole(guildID uint64, role map[string]any) {
	s.set(guildID, "roles", role, "GUILD_ROLE_CREATE", "GUILD_ROLE_UPDATE")
}

// DeleteRole deletes a role and dispatches GUILD_ROLE_DELETE.
func (s *Server) DeleteRole(guildID uint64, id string) {
	s.del(guildID, "roles", id, "GUILD_ROLE_DELETE", map[string]any{"role_id": id})
}

// SetThread creates or updates an active thread and dispatches
// THREAD_CREATE or THREAD_UPDATE.
func (s *Server) SetThread(guildID uint64, th map[string]any) {
	s.set(guildID, "threads", th, "THREAD_CREATE", "THREAD_UPDATE")
}

// DeleteThread deletes a thread and dispatches THREAD_DELETE.
func (s *Server) DeleteThread(guildID uint64, id string) {
	s.del(guildID, "threads", id, "THREAD_DELETE", nil)
}

// UpdateGuild changes guild fields and dispatches GUILD_UPDATE.
func (s *Server) UpdateGuild(guildID uint64, fields map[string]any) {
	s.gs.mu.Lock()
	st := s.gs.guilds[guildID]
	for k, v := range fields {
		st.base[k] = v
	}
	data := maps.Clone(st.base)
	s.gs.mu.Unlock()
	s.Dispatch(Event{Name: "GUILD_UPDATE", GuildID: guildID, Data: data})
}

// AddGuild adds a guild, as when the bot joins one, and dispatches its
// GUILD_CREATE.
func (s *Server) AddGuild(g Guild) {
	s.gs.mu.Lock()
	s.gs.guilds[g.ID] = newGuildState(g)
	p := s.gs.guilds[g.ID].payload()
	s.gs.mu.Unlock()
	s.Dispatch(Event{Name: "GUILD_CREATE", GuildID: g.ID, Data: json.RawMessage(p)})
}

func (s *Server) set(guildID uint64, kind string, obj map[string]any, create, update string) {
	gid := strconv.FormatUint(guildID, 10)
	obj = deepCopy(obj)
	obj["guild_id"] = gid
	id := fmt.Sprint(obj["id"])
	s.gs.mu.Lock()
	list := s.gs.guilds[guildID].list(kind)
	name := update
	if _, ok := list[id]; !ok {
		name = create
	}
	list[id] = obj
	s.gs.mu.Unlock()
	var data any = obj
	if kind == "roles" {
		data = map[string]any{"guild_id": gid, "role": obj}
	}
	s.Dispatch(Event{Name: name, GuildID: guildID, Data: data})
}

func (s *Server) del(guildID uint64, kind, id, name string, data map[string]any) {
	gid := strconv.FormatUint(guildID, 10)
	s.gs.mu.Lock()
	list := s.gs.guilds[guildID].list(kind)
	old := list[id]
	delete(list, id)
	s.gs.mu.Unlock()
	if data == nil {
		data = map[string]any{"id": id, "guild_id": gid}
		if old != nil {
			data = old
		}
	}
	data["guild_id"] = gid
	s.Dispatch(Event{Name: name, GuildID: guildID, Data: data})
}

// memberChunks answers opcode 8 on a session: the guild's members in
// chunks of up to 1000, each with the request's nonce. s.mu is held.
func (s *Server) memberChunksLocked(ss *session, raw json.RawMessage) {
	var req struct {
		GuildID string `json:"guild_id"`
		Nonce   string `json:"nonce"`
		Limit   int    `json:"limit"`
	}
	if json.Unmarshal(raw, &req) != nil {
		return
	}
	gid, _ := strconv.ParseUint(req.GuildID, 10, 64)
	s.gs.mu.Lock()
	n := 0
	if st := s.gs.guilds[gid]; st != nil {
		n = st.members
	}
	s.gs.mu.Unlock()
	if req.Limit > 0 && req.Limit < n {
		n = req.Limit
	}
	count := max(1, (n+999)/1000)
	for i := range count {
		var members []any
		for j := i * 1000; j < min(n, (i+1)*1000); j++ {
			members = append(members, map[string]any{"user": map[string]any{"id": strconv.Itoa(j + 1)}, "roles": []any{}})
		}
		if members == nil {
			members = []any{}
		}
		d, _ := json.Marshal(map[string]any{"guild_id": req.GuildID, "members": members,
			"chunk_index": i, "chunk_count": count, "nonce": req.Nonce})
		s.deliverLocked(ss, "GUILD_MEMBERS_CHUNK", d)
	}
}
