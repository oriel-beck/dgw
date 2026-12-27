package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"sync"

	"github.com/oriel-beck/dgw/internal/store"
)

type object struct {
	pos    Pos
	writer int64 // the writer epoch that wrote it
	data   json.RawMessage
	parent uint64 // threads: the parent channel
}

type guild struct {
	base        object
	unavailable bool
	// last is the position of the last event applied to the guild.
	last     Pos
	channels map[uint64]object
	roles    map[uint64]object
	threads  map[uint64]object
	// voices is who is in voice, by user ID, or nil while that isn't known:
	// without GUILD_VOICE_STATES, and after a restart that resumed. It is
	// only in memory, never saved.
	voices map[uint64]object
}

func newGuild() *guild {
	return &guild{channels: map[uint64]object{}, roles: map[uint64]object{}, threads: map[uint64]object{}}
}

func (g *guild) touch(pos Pos) {
	if g.last.Less(pos) {
		g.last = pos
	}
}

func (g *guild) objects(kind string) map[uint64]object {
	switch kind {
	case store.CacheChannel:
		return g.channels
	case store.CacheRole:
		return g.roles
	case store.CacheThread:
		return g.threads
	}
	return nil
}

type key struct {
	kind  string
	guild uint64
	id    uint64
}

// keySelf holds the bot user and application from READY.
const keySelf = "cache.self"

// Memory is the standalone Cache: the state in memory, saved to the store
// (SQLite) in batches by Flush, and read back by Load after a restart. It is
// safe for concurrent use.
type Memory struct {
	st  Sink
	log *slog.Logger
	// writer is this process's writer epoch, saved with every object.
	writer int64
	// off keeps only the bot user and application (CACHE=off).
	off bool
	// shardWriters, in a cluster, are the lease epochs of the shards this
	// process runs, by {count, shard}: each guild's rows carry its
	// shard's. Others use writer.
	shardWriters map[[2]int]int64

	mu     sync.RWMutex
	guilds map[uint64]*guild
	self   json.RawMessage
	// Changes not saved yet: whole guilds to rewrite (or delete), single
	// objects, and the self value.
	dirtyGuilds map[uint64]bool
	dirty       map[key]bool
	dirtySelf   bool
}

// Sink is where a Memory cache saves its state: the store (standalone) or
// Redis (RedisSink). store.Store is a Sink.
type Sink interface {
	// LoadCache returns every saved row.
	LoadCache(ctx context.Context) ([]store.CacheRow, error)
	// SaveCache writes rows in one batch, in order (see store.CacheRow).
	// Rows that delete an object carry the guild's last position.
	SaveCache(ctx context.Context, rows []store.CacheRow) error
	LoadValue(ctx context.Context, key string) ([]byte, bool, error)
	SaveValue(ctx context.Context, key string, data []byte) error
}

// NewMemory returns an empty cache saving to st (nil: never saved), writing
// as writer epoch writer.
func NewMemory(st Sink, writer int64, log *slog.Logger) *Memory {
	if log == nil {
		log = slog.Default()
	}
	return &Memory{st: st, writer: writer, log: log, guilds: map[uint64]*guild{},
		dirtyGuilds: map[uint64]bool{}, dirty: map[key]bool{}}
}

// NewSelfOnly returns a cache that keeps no guilds, only the bot user and
// application (CACHE=off). Saved guild rows are left alone.
func NewSelfOnly(st Sink, writer int64, log *slog.Logger) *Memory {
	c := NewMemory(st, writer, log)
	c.off = true
	return c
}

// Enabled implements Cache.
func (c *Memory) Enabled() bool { return !c.off }

// Load reads the saved state. Call it before the first Apply.
func (c *Memory) Load(ctx context.Context) error {
	if c.st == nil {
		return nil
	}
	var rows []store.CacheRow
	if !c.off {
		var err error
		if rows, err = c.st.LoadCache(ctx); err != nil {
			return err
		}
	}
	self, _, err := c.st.LoadValue(ctx, keySelf)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.self = self
	for _, r := range rows {
		g := c.guilds[r.GuildID]
		if g == nil {
			g = newGuild()
			c.guilds[r.GuildID] = g
		}
		g.add(r)
	}
	// A guild whose base row is missing was half saved: drop it, the next
	// GUILD_CREATE brings it back.
	for id, g := range c.guilds {
		if g.base.data == nil {
			delete(c.guilds, id)
		}
	}
	return nil
}

// add puts a saved row into g.
func (g *guild) add(r store.CacheRow) {
	o := object{pos: Pos{r.Epoch, r.Seq}, writer: r.Writer, data: r.Data}
	g.touch(o.pos)
	switch r.Kind {
	case store.CacheGuild:
		g.base = o
		return
	case store.CacheStatus:
		g.unavailable = r.Data != nil
		return
	}
	if r.Kind == store.CacheThread {
		o.parent = parentOf(r.Data)
	}
	if m := g.objects(r.Kind); m != nil {
		m[r.ID] = o
	}
}

// snowflake reads a Discord ID string.
func snowflake(s string) uint64 {
	id, _ := strconv.ParseUint(s, 10, 64)
	return id
}

func parentOf(data json.RawMessage) uint64 {
	var t struct {
		ParentID string `json:"parent_id"`
	}
	_ = json.Unmarshal(data, &t)
	return snowflake(t.ParentID)
}

// Ready records the bot user and application from a READY of shard
// shardID of count, and forgets cached guilds of that shard that READY
// does not list (the bot left them while no session was open).
func (c *Memory) Ready(shardID, count int, data json.RawMessage) {
	var r struct {
		User        json.RawMessage `json:"user"`
		Application json.RawMessage `json:"application"`
		Guilds      []struct {
			ID string `json:"id"`
		} `json:"guilds"`
	}
	if err := json.Unmarshal(data, &r); err != nil {
		c.log.Warn("cache: bad READY", "err", err)
		return
	}
	self, _ := json.Marshal(map[string]json.RawMessage{"user": r.User, "application": r.Application})
	listed := map[uint64]bool{}
	for _, g := range r.Guilds {
		listed[snowflake(g.ID)] = true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.self, c.dirtySelf = self, true
	for id := range c.guilds {
		if count > 0 && int((id>>22)%uint64(count)) == shardID && !listed[id] {
			c.deleteGuild(id)
		}
	}
}

// Apply updates the cache with an event. Events must come in the order
// they are published.
func (c *Memory) Apply(name string, data json.RawMessage, pos Pos) {
	if c.off {
		return
	}
	var err error
	c.mu.Lock()
	defer c.mu.Unlock()
	switch name {
	case "GUILD_CREATE":
		err = c.guildCreate(data, pos)
	case "GUILD_UPDATE":
		err = c.guildUpdate(data, pos)
	case "GUILD_DELETE":
		var d struct {
			ID          string `json:"id"`
			Unavailable bool   `json:"unavailable"`
		}
		if err = json.Unmarshal(data, &d); err == nil {
			id := snowflake(d.ID)
			if g := c.guilds[id]; g != nil && d.Unavailable {
				g.unavailable = true
				g.touch(pos)
				c.dirty[key{store.CacheStatus, id, id}] = true
			} else {
				c.deleteGuild(id)
			}
		}
	case "CHANNEL_CREATE", "CHANNEL_UPDATE":
		err = c.set(store.CacheChannel, data, pos)
	case "CHANNEL_DELETE":
		var d struct {
			ID      string `json:"id"`
			GuildID string `json:"guild_id"`
		}
		if err = json.Unmarshal(data, &d); err == nil {
			gid, id := snowflake(d.GuildID), snowflake(d.ID)
			c.remove(store.CacheChannel, gid, id, pos)
			if g := c.guilds[gid]; g != nil {
				for tid, t := range g.threads {
					if t.parent == id {
						c.remove(store.CacheThread, gid, tid, pos)
					}
				}
			}
		}
	case "GUILD_ROLE_CREATE", "GUILD_ROLE_UPDATE":
		var d struct {
			GuildID string          `json:"guild_id"`
			Role    json.RawMessage `json:"role"`
		}
		if err = json.Unmarshal(data, &d); err == nil {
			err = c.setIn(store.CacheRole, snowflake(d.GuildID), d.Role, pos)
		}
	case "GUILD_ROLE_DELETE":
		var d struct {
			GuildID string `json:"guild_id"`
			RoleID  string `json:"role_id"`
		}
		if err = json.Unmarshal(data, &d); err == nil {
			c.remove(store.CacheRole, snowflake(d.GuildID), snowflake(d.RoleID), pos)
		}
	case "THREAD_CREATE", "THREAD_UPDATE":
		var d struct {
			ID       string `json:"id"`
			GuildID  string `json:"guild_id"`
			Metadata struct {
				Archived bool `json:"archived"`
			} `json:"thread_metadata"`
		}
		if err = json.Unmarshal(data, &d); err == nil {
			if d.Metadata.Archived {
				// Only active threads are kept.
				c.remove(store.CacheThread, snowflake(d.GuildID), snowflake(d.ID), pos)
			} else {
				err = c.set(store.CacheThread, data, pos)
			}
		}
	case "THREAD_DELETE":
		var d struct {
			ID      string `json:"id"`
			GuildID string `json:"guild_id"`
		}
		if err = json.Unmarshal(data, &d); err == nil {
			c.remove(store.CacheThread, snowflake(d.GuildID), snowflake(d.ID), pos)
		}
	case "THREAD_LIST_SYNC":
		err = c.threadListSync(data, pos)
	case "GUILD_EMOJIS_UPDATE":
		err = c.replaceField(data, pos, "emojis")
	case "GUILD_STICKERS_UPDATE":
		err = c.replaceField(data, pos, "stickers")
	case "GUILD_SOUNDBOARD_SOUNDS_UPDATE":
		err = c.replaceField(data, pos, "soundboard_sounds")
	case "STAGE_INSTANCE_CREATE", "STAGE_INSTANCE_UPDATE":
		err = c.listItem(data, pos, "stage_instances", "id", false)
	case "STAGE_INSTANCE_DELETE":
		err = c.listItem(data, pos, "stage_instances", "id", true)
	case "GUILD_SCHEDULED_EVENT_CREATE", "GUILD_SCHEDULED_EVENT_UPDATE":
		err = c.listItem(data, pos, "guild_scheduled_events", "id", false)
	case "GUILD_SCHEDULED_EVENT_DELETE":
		err = c.listItem(data, pos, "guild_scheduled_events", "id", true)
	case "GUILD_SOUNDBOARD_SOUND_CREATE", "GUILD_SOUNDBOARD_SOUND_UPDATE":
		err = c.listItem(data, pos, "soundboard_sounds", "sound_id", false)
	case "GUILD_SOUNDBOARD_SOUND_DELETE":
		err = c.listItem(data, pos, "soundboard_sounds", "sound_id", true)
	case "GUILD_MEMBER_ADD":
		err = c.memberCount(data, pos, 1)
	case "GUILD_MEMBER_REMOVE":
		err = c.memberCount(data, pos, -1)
	case "CHANNEL_PINS_UPDATE":
		err = c.pins(data, pos)
	case "VOICE_STATE_UPDATE":
		err = c.voiceState(data, pos)
	}
	if err != nil {
		c.log.Warn("cache: event not applied", "event", name, "err", err)
	}
}

// guildParts are the GUILD_CREATE fields kept as their own rows, or not at
// all (members and presences are not cached; for voice states see SetVoices).
var guildParts = []string{"channels", "roles", "threads", "members", "presences", "voice_states"}

func (c *Memory) guildCreate(data json.RawMessage, pos Pos) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	var id string
	if err := json.Unmarshal(fields["id"], &id); err != nil {
		return fmt.Errorf("guild id: %w", err)
	}
	g := newGuild()
	for kind, field := range map[string]string{store.CacheChannel: "channels", store.CacheRole: "roles", store.CacheThread: "threads"} {
		var list []json.RawMessage
		if raw, ok := fields[field]; ok {
			if err := json.Unmarshal(raw, &list); err != nil {
				return fmt.Errorf("%s: %w", field, err)
			}
		}
		for _, o := range list {
			var d struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal(o, &d); err != nil {
				return err
			}
			ob := object{pos: pos, writer: c.writer, data: o}
			if kind == store.CacheThread {
				ob.parent = parentOf(o)
			}
			g.objects(kind)[snowflake(d.ID)] = ob
		}
	}
	for _, f := range guildParts {
		delete(fields, f)
	}
	base, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	g.base, g.last = object{pos: pos, writer: c.writer, data: base}, pos
	gid := snowflake(id)
	c.guilds[gid] = g
	c.dirtyGuilds[gid] = true
	return nil
}

// SetVoices records who is in voice, from a GUILD_CREATE payload of a session
// with GUILD_VOICE_STATES. Without that intent Discord sends an empty list,
// which must not look like "nobody is in voice", so the shard decides.
func (c *Memory) SetVoices(data json.RawMessage, pos Pos) {
	if c.off {
		return
	}
	var d struct {
		ID     string            `json:"id"`
		Voices []json.RawMessage `json:"voice_states"`
	}
	if err := json.Unmarshal(data, &d); err != nil {
		c.log.Warn("cache: voice states not read", "err", err)
		return
	}
	voices := make(map[uint64]object, len(d.Voices))
	for _, raw := range d.Voices {
		var v struct {
			UserID string `json:"user_id"`
		}
		if json.Unmarshal(raw, &v) == nil && v.UserID != "" {
			voices[snowflake(v.UserID)] = object{pos: pos, data: raw}
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if g := c.guilds[snowflake(d.ID)]; g != nil {
		g.voices = voices
	}
}

// DropVoices forgets who is in voice in the guilds of shard shard (of
// count): its session no longer has GUILD_VOICE_STATES.
func (c *Memory) DropVoices(shard, count int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, g := range c.guilds {
		if count > 0 && int((id>>22)%uint64(count)) == shard {
			g.voices = nil
		}
	}
}

func (c *Memory) voiceState(data json.RawMessage, pos Pos) error {
	var v struct {
		GuildID   string  `json:"guild_id"`
		UserID    string  `json:"user_id"`
		ChannelID *string `json:"channel_id"`
	}
	if err := json.Unmarshal(data, &v); err != nil {
		return err
	}
	g := c.guilds[snowflake(v.GuildID)]
	if g == nil || g.voices == nil {
		return nil
	}
	if v.ChannelID == nil {
		delete(g.voices, snowflake(v.UserID))
	} else {
		g.voices[snowflake(v.UserID)] = object{pos: pos, data: data}
	}
	return nil
}

// guildUpdate merges a GUILD_UPDATE into the stored guild. GUILD_UPDATE
// lacks the fields only GUILD_CREATE has (joined_at, large, member_count,
// stage_instances, guild_scheduled_events, soundboard_sounds...), so those
// are kept.
func (c *Memory) guildUpdate(data json.RawMessage, pos Pos) error {
	var update map[string]json.RawMessage
	if err := json.Unmarshal(data, &update); err != nil {
		return err
	}
	var id string
	if err := json.Unmarshal(update["id"], &id); err != nil {
		return fmt.Errorf("guild id: %w", err)
	}
	for _, f := range guildParts {
		delete(update, f)
	}
	return c.editBase(snowflake(id), pos, func(fields map[string]json.RawMessage) error {
		for k, v := range update {
			fields[k] = v
		}
		if gid := snowflake(id); c.guilds[gid].unavailable {
			c.guilds[gid].unavailable = false
			c.dirty[key{store.CacheStatus, gid, gid}] = true
		}
		return nil
	})
}

// editBase changes the stored guild object (not its channels, roles or
// threads) of a cached guild.
func (c *Memory) editBase(gid uint64, pos Pos, edit func(fields map[string]json.RawMessage) error) error {
	g := c.guilds[gid]
	if g == nil {
		return nil // not cached yet; its GUILD_CREATE brings it
	}
	fields := map[string]json.RawMessage{}
	if g.base.data != nil {
		if err := json.Unmarshal(g.base.data, &fields); err != nil {
			return err
		}
	}
	if err := edit(fields); err != nil {
		return err
	}
	base, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	g.base = object{pos: pos, writer: c.writer, data: base}
	g.touch(pos)
	c.dirty[key{store.CacheGuild, gid, gid}] = true
	return nil
}

// eventGuild reads guild_id from an event.
func eventGuild(data json.RawMessage) (uint64, error) {
	var d struct {
		GuildID string `json:"guild_id"`
	}
	if err := json.Unmarshal(data, &d); err != nil {
		return 0, err
	}
	return snowflake(d.GuildID), nil
}

// replaceField sets a guild field to the event's field of the same name
// (GUILD_EMOJIS_UPDATE and the like carry the whole new list).
func (c *Memory) replaceField(data json.RawMessage, pos Pos, field string) error {
	var d map[string]json.RawMessage
	if err := json.Unmarshal(data, &d); err != nil {
		return err
	}
	gid, err := eventGuild(data)
	if err != nil {
		return err
	}
	v, ok := d[field]
	if !ok {
		return fmt.Errorf("no %s", field)
	}
	return c.editBase(gid, pos, func(fields map[string]json.RawMessage) error {
		fields[field] = append(json.RawMessage(nil), v...)
		return nil
	})
}

// listItem adds, replaces or (remove) deletes the event's object in a list
// field of the guild, matched by idField.
func (c *Memory) listItem(data json.RawMessage, pos Pos, field, idField string, remove bool) error {
	gid, err := eventGuild(data)
	if err != nil {
		return err
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(data, &obj); err != nil {
		return err
	}
	id := string(obj[idField])
	if id == "" {
		return fmt.Errorf("no %s", idField)
	}
	return c.editBase(gid, pos, func(fields map[string]json.RawMessage) error {
		var list []json.RawMessage
		if raw, ok := fields[field]; ok && string(raw) != "null" {
			if err := json.Unmarshal(raw, &list); err != nil {
				return fmt.Errorf("%s: %w", field, err)
			}
		}
		out := list[:0]
		found := false
		for _, it := range list {
			var o map[string]json.RawMessage
			if json.Unmarshal(it, &o) == nil && string(o[idField]) == id {
				found = true
				if remove {
					continue
				}
				it = append(json.RawMessage(nil), data...)
			}
			out = append(out, it)
		}
		if !found && !remove {
			out = append(out, append(json.RawMessage(nil), data...))
		}
		if out == nil {
			out = []json.RawMessage{}
		}
		b, err := json.Marshal(out)
		fields[field] = b
		return err
	})
}

// memberCount adjusts member_count, if the guild has one.
func (c *Memory) memberCount(data json.RawMessage, pos Pos, delta int64) error {
	gid, err := eventGuild(data)
	if err != nil {
		return err
	}
	return c.editBase(gid, pos, func(fields map[string]json.RawMessage) error {
		raw, ok := fields["member_count"]
		if !ok {
			return nil
		}
		n, err := strconv.ParseInt(string(raw), 10, 64)
		if err != nil {
			return fmt.Errorf("member_count: %w", err)
		}
		fields["member_count"] = json.RawMessage(strconv.FormatInt(max(n+delta, 0), 10))
		return nil
	})
}

// pins sets last_pin_timestamp on the channel or thread.
func (c *Memory) pins(data json.RawMessage, pos Pos) error {
	var d struct {
		GuildID   string          `json:"guild_id"`
		ChannelID string          `json:"channel_id"`
		Last      json.RawMessage `json:"last_pin_timestamp"`
	}
	if err := json.Unmarshal(data, &d); err != nil {
		return err
	}
	gid, id := snowflake(d.GuildID), snowflake(d.ChannelID)
	g := c.guilds[gid]
	if g == nil {
		return nil // a DM channel, or a guild not cached yet
	}
	last := d.Last
	if last == nil {
		last = json.RawMessage("null")
	}
	for _, kind := range []string{store.CacheChannel, store.CacheThread} {
		o, ok := g.objects(kind)[id]
		if !ok {
			continue
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(o.data, &fields); err != nil {
			return err
		}
		fields["last_pin_timestamp"] = append(json.RawMessage(nil), last...)
		b, err := json.Marshal(fields)
		if err != nil {
			return err
		}
		o.data, o.pos, o.writer = b, pos, c.writer
		g.objects(kind)[id] = o
		c.dirty[key{kind, gid, id}] = true
	}
	g.touch(pos)
	return nil
}

func (c *Memory) threadListSync(data json.RawMessage, pos Pos) error {
	var d struct {
		GuildID    string            `json:"guild_id"`
		ChannelIDs []string          `json:"channel_ids"`
		Threads    []json.RawMessage `json:"threads"`
	}
	if err := json.Unmarshal(data, &d); err != nil {
		return err
	}
	gid := snowflake(d.GuildID)
	g := c.guilds[gid]
	if g == nil {
		return nil
	}
	g.touch(pos)
	// Without channel_ids the sync covers the whole guild.
	parents := map[uint64]bool{}
	for _, p := range d.ChannelIDs {
		parents[snowflake(p)] = true
	}
	for tid, t := range g.threads {
		if len(parents) == 0 || parents[t.parent] {
			c.remove(store.CacheThread, gid, tid, pos)
		}
	}
	for _, t := range d.Threads {
		if err := c.setIn(store.CacheThread, gid, t, pos); err != nil {
			return err
		}
	}
	return nil
}

// set stores a channel or thread that carries its guild_id.
func (c *Memory) set(kind string, data json.RawMessage, pos Pos) error {
	var d struct {
		GuildID string `json:"guild_id"`
	}
	if err := json.Unmarshal(data, &d); err != nil {
		return err
	}
	if d.GuildID == "" {
		return nil // a DM channel
	}
	return c.setIn(kind, snowflake(d.GuildID), data, pos)
}

func (c *Memory) setIn(kind string, gid uint64, data json.RawMessage, pos Pos) error {
	g := c.guilds[gid]
	if g == nil {
		return nil
	}
	var d struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(data, &d); err != nil {
		return err
	}
	if d.ID == "" {
		return fmt.Errorf("%s without an id", kind)
	}
	// Events are sub-slices of their whole payload: keep only the object.
	o := object{pos: pos, writer: c.writer, data: append(json.RawMessage(nil), data...)}
	if kind == store.CacheThread {
		o.parent = parentOf(data)
	}
	id := snowflake(d.ID)
	g.objects(kind)[id] = o
	g.touch(pos)
	c.dirty[key{kind, gid, id}] = true
	return nil
}

func (c *Memory) remove(kind string, gid, id uint64, pos Pos) {
	g := c.guilds[gid]
	if g == nil {
		return
	}
	g.touch(pos)
	if _, ok := g.objects(kind)[id]; ok {
		delete(g.objects(kind), id)
		c.dirty[key{kind, gid, id}] = true
	}
}

func (c *Memory) deleteGuild(id uint64) {
	if _, ok := c.guilds[id]; ok {
		delete(c.guilds, id)
		c.dirtyGuilds[id] = true
	}
}

// Flush saves the changes made since the last flush.
func (c *Memory) Flush(ctx context.Context) error {
	if c.st == nil {
		return nil
	}
	c.mu.Lock()
	var rows []store.CacheRow
	guilds, objs, selfDirty := c.dirtyGuilds, c.dirty, c.dirtySelf
	self := c.self
	c.dirtyGuilds, c.dirty, c.dirtySelf = map[uint64]bool{}, map[key]bool{}, false
	for gid := range guilds {
		rows = append(rows, store.CacheRow{Kind: store.CacheGuild, GuildID: gid, ID: gid, Writer: c.writer})
		g := c.guilds[gid]
		if g == nil {
			continue
		}
		rows = append(rows, row(store.CacheGuild, gid, gid, g.base))
		if g.unavailable {
			rows = append(rows, g.status(gid, c.writer))
		}
		for _, kind := range []string{store.CacheChannel, store.CacheRole, store.CacheThread} {
			for id, o := range g.objects(kind) {
				rows = append(rows, row(kind, gid, id, o))
			}
		}
	}
	for k := range objs {
		if guilds[k.guild] {
			continue // rewritten whole above
		}
		r := store.CacheRow{Kind: k.kind, GuildID: k.guild, ID: k.id, Writer: c.writer}
		if g := c.guilds[k.guild]; g != nil {
			r.Epoch, r.Seq = g.last.Epoch, g.last.Seq // a delete happened by then
			if k.kind == store.CacheGuild {
				r = row(k.kind, k.guild, k.id, g.base)
			} else if k.kind == store.CacheStatus {
				if g.unavailable {
					r = g.status(k.guild, c.writer)
				}
			} else if o, ok := g.objects(k.kind)[k.id]; ok {
				r = row(k.kind, k.guild, k.id, o)
			}
		} else if k.kind == store.CacheGuild || k.kind == store.CacheStatus {
			continue // the guild's rows are gone with it
		}
		rows = append(rows, r)
	}
	for i := range rows {
		rows[i].Writer = c.writerFor(rows[i].GuildID)
	}
	c.mu.Unlock()

	err := c.st.SaveCache(ctx, rows)
	if err == nil && selfDirty {
		err = c.st.SaveValue(ctx, keySelf, self)
	}
	if err != nil {
		// Mark it all again for the next flush.
		c.mu.Lock()
		for gid := range guilds {
			c.dirtyGuilds[gid] = true
		}
		for k := range objs {
			c.dirty[k] = true
		}
		c.dirtySelf = c.dirtySelf || selfDirty
		c.mu.Unlock()
	}
	return err
}

// status is the guild's outage row.
func (g *guild) status(gid uint64, writer int64) store.CacheRow {
	return store.CacheRow{Kind: store.CacheStatus, GuildID: gid, ID: gid, Writer: writer,
		Epoch: g.last.Epoch, Seq: g.last.Seq, Data: []byte(`{"unavailable":true}`)}
}

// SetShardWriter makes the rows of shard shard's guilds (of count) carry
// writer: the epoch of this process's lease on the shard.
func (c *Memory) SetShardWriter(shard, count int, writer int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.shardWriters == nil {
		c.shardWriters = map[[2]int]int64{}
	}
	c.shardWriters[[2]int{count, shard}] = writer
}

// DropShardWriter forgets shard shard's (of count) writer but keeps its
// guilds: a split's successors in this process own them now.
func (c *Memory) DropShardWriter(shard, count int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.shardWriters, [2]int{count, shard})
}

// writerFor is the writer epoch of guild gid's rows: that of the shard
// holding it, of the highest count if two do (a split's successor took
// over from the old shard). Called with c.mu held.
func (c *Memory) writerFor(gid uint64) int64 {
	best, w := 0, c.writer
	for k, v := range c.shardWriters {
		if k[0] > best && int((gid>>22)%uint64(k[0])) == k[1] {
			best, w = k[0], v
		}
	}
	return w
}

// guildLoader is a Sink that loads some guilds only (RedisSink).
type guildLoader interface {
	LoadGuilds(ctx context.Context, keep func(uint64) bool) ([]store.CacheRow, error)
}

// LoadShard replaces what the cache holds for shard shard (of count) with
// the saved state: a process that takes a shard over loads its guilds.
func (c *Memory) LoadShard(ctx context.Context, shard, count int) error {
	if c.st == nil || c.off {
		return nil
	}
	keep := func(id uint64) bool { return int((id>>22)%uint64(count)) == shard }
	var rows []store.CacheRow
	var err error
	if gl, ok := c.st.(guildLoader); ok {
		rows, err = gl.LoadGuilds(ctx, keep)
	} else {
		rows, err = c.st.LoadCache(ctx)
	}
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.forgetLocked(keep)
	for _, r := range rows {
		if !keep(r.GuildID) {
			continue
		}
		g := c.guilds[r.GuildID]
		if g == nil {
			g = newGuild()
			c.guilds[r.GuildID] = g
		}
		g.add(r)
	}
	for id, g := range c.guilds {
		if keep(id) && g.base.data == nil {
			delete(c.guilds, id)
		}
	}
	return nil
}

// ShardGuilds returns how many guilds of shard shard (of count) the
// cache holds.
func (c *Memory) ShardGuilds(shard, count int) int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	n := 0
	for id := range c.guilds {
		if int((id>>22)%uint64(count)) == shard {
			n++
		}
	}
	return n
}

// ForgetShard drops shard shard's guilds (of count) from memory, saved or
// not: the shard moved to another process. Flush first to keep changes.
func (c *Memory) ForgetShard(shard, count int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.forgetLocked(func(id uint64) bool { return int((id>>22)%uint64(count)) == shard })
	delete(c.shardWriters, [2]int{count, shard})
}

func (c *Memory) forgetLocked(match func(uint64) bool) {
	for id := range c.guilds {
		if match(id) {
			delete(c.guilds, id)
			delete(c.dirtyGuilds, id)
		}
	}
	for k := range c.dirty {
		if match(k.guild) {
			delete(c.dirty, k)
		}
	}
}

func row(kind string, gid, id uint64, o object) store.CacheRow {
	return store.CacheRow{Kind: kind, GuildID: gid, ID: id, Writer: o.writer, Epoch: o.pos.Epoch, Seq: o.pos.Seq, Data: o.data}
}

func (g *guild) export(id uint64) Guild {
	out := Guild{ID: strconv.FormatUint(id, 10), Unavailable: g.unavailable, AsOf: g.last,
		Guild:    Entry{g.base.pos, g.base.data},
		Channels: entries(g.channels), Roles: entries(g.roles), Threads: entries(g.threads)}
	if g.voices != nil {
		voices := entries(g.voices)
		out.VoiceStates = &voices
	}
	return out
}

func entries(m map[uint64]object) []Entry {
	out := make([]Entry, 0, len(m))
	for _, o := range m {
		out = append(out, Entry{o.pos, o.data})
	}
	return out
}

// Guild implements Cache.
func (c *Memory) Guild(_ context.Context, id uint64) (Guild, bool, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	g := c.guilds[id]
	if g == nil {
		return Guild{}, false, nil
	}
	return g.export(id), true, nil
}

// GuildIDs implements Cache.
func (c *Memory) GuildIDs(_ context.Context, keep func(id uint64) bool) ([]uint64, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var ids []uint64
	for id := range c.guilds {
		if keep == nil || keep(id) {
			ids = append(ids, id)
		}
	}
	return ids, nil
}

// Self implements Cache.
func (c *Memory) Self(context.Context) (json.RawMessage, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.self, nil
}
