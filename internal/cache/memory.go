// Package cache keeps the state of the bot's guilds: the guilds
// themselves, their channels, roles and active threads, each with the
// position of the event that last changed it. Instances that join late
// fetch it over HTTP; it is saved to the store in batches so a resumed
// session (which gets no GUILD_CREATE burst) still has it.
package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oriel-beck/dgw/internal/store"
)

// Pos is an event's position: the session's epoch and the event's
// sequence (the x-dgw-pos header).
type Pos struct{ Epoch, Seq int64 }

// Less reports whether p is before q.
func (p Pos) Less(q Pos) bool {
	return p.Epoch < q.Epoch || p.Epoch == q.Epoch && p.Seq < q.Seq
}

// String formats p like the x-dgw-pos header.
func (p Pos) String() string {
	return strconv.FormatInt(p.Epoch, 10) + "-" + strconv.FormatInt(p.Seq, 10)
}

// MarshalJSON writes p as its string.
func (p Pos) MarshalJSON() ([]byte, error) { return json.Marshal(p.String()) }

// ParsePos reads "epoch-seq".
func ParsePos(s string) (Pos, error) {
	e, q, ok := strings.Cut(s, "-")
	epoch, err1 := strconv.ParseInt(e, 10, 64)
	seq, err2 := strconv.ParseInt(q, 10, 64)
	if !ok || err1 != nil || err2 != nil {
		return Pos{}, fmt.Errorf("position %q: want epoch-seq", s)
	}
	return Pos{epoch, seq}, nil
}

// UnmarshalJSON reads p from its string.
func (p *Pos) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := ParsePos(s)
	*p = v
	return err
}

type object struct {
	pos    Pos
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

// Cache is the guild state. It is safe for concurrent use.
type Cache struct {
	st  store.Store
	log *slog.Logger
	// off keeps only the bot user and application (CACHE=off).
	off bool

	mu     sync.RWMutex
	guilds map[uint64]*guild
	self   json.RawMessage
	// Changes not saved yet: whole guilds to rewrite (or delete), single
	// objects, and the self value.
	dirtyGuilds map[uint64]bool
	dirty       map[key]bool
	dirtySelf   bool
}

// New returns an empty cache saving to st (nil: never saved).
func New(st store.Store, log *slog.Logger) *Cache {
	if log == nil {
		log = slog.Default()
	}
	return &Cache{st: st, log: log, guilds: map[uint64]*guild{},
		dirtyGuilds: map[uint64]bool{}, dirty: map[key]bool{}}
}

// NewSelfOnly returns a cache that keeps no guilds, only the bot user and
// application (CACHE=off). Saved guild rows are left alone.
func NewSelfOnly(st store.Store, log *slog.Logger) *Cache {
	c := New(st, log)
	c.off = true
	return c
}

// Guilds reports whether guilds are cached.
func (c *Cache) Guilds() bool { return !c.off }

// Load reads the saved state. Call it before the first Apply.
func (c *Cache) Load(ctx context.Context) error {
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
		o := object{pos: Pos{r.Epoch, r.Seq}, data: r.Data}
		g.touch(o.pos)
		if r.Kind == store.CacheGuild {
			g.base = o
			continue
		}
		if r.Kind == store.CacheThread {
			o.parent = parentOf(r.Data)
		}
		if m := g.objects(r.Kind); m != nil {
			m[r.ID] = o
		}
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
func (c *Cache) Ready(shardID, count int, data json.RawMessage) {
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
func (c *Cache) Apply(name string, data json.RawMessage, pos Pos) {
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
	}
	if err != nil {
		c.log.Warn("cache: event not applied", "event", name, "err", err)
	}
}

// guildParts are the GUILD_CREATE fields kept as their own rows, or not at
// all (members, presences and voice states are not cached).
var guildParts = []string{"channels", "roles", "threads", "members", "presences", "voice_states"}

func (c *Cache) guildCreate(data json.RawMessage, pos Pos) error {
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
			ob := object{pos: pos, data: o}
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
	g.base, g.last = object{pos: pos, data: base}, pos
	gid := snowflake(id)
	c.guilds[gid] = g
	c.dirtyGuilds[gid] = true
	return nil
}

func (c *Cache) guildUpdate(data json.RawMessage, pos Pos) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	var id string
	if err := json.Unmarshal(fields["id"], &id); err != nil {
		return fmt.Errorf("guild id: %w", err)
	}
	g := c.guilds[snowflake(id)]
	if g == nil {
		return nil // not cached yet; its GUILD_CREATE brings it
	}
	for _, f := range guildParts {
		delete(fields, f)
	}
	base, err := json.Marshal(fields)
	if err != nil {
		return err
	}
	g.base, g.unavailable = object{pos: pos, data: base}, false
	g.touch(pos)
	c.dirty[key{store.CacheGuild, snowflake(id), snowflake(id)}] = true
	return nil
}

func (c *Cache) threadListSync(data json.RawMessage, pos Pos) error {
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
func (c *Cache) set(kind string, data json.RawMessage, pos Pos) error {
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

func (c *Cache) setIn(kind string, gid uint64, data json.RawMessage, pos Pos) error {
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
	o := object{pos: pos, data: append(json.RawMessage(nil), data...)}
	if kind == store.CacheThread {
		o.parent = parentOf(data)
	}
	id := snowflake(d.ID)
	g.objects(kind)[id] = o
	g.touch(pos)
	c.dirty[key{kind, gid, id}] = true
	return nil
}

func (c *Cache) remove(kind string, gid, id uint64, pos Pos) {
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

func (c *Cache) deleteGuild(id uint64) {
	if _, ok := c.guilds[id]; ok {
		delete(c.guilds, id)
		c.dirtyGuilds[id] = true
	}
}

// Flush saves the changes made since the last flush.
func (c *Cache) Flush(ctx context.Context) error {
	if c.st == nil {
		return nil
	}
	c.mu.Lock()
	var rows []store.CacheRow
	guilds, objs, selfDirty := c.dirtyGuilds, c.dirty, c.dirtySelf
	self := c.self
	c.dirtyGuilds, c.dirty, c.dirtySelf = map[uint64]bool{}, map[key]bool{}, false
	for gid := range guilds {
		rows = append(rows, store.CacheRow{Kind: store.CacheGuild, GuildID: gid, ID: gid})
		g := c.guilds[gid]
		if g == nil {
			continue
		}
		rows = append(rows, row(store.CacheGuild, gid, gid, g.base))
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
		r := store.CacheRow{Kind: k.kind, GuildID: k.guild, ID: k.id}
		if g := c.guilds[k.guild]; g != nil {
			if k.kind == store.CacheGuild {
				r = row(k.kind, k.guild, k.id, g.base)
			} else if o, ok := g.objects(k.kind)[k.id]; ok {
				r = row(k.kind, k.guild, k.id, o)
			}
		} else if k.kind == store.CacheGuild {
			continue
		}
		rows = append(rows, r)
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

func row(kind string, gid, id uint64, o object) store.CacheRow {
	return store.CacheRow{Kind: kind, GuildID: gid, ID: id, Epoch: o.pos.Epoch, Seq: o.pos.Seq, Data: o.data}
}

// Run flushes every interval until ctx is done, then once more with a
// short timeout.
func (c *Cache) Run(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			if err := c.Flush(ctx); err != nil && ctx.Err() == nil {
				c.log.Error("cache: save failed; retrying", "err", err)
			}
		case <-ctx.Done():
			fctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			if err := c.Flush(fctx); err != nil {
				c.log.Error("cache: final save failed", "err", err)
			}
			cancel()
			return
		}
	}
}

// Entry is a cached object with the position of its last change.
type Entry struct {
	Pos  Pos             `json:"pos"`
	Data json.RawMessage `json:"data"`
}

// Guild is one guild as served over HTTP.
type Guild struct {
	ID          string `json:"id"`
	Unavailable bool   `json:"unavailable,omitempty"`
	// AsOf is the position of the last event applied to the guild: an
	// object missing here whose position is at most AsOf is gone.
	AsOf     Pos     `json:"asOf"`
	Guild    Entry   `json:"guild"`
	Channels []Entry `json:"channels"`
	Roles    []Entry `json:"roles"`
	Threads  []Entry `json:"threads"`
}

func (g *guild) export(id uint64) Guild {
	out := Guild{ID: strconv.FormatUint(id, 10), Unavailable: g.unavailable, AsOf: g.last,
		Guild:    Entry{g.base.pos, g.base.data},
		Channels: entries(g.channels), Roles: entries(g.roles), Threads: entries(g.threads)}
	return out
}

func entries(m map[uint64]object) []Entry {
	out := make([]Entry, 0, len(m))
	for _, o := range m {
		out = append(out, Entry{o.pos, o.data})
	}
	return out
}

// Guild returns one guild.
func (c *Cache) Guild(id uint64) (Guild, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	g := c.guilds[id]
	if g == nil {
		return Guild{}, false
	}
	return g.export(id), true
}

// GuildIDs returns the IDs of every cached guild that keep accepts.
func (c *Cache) GuildIDs(keep func(id uint64) bool) []uint64 {
	c.mu.RLock()
	defer c.mu.RUnlock()
	var ids []uint64
	for id := range c.guilds {
		if keep == nil || keep(id) {
			ids = append(ids, id)
		}
	}
	return ids
}

// Self returns {"user", "application"} from the last READY, or nil.
func (c *Cache) Self() json.RawMessage {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.self
}
