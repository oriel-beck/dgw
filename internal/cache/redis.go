package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/valkey-io/valkey-go"

	"github.com/oriel-beck/dgw/internal/store"
)

// Redis layout. It is internal to dgw (clients read the guild state over
// HTTP), like the store's tables. Every key of one application starts
// with dgw:{<app>}:1: so they share a Redis Cluster slot (the braces are a
// hash tag) and a script can touch several of them. The 1 is the layout
// version.
//
//	g:<guild>  hash: w = the highest writer epoch that wrote the guild,
//	           l = "<epoch> <seq>" of the last event applied to it,
//	           g = the guild, u = {"unavailable":true} during an outage,
//	           c:<id> / r:<id> / t:<id> = channels, roles, threads;
//	           values are "<writer> <epoch> <seq> <json>"
//	guilds     set of the guild IDs that have a g field
//	f:<count>:<shard>  string: the lowest writer epoch allowed to write
//	           the guilds of shard <shard> of <count>, raised by the
//	           process that takes the shard over (Fence)
//	v:<name>   string: a small value (v:cache.self = the bot user)
const redisVersion = "1"

// RedisPrefix is the start of every key of application app.
func RedisPrefix(app uint64) string {
	return "dgw:{" + strconv.FormatUint(app, 10) + "}:" + redisVersion + ":"
}

// saveGuild applies one guild's rows atomically. A writer below the
// guild's w or below its shard's fence is refused whole (it lost its
// shards to a newer process); for the same writer an object never moves
// back in position. Returns the number of rows applied, or -1 when
// refused.
//
// KEYS[1] = the guild hash, KEYS[2] = the guild set, KEYS[3...] = the
// fences of the guild's shard, one per shard count the process runs (two
// while the count doubles).
// ARGV[1] = writer, ARGV[2] = guild ID, then five per row:
// op (set|del|drop), field, epoch, seq, value.
var saveGuild = valkey.NewLuaScript(`
local w = tonumber(ARGV[1])
for i = 3, #KEYS do
  if w < tonumber(redis.call('GET', KEYS[i]) or '0') then return -1 end
end
local hw = tonumber(redis.call('HGET', KEYS[1], 'w') or '0')
if w < hw then return -1 end
if w > hw then redis.call('HSET', KEYS[1], 'w', ARGV[1]) end
local function before(e1, s1, e2, s2) return e1 < e2 or (e1 == e2 and s1 < s2) end
local le, ls = 0, 0
local l = redis.call('HGET', KEYS[1], 'l')
if l then
  local _, _, e, s = string.find(l, '^(%d+) (%d+)$')
  le, ls = tonumber(e), tonumber(s)
end
local n = 0
for i = 3, #ARGV, 5 do
  local op, f, e, s = ARGV[i], ARGV[i+1], tonumber(ARGV[i+2]), tonumber(ARGV[i+3])
  if op == 'drop' then
    redis.call('DEL', KEYS[1])
    redis.call('HSET', KEYS[1], 'w', ARGV[1])
    redis.call('SREM', KEYS[2], ARGV[2])
    le, ls = 0, 0
    n = n + 1
  else
    local skip = false
    if w == hw then
      local old = redis.call('HGET', KEYS[1], f)
      if old then
        local _, _, ow, oe, os = string.find(old, '^(%d+) (%d+) (%d+) ')
        if tonumber(ow) == w and before(e, s, tonumber(oe), tonumber(os)) then skip = true end
      end
    end
    if not skip then
      if op == 'set' then
        redis.call('HSET', KEYS[1], f, ARGV[i+4])
        if f == 'g' then redis.call('SADD', KEYS[2], ARGV[2]) end
      else
        redis.call('HDEL', KEYS[1], f)
        if f == 'g' then redis.call('SREM', KEYS[2], ARGV[2]) end
      end
      n = n + 1
    end
    if before(le, ls, e, s) then le, ls = e, s end
  end
end
if le > 0 or ls > 0 then redis.call('HSET', KEYS[1], 'l', le .. ' ' .. ls) end
return n
`)

// RedisSink saves a Memory cache to Redis/Valkey, shared by the processes
// of a cluster. It is a Sink.
type RedisSink struct {
	rdb    valkey.Client
	prefix string
	log    *slog.Logger
	counts atomic.Pointer[[]int] // the shard counts, for the fences (none: none set)
}

// SetShardCount sets the bot's shard count, which picks the fence each
// guild's writes are checked against. Before it is set, only the guilds'
// own writer epochs are checked.
func (r *RedisSink) SetShardCount(count int) { r.SetShardCounts(count) }

// SetShardCounts sets the shard counts the process runs shards of: while
// the count doubles, shards of N and 2N. A write is checked against the
// guild's fence under each.
func (r *RedisSink) SetShardCounts(counts ...int) {
	var cs []int
	for _, c := range counts {
		if c > 0 {
			cs = append(cs, c)
		}
	}
	r.counts.Store(&cs)
}

// fenceKeys returns the keys of guild gid's fences.
func (r *RedisSink) fenceKeys(gid uint64, counts []int) []string {
	if len(counts) == 0 {
		return []string{r.prefix + "f:0:0"} // never set
	}
	out := make([]string, len(counts))
	for i, count := range counts {
		shard := (gid >> 22) % uint64(count)
		out[i] = r.prefix + "f:" + strconv.Itoa(count) + ":" + strconv.FormatUint(shard, 10)
	}
	return out
}

// raiseFence sets a fence to ARGV[1] unless it is higher already.
var raiseFence = valkey.NewLuaScript(`
local cur = tonumber(redis.call('GET', KEYS[1]) or '0')
if tonumber(ARGV[1]) > cur then redis.call('SET', KEYS[1], ARGV[1]) end
return 0
`)

// Fence refuses, from now on, writes to the guilds of shard shardID (of
// count) from writer epochs below writer. The process that takes a shard
// over calls it before it starts the shard, so the process that held the
// shard before, if it still runs, can no longer change those guilds.
func (r *RedisSink) Fence(ctx context.Context, shardID, count int, writer int64) error {
	key := r.prefix + "f:" + strconv.Itoa(count) + ":" + strconv.Itoa(shardID)
	if err := raiseFence.Exec(ctx, r.rdb, []string{key}, []string{strconv.FormatInt(writer, 10)}).Error(); err != nil {
		return fmt.Errorf("redis: fence shard %d: %w", shardID, err)
	}
	return nil
}

// NewRedisSink returns a sink for application app.
func NewRedisSink(rdb valkey.Client, app uint64, log *slog.Logger) *RedisSink {
	if log == nil {
		log = slog.Default()
	}
	return &RedisSink{rdb: rdb, prefix: RedisPrefix(app), log: log}
}

func (r *RedisSink) guildKey(id uint64) string {
	return r.prefix + "g:" + strconv.FormatUint(id, 10)
}

func (r *RedisSink) setKey() string { return r.prefix + "guilds" }

var kindField = map[string]string{store.CacheChannel: "c:", store.CacheRole: "r:", store.CacheThread: "t:"}

func field(row store.CacheRow) string {
	switch row.Kind {
	case store.CacheGuild:
		return "g"
	case store.CacheStatus:
		return "u"
	}
	return kindField[row.Kind] + strconv.FormatUint(row.ID, 10)
}

// SaveCache implements Sink: one script call per guild, sent as one
// pipeline. Rows a newer writer refuses are dropped, as the store does.
func (r *RedisSink) SaveCache(ctx context.Context, rows []store.CacheRow) error {
	if len(rows) == 0 {
		return nil
	}
	type batch struct {
		gid    uint64
		writer int64
		args   []string
	}
	var order []*batch
	by := map[uint64]*batch{}
	for _, row := range rows {
		b := by[row.GuildID]
		if b == nil || b.writer != row.Writer {
			b = &batch{gid: row.GuildID, writer: row.Writer,
				args: []string{strconv.FormatInt(row.Writer, 10), strconv.FormatUint(row.GuildID, 10)}}
			by[row.GuildID] = b
			order = append(order, b)
		}
		op, value := "set", ""
		switch {
		case row.Data == nil && row.Kind == store.CacheGuild:
			op = "drop"
		case row.Data == nil:
			op = "del"
		default:
			value = fmt.Sprintf("%d %d %d %s", row.Writer, row.Epoch, row.Seq, row.Data)
		}
		b.args = append(b.args, op, field(row),
			strconv.FormatInt(row.Epoch, 10), strconv.FormatInt(row.Seq, 10), value)
	}
	var counts []int
	if p := r.counts.Load(); p != nil {
		counts = *p
	}
	calls := make([]valkey.LuaExec, len(order))
	for i, b := range order {
		keys := append([]string{r.guildKey(b.gid), r.setKey()}, r.fenceKeys(b.gid, counts)...)
		calls[i] = valkey.LuaExec{Keys: keys, Args: b.args}
	}
	for i, res := range saveGuild.ExecMulti(ctx, r.rdb, calls...) {
		n, err := res.AsInt64()
		if err != nil {
			return fmt.Errorf("redis: save cache: %w", err)
		}
		if n < 0 {
			r.log.Warn("guild cache write refused: a process with a newer writer epoch owns the guild",
				"guild", order[i].gid, "writer", order[i].writer)
		}
	}
	return nil
}

// LoadCache implements Sink.
func (r *RedisSink) LoadCache(ctx context.Context) ([]store.CacheRow, error) {
	return r.LoadGuilds(ctx, nil)
}

// GuildIDs returns the saved guild IDs keep accepts (nil: all), sorted.
func (r *RedisSink) GuildIDs(ctx context.Context, keep func(uint64) bool) ([]uint64, error) {
	members, err := r.rdb.Do(ctx, r.rdb.B().Smembers().Key(r.setKey()).Build()).AsStrSlice()
	if err != nil {
		return nil, fmt.Errorf("redis: guild ids: %w", err)
	}
	ids := make([]uint64, 0, len(members))
	for _, m := range members {
		id, err := strconv.ParseUint(m, 10, 64)
		if err != nil {
			continue
		}
		if keep == nil || keep(id) {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}

// LoadGuilds returns the rows of the saved guilds keep accepts (nil: all).
func (r *RedisSink) LoadGuilds(ctx context.Context, keep func(uint64) bool) ([]store.CacheRow, error) {
	ids, err := r.GuildIDs(ctx, keep)
	if err != nil {
		return nil, err
	}
	var rows []store.CacheRow
	const chunk = 500
	for len(ids) > 0 {
		n := min(chunk, len(ids))
		part := ids[:n]
		ids = ids[n:]
		cmds := make(valkey.Commands, n)
		for i, id := range part {
			cmds[i] = r.rdb.B().Hgetall().Key(r.guildKey(id)).Build()
		}
		for i, res := range r.rdb.DoMulti(ctx, cmds...) {
			h, err := res.AsStrMap()
			if err != nil {
				return nil, fmt.Errorf("redis: load cache: %w", err)
			}
			got, _, err := decodeGuild(part[i], h)
			if err != nil {
				return nil, err
			}
			rows = append(rows, got...)
		}
	}
	return rows, nil
}

// decodeGuild reads one guild hash into rows and its last position.
func decodeGuild(gid uint64, h map[string]string) ([]store.CacheRow, Pos, error) {
	var rows []store.CacheRow
	var last Pos
	if l, ok := h["l"]; ok {
		e, s, _ := strings.Cut(l, " ")
		last.Epoch, _ = strconv.ParseInt(e, 10, 64)
		last.Seq, _ = strconv.ParseInt(s, 10, 64)
	}
	for f, v := range h {
		row := store.CacheRow{GuildID: gid}
		switch {
		case f == "g":
			row.Kind, row.ID = store.CacheGuild, gid
		case f == "u":
			row.Kind, row.ID = store.CacheStatus, gid
		case len(f) > 2 && f[1] == ':':
			for kind, p := range kindField {
				if f[:2] == p {
					row.Kind = kind
				}
			}
			id, err := strconv.ParseUint(f[2:], 10, 64)
			if row.Kind == "" || err != nil {
				continue
			}
			row.ID = id
		default:
			continue // w, l
		}
		parts := strings.SplitN(v, " ", 4)
		if len(parts) != 4 {
			return nil, last, fmt.Errorf("redis: guild %d field %s: bad value", gid, f)
		}
		row.Writer, _ = strconv.ParseInt(parts[0], 10, 64)
		row.Epoch, _ = strconv.ParseInt(parts[1], 10, 64)
		row.Seq, _ = strconv.ParseInt(parts[2], 10, 64)
		row.Data = json.RawMessage(parts[3])
		rows = append(rows, row)
	}
	return rows, last, nil
}

// Guild reads one saved guild.
func (r *RedisSink) Guild(ctx context.Context, id uint64) (Guild, bool, error) {
	h, err := r.rdb.Do(ctx, r.rdb.B().Hgetall().Key(r.guildKey(id)).Build()).AsStrMap()
	if err != nil {
		return Guild{}, false, fmt.Errorf("redis: guild: %w", err)
	}
	if _, ok := h["g"]; !ok {
		return Guild{}, false, nil
	}
	rows, last, err := decodeGuild(id, h)
	if err != nil {
		return Guild{}, false, err
	}
	g := newGuild()
	for _, row := range rows {
		g.add(row)
	}
	g.touch(last)
	return g.export(id), true, nil
}

// LoadValue implements Sink.
func (r *RedisSink) LoadValue(ctx context.Context, key string) ([]byte, bool, error) {
	b, err := r.rdb.Do(ctx, r.rdb.B().Get().Key(r.prefix+"v:"+key).Build()).AsBytes()
	if valkey.IsValkeyNil(err) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("redis: load %s: %w", key, err)
	}
	return b, true, nil
}

// SaveValue implements Sink.
func (r *RedisSink) SaveValue(ctx context.Context, key string, data []byte) error {
	if err := r.rdb.Do(ctx, r.rdb.B().Set().Key(r.prefix+"v:"+key).Value(valkey.BinaryString(data)).Build()).Error(); err != nil {
		return fmt.Errorf("redis: save %s: %w", key, err)
	}
	return nil
}

// Redis is the cluster Cache: the shards' events are applied in memory, as
// with Memory, and saved to Redis by Flush; reads come from Redis, so any
// process can serve any guild, and a process that takes over a shard finds
// its guilds there. A change is visible to readers after the next Flush.
type Redis struct {
	*Memory
	sink *RedisSink
}

// NewRedis returns an empty Redis cache for application app, writing as
// writer epoch writer.
func NewRedis(rdb valkey.Client, app uint64, writer int64, log *slog.Logger) *Redis {
	s := NewRedisSink(rdb, app, log)
	return &Redis{Memory: NewMemory(s, writer, log), sink: s}
}

// SetShardCount: see RedisSink.SetShardCount.
func (c *Redis) SetShardCount(count int) { c.sink.SetShardCount(count) }

// SetShardCounts: see RedisSink.SetShardCounts.
func (c *Redis) SetShardCounts(counts ...int) { c.sink.SetShardCounts(counts...) }

// Fence: see RedisSink.Fence.
func (c *Redis) Fence(ctx context.Context, shardID, count int, writer int64) error {
	return c.sink.Fence(ctx, shardID, count, writer)
}

// Guild implements Cache, from Redis.
func (c *Redis) Guild(ctx context.Context, id uint64) (Guild, bool, error) {
	return c.sink.Guild(ctx, id)
}

// GuildIDs implements Cache, from Redis.
func (c *Redis) GuildIDs(ctx context.Context, keep func(uint64) bool) ([]uint64, error) {
	return c.sink.GuildIDs(ctx, keep)
}

// Self implements Cache, from Redis.
func (c *Redis) Self(ctx context.Context) (json.RawMessage, error) {
	b, _, err := c.sink.LoadValue(ctx, keySelf)
	return b, err
}

var _ Cache = (*Redis)(nil)

// OpenRedis connects to the Redis or Valkey server at url (REDIS_URL:
// redis://[user:password@]host:port[/db], rediss:// for TLS; more
// addresses with ?addr=host:port, which also finds a Redis Cluster).
func OpenRedis(url string) (valkey.Client, error) {
	opt, err := valkey.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("REDIS_URL: %w", err)
	}
	// dgw reads nothing twice in a row; client-side caching would only
	// need RESP3 tracking on the server.
	opt.DisableCache = true
	c, err := valkey.NewClient(opt)
	if err != nil {
		return nil, fmt.Errorf("connect to Redis: %w", err)
	}
	return c, nil
}
