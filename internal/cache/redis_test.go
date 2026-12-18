package cache

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

// Done when: a writer whose lease expired cannot overwrite the cache. The
// newer process (writer epoch 9) has written the guild; the old one
// (writer epoch 3), which still thinks it owns the shard, changes and
// then deletes it. Neither change lands.
func TestRedisStaleWriterRefused(t *testing.T) {
	ctx := context.Background()
	rdb, app := redisClient(t)
	newer := NewRedis(rdb, app, 9, nil)
	newer.Apply("GUILD_CREATE", json.RawMessage(guildCreate), Pos{2, 1})
	flush(t, newer)

	older := NewRedis(rdb, app, 3, nil)
	older.Apply("GUILD_CREATE", json.RawMessage(guildCreate), Pos{1, 5})
	older.Apply("CHANNEL_UPDATE", json.RawMessage(`{"id":"10","guild_id":"4194304","name":"stale"}`), Pos{1, 6})
	flush(t, older)
	g, ok := guildOf(t, newer, 4194304)
	if !ok || !eq(names(t, g.Channels), []string{"10:general", "11:voice"}) || g.AsOf != (Pos{2, 1}) {
		t.Fatalf("an older writer changed the guild: %+v %v", g, ok)
	}
	older.Apply("GUILD_DELETE", json.RawMessage(`{"id":"4194304"}`), Pos{1, 7})
	flush(t, older)
	if _, ok := guildOf(t, newer, 4194304); !ok {
		t.Fatal("an older writer deleted the guild")
	}
	if ids, _ := newer.GuildIDs(ctx, nil); len(ids) != 1 {
		t.Fatalf("guild set %v", ids)
	}

	// The newer writer itself keeps writing.
	newer.Apply("CHANNEL_UPDATE", json.RawMessage(`{"id":"10","guild_id":"4194304","name":"chat"}`), Pos{2, 2})
	g, _ = guildOf(t, newer, 4194304)
	if !eq(names(t, g.Channels), []string{"10:chat", "11:voice"}) {
		t.Fatalf("channels %v", names(t, g.Channels))
	}
}

// The fence covers the guilds the new owner has not written yet: once
// shard 1 of 2 is fenced at writer epoch 9, the old process can neither
// change its guild nor add a new one on that shard. Shard 0 is not fenced.
func TestRedisFence(t *testing.T) {
	ctx := context.Background()
	rdb, app := redisClient(t)
	older := NewRedis(rdb, app, 3, nil)
	older.SetShardCount(2)
	older.Apply("GUILD_CREATE", json.RawMessage(guildCreate), Pos{1, 1}) // shard 1
	flush(t, older)

	reader := NewRedis(rdb, app, 9, nil)
	if err := reader.Fence(ctx, 1, 2, 9); err != nil {
		t.Fatal(err)
	}
	if err := reader.Fence(ctx, 1, 2, 4); err != nil { // never lowered
		t.Fatal(err)
	}
	older.Apply("CHANNEL_UPDATE", json.RawMessage(`{"id":"10","guild_id":"4194304","name":"stale"}`), Pos{1, 2})
	older.Apply("GUILD_CREATE", json.RawMessage(`{"id":"12582912","name":"new on shard 1"}`), Pos{1, 3})
	older.Apply("GUILD_CREATE", json.RawMessage(`{"id":"8388608","name":"shard 0"}`), Pos{1, 4})
	flush(t, older)
	g, _ := guildOf(t, reader, 4194304)
	if !eq(names(t, g.Channels), []string{"10:general", "11:voice"}) {
		t.Fatalf("fenced guild changed: %v", names(t, g.Channels))
	}
	if _, ok := guildOf(t, reader, 12582912); ok {
		t.Fatal("a fenced writer added a guild")
	}
	if _, ok := guildOf(t, reader, 8388608); !ok {
		t.Fatal("unfenced shard refused")
	}
}

// Done when (cache side): a process that takes a shard over serves its
// guilds from Redis and keeps applying events to them, with no
// GUILD_CREATE (it resumed the session, so no login).
func TestRedisShardMoves(t *testing.T) {
	ctx := context.Background()
	rdb, app := redisClient(t)
	a := NewRedis(rdb, app, 1, nil)
	a.Ready(0, 1, json.RawMessage(`{"user":{"id":"5"},"application":{"id":"6"},"guilds":[]}`))
	a.Apply("GUILD_CREATE", json.RawMessage(guildCreate), Pos{1, 1})
	a.Apply("GUILD_DELETE", json.RawMessage(`{"id":"4194304","unavailable":true}`), Pos{1, 2})
	flush(t, a)

	b := NewRedis(rdb, app, 2, nil)
	if err := b.Fence(ctx, 0, 1, 2); err != nil {
		t.Fatal(err)
	}
	b.SetShardCount(1)
	if err := b.Load(ctx); err != nil {
		t.Fatal(err)
	}
	g, ok := guildOf(t, b, 4194304)
	if !ok || !g.Unavailable || len(g.Channels) != 2 || g.AsOf != (Pos{1, 2}) {
		t.Fatalf("moved guild: %+v %v", g, ok)
	}
	if s := selfOf(t, b); !strings.Contains(string(s), `"5"`) {
		t.Fatalf("self %s", s)
	}
	b.Apply("GUILD_UPDATE", json.RawMessage(`{"id":"4194304","name":"back"}`), Pos{1, 3})
	b.Apply("CHANNEL_DELETE", json.RawMessage(`{"id":"11","guild_id":"4194304"}`), Pos{1, 4})
	g, _ = guildOf(t, b, 4194304)
	if g.Unavailable || !eq(names(t, g.Channels), []string{"10:general"}) || g.AsOf != (Pos{1, 4}) {
		t.Fatalf("after events: %+v", g)
	}
	// The old owner's late flush changes nothing.
	a.Apply("CHANNEL_CREATE", json.RawMessage(`{"id":"13","guild_id":"4194304","name":"late"}`), Pos{1, 3})
	flush(t, a)
	g, _ = guildOf(t, b, 4194304)
	if !eq(names(t, g.Channels), []string{"10:general"}) {
		t.Fatalf("old owner wrote: %v", names(t, g.Channels))
	}
}

// A server that has not loaded the script yet (a restart, a failover)
// still gets the writes.
func TestRedisScriptReloaded(t *testing.T) {
	ctx := context.Background()
	rdb, app := redisClient(t)
	c := NewRedis(rdb, app, 1, nil)
	c.Apply("GUILD_CREATE", json.RawMessage(guildCreate), Pos{1, 1})
	flush(t, c)
	if err := rdb.Do(ctx, rdb.B().ScriptFlush().Build()).Error(); err != nil {
		t.Fatal(err)
	}
	c.Apply("CHANNEL_UPDATE", json.RawMessage(`{"id":"10","guild_id":"4194304","name":"chat"}`), Pos{1, 2})
	g, _ := guildOf(t, c, 4194304)
	if !eq(names(t, g.Channels), []string{"10:chat", "11:voice"}) {
		t.Fatalf("channels %v", names(t, g.Channels))
	}
}

// In a cluster each shard's guilds are written with the epoch of the
// lease on that shard, not the process's: a shard moving to a process
// that started earlier (a lower process writer epoch) still wins over its
// old owner, whose lease epoch is lower.
func TestRedisShardWriters(t *testing.T) {
	ctx := context.Background()
	rdb, app := redisClient(t)
	// Shard 0 of 2: 8388608; shard 1: 4194304.
	a := NewRedis(rdb, app, 50, nil) // the newer process
	a.SetShardCount(2)
	a.SetShardWriter(0, 2, 100)
	a.SetShardWriter(1, 2, 101)
	a.Apply("GUILD_CREATE", json.RawMessage(`{"id":"8388608","channels":[{"id":"1","name":"a"}]}`), Pos{1, 1})
	a.Apply("GUILD_CREATE", json.RawMessage(guildCreate), Pos{1, 2})
	flush(t, a)

	b := NewRedis(rdb, app, 10, nil) // started earlier
	b.SetShardCount(2)
	if err := b.Fence(ctx, 0, 2, 200); err != nil {
		t.Fatal(err)
	}
	b.SetShardWriter(0, 2, 200)
	if err := b.LoadShard(ctx, 0, 2); err != nil {
		t.Fatal(err)
	}
	b.mu.RLock()
	_, has0 := b.guilds[8388608]
	_, has1 := b.guilds[4194304]
	b.mu.RUnlock()
	if !has0 || has1 {
		t.Fatalf("LoadShard loaded shard 0: %v, shard 1: %v", has0, has1)
	}
	b.Apply("CHANNEL_UPDATE", json.RawMessage(`{"id":"1","guild_id":"8388608","name":"b"}`), Pos{1, 3})
	flush(t, b)
	// a still writes both; only its shard 1 write lands.
	a.Apply("CHANNEL_UPDATE", json.RawMessage(`{"id":"1","guild_id":"8388608","name":"stale"}`), Pos{1, 3})
	a.Apply("CHANNEL_UPDATE", json.RawMessage(`{"id":"10","guild_id":"4194304","name":"mine"}`), Pos{1, 4})
	flush(t, a)
	g0, _ := guildOf(t, b, 8388608)
	g1, _ := guildOf(t, b, 4194304)
	if !eq(names(t, g0.Channels), []string{"1:b"}) || !eq(names(t, g1.Channels), []string{"10:mine", "11:voice"}) {
		t.Fatalf("shard 0 %v, shard 1 %v", names(t, g0.Channels), names(t, g1.Channels))
	}
	// a hands shard 0 over for good: it forgets those guilds.
	a.ForgetShard(0, 2)
	a.mu.RLock()
	_, still := a.guilds[8388608]
	a.mu.RUnlock()
	if still {
		t.Fatal("ForgetShard kept the guild")
	}
}
