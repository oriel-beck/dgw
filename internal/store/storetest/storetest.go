// Package storetest is a conformance suite every Store must pass.
package storetest

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/store"
)

// Run runs the suite. open returns an empty store.
func Run(t *testing.T, open func(t *testing.T) store.Store) {
	t.Run("shards", func(t *testing.T) { testShards(t, open(t)) })
	t.Run("epochs", func(t *testing.T) { testEpochs(t, open(t)) })
	t.Run("services", func(t *testing.T) { testServices(t, open(t)) })
	t.Run("values", func(t *testing.T) { testValues(t, open(t)) })
	t.Run("cache", func(t *testing.T) { testCache(t, open(t)) })
	t.Run("cache writers", func(t *testing.T) { testCacheWriters(t, open(t)) })
}

func testShards(t *testing.T, s store.Store) {
	ctx := context.Background()
	if got, err := s.LoadShards(ctx); err != nil || len(got) != 0 {
		t.Fatalf("empty store: %v %v", got, err)
	}
	a := store.ShardState{ShardID: 0, ShardCount: 2, SessionID: "s0", ResumeURL: "wss://r", Seq: 10, Intents: 1<<63 | 513, Epoch: 5}
	b := store.ShardState{ShardID: 1, ShardCount: 2, SessionID: "s1", ResumeURL: "wss://r", Seq: 3, Intents: 1, Epoch: 6}
	before := time.Now().Add(-time.Second)
	if err := s.SaveShards(ctx, []store.ShardState{a, b}); err != nil {
		t.Fatal(err)
	}
	a.Seq, a.SessionID = 20, "s0b"
	if err := s.SaveShards(ctx, []store.ShardState{a}); err != nil {
		t.Fatal(err)
	}
	got, err := s.LoadShards(ctx)
	if err != nil || len(got) != 2 {
		t.Fatalf("load: %v %v", got, err)
	}
	for i, want := range []store.ShardState{a, b} {
		g := got[i]
		if g.ShardID != want.ShardID || g.ShardCount != want.ShardCount || g.SessionID != want.SessionID ||
			g.ResumeURL != want.ResumeURL || g.Seq != want.Seq || g.Intents != want.Intents || g.Epoch != want.Epoch ||
			g.UpdatedAt.Before(before) {
			t.Errorf("shard %d: got %+v, want %+v", i, g, want)
		}
	}
	if err := s.DeleteShard(ctx, 0, 2); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.LoadShards(ctx); len(got) != 1 || got[0].ShardID != 1 {
		t.Fatalf("after delete: %+v", got)
	}
}

func testEpochs(t *testing.T, s store.Store) {
	ctx := context.Background()
	first, err := s.NextEpoch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if first < time.Now().Add(-time.Hour).UnixMilli() {
		t.Errorf("first epoch %d is below the current time in ms", first)
	}
	var mu sync.Mutex
	seen := map[int64]bool{first: true}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				e, err := s.NextEpoch(ctx)
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				if seen[e] || e <= first {
					t.Errorf("epoch %d repeated or not above %d", e, first)
				}
				seen[e] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
}

func testServices(t *testing.T, s store.Store) {
	ctx := context.Background()
	if got, err := s.LoadServices(ctx); err != nil || len(got) != 0 {
		t.Fatalf("empty store: %v %v", got, err)
	}
	for _, sv := range []struct{ name, data string }{{"mod", `{"a":1}`}, {"app", `{}`}, {"mod", `{"a":2}`}} {
		if err := s.SaveService(ctx, sv.name, []byte(sv.data)); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.LoadServices(ctx)
	if err != nil || len(got) != 2 || got[0].Name != "app" || got[1].Name != "mod" || string(got[1].Data) != `{"a":2}` ||
		time.Since(got[1].UpdatedAt) > time.Minute {
		t.Fatalf("load: %+v %v", got, err)
	}
	if err := s.DeleteService(ctx, "mod"); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteService(ctx, "missing"); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.LoadServices(ctx); len(got) != 1 || got[0].Name != "app" {
		t.Fatalf("after delete: %+v", got)
	}
}

func testValues(t *testing.T, s store.Store) {
	ctx := context.Background()
	if _, ok, err := s.LoadValue(ctx, "k"); ok || err != nil {
		t.Fatalf("missing value: %v %v", ok, err)
	}
	for _, v := range []string{"one", "two"} {
		if err := s.SaveValue(ctx, "k", []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	if got, ok, err := s.LoadValue(ctx, "k"); !ok || err != nil || string(got) != "two" {
		t.Fatalf("got %q %v %v", got, ok, err)
	}
}

func testCache(t *testing.T, s store.Store) {
	ctx := context.Background()
	defer s.Close()
	const big = uint64(1) << 62 // snowflakes fit in int64
	rows := []store.CacheRow{
		{Kind: store.CacheGuild, GuildID: 1, ID: 1, Epoch: 5, Seq: 1, Data: []byte(`{"id":"1"}`)},
		{Kind: store.CacheChannel, GuildID: 1, ID: 10, Epoch: 5, Seq: 2, Data: []byte(`{"id":"10"}`)},
		{Kind: store.CacheRole, GuildID: 1, ID: 11, Epoch: 5, Seq: 3, Data: []byte(`{"id":"11"}`)},
		{Kind: store.CacheGuild, GuildID: big, ID: big, Epoch: 5, Seq: 4, Data: []byte(`{}`)},
		{Kind: store.CacheThread, GuildID: big, ID: big + 1, Epoch: 5, Seq: 5, Data: []byte(`{}`)},
	}
	if err := s.SaveCache(ctx, rows); err != nil {
		t.Fatal(err)
	}
	// Update one, delete one, delete a whole guild.
	if err := s.SaveCache(ctx, []store.CacheRow{
		{Kind: store.CacheChannel, GuildID: 1, ID: 10, Epoch: 6, Seq: 1, Data: []byte(`{"id":"10","name":"x"}`)},
		{Kind: store.CacheRole, GuildID: 1, ID: 11},
		{Kind: store.CacheGuild, GuildID: big, ID: big},
	}); err != nil {
		t.Fatal(err)
	}
	got, err := s.LoadCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	byID := map[uint64]store.CacheRow{}
	for _, r := range got {
		byID[r.ID] = r
	}
	if len(got) != 2 {
		t.Fatalf("rows: %+v", got)
	}
	if c := byID[10]; c.Epoch != 6 || c.Seq != 1 || string(c.Data) != `{"id":"10","name":"x"}` || c.GuildID != 1 || c.Kind != store.CacheChannel {
		t.Fatalf("channel: %+v", c)
	}
	if g := byID[1]; g.Kind != store.CacheGuild || string(g.Data) != `{"id":"1"}` {
		t.Fatalf("guild: %+v", g)
	}
}

// A row of a higher writer epoch is never replaced or deleted by a lower
// one.
func testCacheWriters(t *testing.T, s store.Store) {
	ctx := context.Background()
	defer s.Close()
	put := func(writer int64, rows ...store.CacheRow) {
		t.Helper()
		for i := range rows {
			rows[i].Writer = writer
		}
		if err := s.SaveCache(ctx, rows); err != nil {
			t.Fatal(err)
		}
	}
	ch := func(name string) store.CacheRow {
		return store.CacheRow{Kind: store.CacheChannel, GuildID: 1, ID: 10, Epoch: 1, Seq: 1, Data: []byte(name)}
	}
	put(5, store.CacheRow{Kind: store.CacheGuild, GuildID: 1, ID: 1, Data: []byte(`{}`)}, ch(`"new"`))
	put(4, ch(`"stale"`))
	put(4, store.CacheRow{Kind: store.CacheChannel, GuildID: 1, ID: 10})
	put(4, store.CacheRow{Kind: store.CacheGuild, GuildID: 1, ID: 1})
	got, err := s.LoadCache(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("an older writer deleted rows: %+v", got)
	}
	for _, r := range got {
		if r.Writer != 5 || r.Kind == store.CacheChannel && string(r.Data) != `"new"` {
			t.Fatalf("row %+v", r)
		}
	}
	put(6, ch(`"newer"`))
	put(6, store.CacheRow{Kind: store.CacheGuild, GuildID: 1, ID: 1})
	if got, _ := s.LoadCache(ctx); len(got) != 0 {
		t.Fatalf("a newer writer could not delete: %+v", got)
	}
}
