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
