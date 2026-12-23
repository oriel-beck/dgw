package store_test

import (
	"context"
	"path/filepath"
	"sync"
	"testing"

	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/internal/store/storetest"
)

func TestSQLite(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store {
		s, err := store.OpenSQLite(filepath.Join(t.TempDir(), "sub", "dgw.db"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	})
}

// State and the epoch counter survive reopening the file.
func TestSQLiteReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dgw.db")
	ctx := context.Background()
	s, err := store.OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	e1, _ := s.NextEpoch(ctx)
	_ = s.SaveShards(ctx, []store.ShardState{{ShardID: 0, ShardCount: 1, SessionID: "x", Seq: 9}})
	s.Close()

	s, err = store.OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	e2, _ := s.NextEpoch(ctx)
	got, _ := s.LoadShards(ctx)
	if e2 != e1+1 || len(got) != 1 || got[0].Seq != 9 {
		t.Fatalf("epochs %d %d, shards %+v", e1, e2, got)
	}
}

// Saves of many applications at once are grouped; each is on disk when its
// call returns, and one application's saves keep their order.
func TestSQLiteConcurrentShardSaves(t *testing.T) {
	s, err := store.OpenSQLite(filepath.Join(t.TempDir(), "dgw.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()
	var wg sync.WaitGroup
	for app := uint64(1); app <= 50; app++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st := s.App(app)
			for seq := int64(1); seq <= 10; seq++ {
				if err := st.SaveShards(ctx, []store.ShardState{{ShardCount: 1, SessionID: "s", Seq: seq, Epoch: int64(app)}}); err != nil {
					t.Error(err)
					return
				}
				got, err := st.LoadShards(ctx)
				if err != nil || len(got) != 1 || got[0].Seq != seq || got[0].Epoch != int64(app) {
					t.Errorf("app %d seq %d: %+v %v", app, seq, got, err)
					return
				}
			}
		}()
	}
	wg.Wait()
	done, cancel := context.WithCancel(ctx)
	cancel()
	if err := s.App(1).SaveShards(done, []store.ShardState{{ShardCount: 1, SessionID: "late"}}); err == nil {
		t.Fatal("saved with a context that had ended")
	}
}
