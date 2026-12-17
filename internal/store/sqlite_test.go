package store_test

import (
	"context"
	"path/filepath"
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
