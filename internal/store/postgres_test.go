package store_test

import (
	"context"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/internal/store/storetest"
	"github.com/oriel-beck/dgw/internal/testutil"
)

func TestMain(m *testing.M) {
	code := m.Run()
	testutil.StopServices()
	os.Exit(code)
}

func TestPostgres(t *testing.T) {
	storetest.Run(t, func(t *testing.T) store.Store { return testutil.NewPostgresDB(t).Open(t) })
}

// State and the epoch sequence survive reconnecting; processes that start
// together migrate the schema once and share one epoch sequence.
func TestPostgresShared(t *testing.T) {
	db := testutil.NewPostgresDB(t)
	ctx := context.Background()
	stores := make([]store.Store, 4)
	var wg sync.WaitGroup
	for i := range stores {
		wg.Add(1)
		go func() {
			defer wg.Done()
			st, err := store.OpenPostgres(ctx, db.URL())
			if err != nil {
				t.Error(err)
				return
			}
			t.Cleanup(func() { st.Close() })
			stores[i] = st
		}()
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	a, b := stores[0], stores[1]
	e1, err := a.NextEpoch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	e2, _ := b.NextEpoch(ctx)
	if e2 <= e1 {
		t.Fatalf("epochs %d then %d from two processes", e1, e2)
	}
	if err := a.App(7).SaveShards(ctx, []store.ShardState{{ShardID: 0, ShardCount: 1, SessionID: "x", Seq: 9}}); err != nil {
		t.Fatal(err)
	}
	a.Close()
	c := db.Open(t)
	if sh, _ := c.App(7).LoadShards(ctx); len(sh) != 1 || sh[0].Seq != 9 {
		t.Fatalf("after reopening: %+v", sh)
	}
	if e3, _ := c.NextEpoch(ctx); e3 <= e2 {
		t.Fatalf("epoch %d after %d", e3, e2)
	}
}

func TestPostgresRefusesDowngrade(t *testing.T) {
	db := testutil.NewPostgresDB(t)
	ctx := context.Background()
	s := db.Open(t)
	s.Close()

	pool, err := pgxpool.New(ctx, db.URL())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE dgw_schema SET version = 999`); err != nil {
		pool.Close()
		t.Fatal(err)
	}
	pool.Close()

	_, err = store.OpenPostgres(ctx, db.URL())
	if err == nil || !strings.Contains(err.Error(), "downgrade not supported") {
		t.Fatalf("OpenPostgres on future schema: got %v, want downgrade error", err)
	}
}
