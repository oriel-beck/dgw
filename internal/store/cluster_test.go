package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/internal/testutil"
)

func openCluster(t *testing.T) *store.Postgres {
	t.Helper()
	return testutil.NewPostgresDB(t).Open(t).(*store.Postgres)
}

func TestLeases(t *testing.T) {
	ctx := context.Background()
	st := openCluster(t)
	a, ok, err := st.AcquireLease(ctx, "shard:1:2:0", "w1", 300*time.Millisecond, []byte("x"))
	if err != nil || !ok || !a.Valid || a.Left <= 0 || a.Left > 300*time.Millisecond {
		t.Fatalf("first: %+v %v %v", a, ok, err)
	}
	if _, ok, _ := st.AcquireLease(ctx, "shard:1:2:0", "w2", time.Second, nil); ok {
		t.Fatal("a held lease was taken")
	}
	renewed, ok, _ := st.AcquireLease(ctx, "shard:1:2:0", "w1", 300*time.Millisecond, nil)
	if !ok || renewed.Epoch != a.Epoch {
		t.Fatalf("renewal: %+v %v (epoch was %d)", renewed, ok, a.Epoch)
	}
	time.Sleep(400 * time.Millisecond)
	ls, _ := st.Leases(ctx, "shard:1:")
	if len(ls) != 1 || ls[0].Valid || ls[0].Holder != "w1" {
		t.Fatalf("expired lease: %+v", ls)
	}
	b, ok, _ := st.AcquireLease(ctx, "shard:1:2:0", "w2", time.Second, nil)
	if !ok || b.Epoch <= a.Epoch {
		t.Fatalf("after expiry: %+v %v", b, ok)
	}
	if _, ok, _ := st.AcquireLease(ctx, "shard:1:2:0", "w1", time.Second, nil); ok {
		t.Fatal("the old holder renewed a lease taken over")
	}
	// Release: the next holder need not wait.
	if err := st.ReleaseLease(ctx, "shard:1:2:0", "w1"); err != nil { // not w1's: no effect
		t.Fatal(err)
	}
	if _, ok, _ := st.AcquireLease(ctx, "shard:1:2:0", "w3", time.Second, nil); ok {
		t.Fatal("released by a non-holder")
	}
	_ = st.ReleaseLease(ctx, "shard:1:2:0", "w2")
	c, ok, _ := st.AcquireLease(ctx, "shard:1:2:0", "w3", time.Second, nil)
	if !ok || c.Epoch <= b.Epoch {
		t.Fatalf("after release: %+v %v", c, ok)
	}
	if ls, _ := st.Leases(ctx, "control"); len(ls) != 0 {
		t.Fatalf("prefix: %+v", ls)
	}
}

func TestWorkersAndAssignments(t *testing.T) {
	ctx := context.Background()
	st := openCluster(t)
	if err := st.SaveWorker(ctx, "w1", 8, []byte(`{"a":1}`)); err != nil {
		t.Fatal(err)
	}
	_ = st.SaveWorker(ctx, "w2", 4, nil)
	time.Sleep(50 * time.Millisecond)
	_ = st.SaveWorker(ctx, "w2", 5, nil)
	ws, err := st.Workers(ctx)
	if err != nil || len(ws) != 2 || ws[0].ID != "w1" || ws[0].Capacity != 8 || string(ws[0].Info) != `{"a":1}` ||
		ws[1].Capacity != 5 || ws[0].Age < 50*time.Millisecond || ws[1].Age >= ws[0].Age {
		t.Fatalf("workers: %+v %v", ws, err)
	}
	_ = st.DeleteWorker(ctx, "w1")
	if ws, _ := st.Workers(ctx); len(ws) != 1 {
		t.Fatalf("after delete: %+v", ws)
	}

	_ = st.SaveAssignments(ctx, 7, map[store.ShardKey]string{{0, 2}: "w1", {1, 2}: "w2"})
	_ = st.SaveAssignments(ctx, 9, map[store.ShardKey]string{{0, 1}: "w2"})
	// Replaces app 7's; two counts while it doubles.
	_ = st.SaveAssignments(ctx, 7, map[store.ShardKey]string{{1, 2}: "w1", {0, 4}: "w3", {2, 4}: "w3"})
	as, err := st.Assignments(ctx)
	want := []store.Assignment{{App: 7, Count: 2, Shard: 1, Worker: "w1"}, {App: 7, Count: 4, Shard: 0, Worker: "w3"},
		{App: 7, Count: 4, Shard: 2, Worker: "w3"}, {App: 9, Count: 1, Shard: 0, Worker: "w2"}}
	if err != nil || len(as) != 4 || as[0] != want[0] || as[1] != want[1] || as[2] != want[2] || as[3] != want[3] {
		t.Fatalf("assignments: %+v %v", as, err)
	}
	_ = st.DeleteAssignments(ctx, 9)
	if as, _ := st.Assignments(ctx); len(as) != 3 {
		t.Fatalf("after delete: %+v", as)
	}

	// Deleting an application removes its assignments and shard leases.
	_, _, _ = st.AcquireLease(ctx, store.ShardLease(7, 4, 3), "w3", time.Minute, nil)
	_, _, _ = st.AcquireLease(ctx, store.ShardLease(70, 1, 0), "w3", time.Minute, nil)
	if err := st.DeleteApp(ctx, 7); err != nil {
		t.Fatal(err)
	}
	as, _ = st.Assignments(ctx)
	ls, _ := st.Leases(ctx, "shard:")
	if len(as) != 0 || len(ls) != 1 || ls[0].Name != "shard:70:1:0" {
		t.Fatalf("after DeleteApp: %+v %+v", as, ls)
	}
}
