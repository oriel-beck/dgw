package cluster

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/internal/testutil"
)

func clusterStore(t *testing.T) *store.Postgres {
	t.Helper()
	return testutil.NewPostgresDB(t).Open(t).(*store.Postgres)
}

func TestLease(t *testing.T) {
	ctx := context.Background()
	st := clusterStore(t)
	a := NewLease(st, "shard:1:1:0", "a", 600*time.Millisecond, nil)
	b := NewLease(st, "shard:1:1:0", "b", 600*time.Millisecond, nil)
	if ok, err := a.Acquire(ctx); !ok || err != nil || !a.Valid() || a.Epoch() == 0 {
		t.Fatalf("a: %v %v", ok, err)
	}
	if ok, err := b.Acquire(ctx); ok || err != nil {
		t.Fatalf("b took a held lease: %v %v", ok, err)
	}
	// Not renewed: it runs out here before it does in the database.
	time.Sleep(560 * time.Millisecond)
	if a.Valid() {
		t.Fatal("valid past ttl minus the margin")
	}
	time.Sleep(100 * time.Millisecond)
	if ok, _ := b.Acquire(ctx); !ok {
		t.Fatal("b could not take the expired lease")
	}
	if ok, err := a.Acquire(ctx); ok || !errors.Is(err, ErrLost) || !a.Lost() {
		t.Fatalf("a after the takeover: %v %v", ok, err)
	}
	if err := a.WaitValid(ctx); !errors.Is(err, ErrLost) {
		t.Fatalf("WaitValid: %v", err)
	}
	_ = b.Release(ctx)
	if ok, _ := a.Acquire(ctx); !ok {
		t.Fatal("a could not take the released lease")
	}
}

// The standby takes over when the active process stops (at once: it
// releases the lease) or dies (once the lease expires).
func TestRunActive(t *testing.T) {
	st := clusterStore(t)
	var active atomic.Value
	run := func(name string) (context.CancelFunc, chan error) {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- RunActive(ctx, ActiveConfig{Store: st, Name: "control", Holder: name,
				TTL: 900 * time.Millisecond, Renew: 300 * time.Millisecond, Retry: 50 * time.Millisecond},
				func(ctx context.Context) error {
					active.Store(name)
					<-ctx.Done()
					return nil
				})
		}()
		return cancel, done
	}
	waitActive := func(name string, within time.Duration) {
		t.Helper()
		deadline := time.Now().Add(within)
		for time.Now().Before(deadline) {
			if v, _ := active.Load().(string); v == name {
				return
			}
			time.Sleep(10 * time.Millisecond)
		}
		t.Fatalf("%s not active within %v (active: %v)", name, within, active.Load())
	}
	stopA, doneA := run("a")
	waitActive("a", 5*time.Second)
	_, doneB := run("b")
	time.Sleep(500 * time.Millisecond)
	if active.Load() != "a" {
		t.Fatal("b became active while a held the lease")
	}
	start := time.Now()
	stopA()
	if err := <-doneA; err != nil {
		t.Fatal(err)
	}
	waitActive("b", 2*time.Second)
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Fatalf("takeover after a clean stop took %v", d)
	}
	select {
	case err := <-doneB:
		t.Fatalf("b returned %v", err)
	default:
	}

	// An active process that stops renewing (dead): the standby waits
	// for the lease to expire.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	l := NewLease(st, "rest", "dead", 600*time.Millisecond, nil)
	if ok, _ := l.Acquire(ctx); !ok {
		t.Fatal("lease")
	}
	took := make(chan time.Duration, 1)
	start = time.Now()
	go func() {
		_ = RunActive(ctx, ActiveConfig{Store: st, Name: "rest", Holder: "standby", Retry: 50 * time.Millisecond},
			func(ctx context.Context) error {
				took <- time.Since(start)
				<-ctx.Done()
				return nil
			})
	}()
	select {
	case d := <-took:
		if d < 500*time.Millisecond {
			t.Fatalf("took over a live lease after %v", d)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no takeover")
	}
}
