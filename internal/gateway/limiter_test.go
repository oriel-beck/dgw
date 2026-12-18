package gateway

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestIdentifyLimiter(t *testing.T) {
	const interval = 100 * time.Millisecond
	l := NewIdentifyLimiter(2, interval)
	start := time.Now()
	var mu sync.Mutex
	got := map[int]time.Duration{}
	var wg sync.WaitGroup
	for shard := 0; shard < 6; shard++ {
		wg.Add(1)
		go func(shard int) {
			defer wg.Done()
			// Stagger so the order within a bucket is shard order.
			time.Sleep(time.Duration(shard) * 5 * time.Millisecond)
			done, err := l.Wait(context.Background(), shard)
			if err != nil {
				t.Error(err)
				return
			}
			mu.Lock()
			got[shard] = time.Since(start)
			mu.Unlock()
			done()
		}(shard)
	}
	wg.Wait()
	// Buckets 0 (shards 0,2,4) and 1 (1,3,5) each allow one per interval.
	for shard, d := range got {
		want := time.Duration(shard/2) * interval
		if d < want || d > want+80*time.Millisecond {
			t.Errorf("shard %d logged in after %v, want about %v", shard, d, want)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := l.Wait(ctx, 0); err == nil {
		t.Error("Wait must fail on a cancelled context")
	}
}

// The interval counts from when the identify was sent: a slow connection
// holds its bucket, and the next login waits a full interval after it.
func TestIdentifyLimiterCountsFromSend(t *testing.T) {
	const interval = 100 * time.Millisecond
	l := NewIdentifyLimiter(1, interval)
	done, err := l.Wait(context.Background(), 0)
	if err != nil {
		t.Fatal(err)
	}
	next := make(chan time.Time, 1)
	go func() {
		d, err := l.Wait(context.Background(), 1)
		if err != nil {
			t.Error(err)
		}
		next <- time.Now()
		d()
	}()
	time.Sleep(3 * interval) // the first connection is slow to open
	sent := time.Now()
	done()
	done() // a second call is harmless
	if gap := (<-next).Sub(sent); gap < interval {
		t.Fatalf("next login %v after the identify, want at least %v", gap, interval)
	}

	// Another bucket is not held up.
	l2 := NewIdentifyLimiter(2, interval)
	if _, err := l2.Wait(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := l2.Wait(ctx, 1); err != nil {
		t.Fatalf("bucket 1 blocked by bucket 0: %v", err)
	}
	// A cancelled waiter gives the bucket back.
	ctx2, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel2()
	if _, err := l2.Wait(ctx2, 2); err == nil {
		t.Fatal("bucket 0 is held; Wait must time out")
	}
}

// A login of the previous run holds every bucket for one interval.
func TestIdentifyLimiterHold(t *testing.T) {
	const interval = 100 * time.Millisecond
	l := NewIdentifyLimiter(4, interval)
	last := time.Now().Add(-40 * time.Millisecond)
	l.HoldUntil(last)
	l.HoldUntil(time.Time{}) // no saved login: no change
	for shard := range 4 {
		done, err := l.Wait(context.Background(), shard)
		if err != nil {
			t.Fatal(err)
		}
		if since := time.Since(last); since < interval {
			t.Fatalf("shard %d logged in %v after the previous run's login", shard, since)
		}
		done()
	}
}
