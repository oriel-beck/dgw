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
			if err := l.Wait(context.Background(), shard); err != nil {
				t.Error(err)
			}
			mu.Lock()
			got[shard] = time.Since(start)
			mu.Unlock()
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
	if err := l.Wait(ctx, 0); err == nil {
		t.Error("Wait must fail on a cancelled context")
	}
}
