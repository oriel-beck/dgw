package broker

import (
	"context"
	"testing"
	"time"
)

// A pool opens one publisher per 50 consecutive shards, wraps around at
// 16, and opens each only when one of its shards asks.
func TestPoolGroups(t *testing.T) {
	p := NewPool(PublisherConfig{URL: "amqp://guest:guest@127.0.0.1:1/", MinBackoff: time.Hour})
	if n := p.Connections(); n != 1 {
		t.Fatalf("%d connections at the start, want 1 (shard 0's)", n)
	}
	if p.For(0) != p.For(PoolGroup-1) {
		t.Fatal("shards 0 and 49 must share a publisher")
	}
	if p.For(PoolGroup) == p.For(0) {
		t.Fatal("shard 50 must have its own publisher")
	}
	if p.For(PoolGroup*PoolMax) != p.For(0) || p.For(PoolGroup*PoolMax+PoolGroup) != p.For(PoolGroup) {
		t.Fatal("groups must wrap around at PoolMax")
	}
	if n := p.Connections(); n != 2 {
		t.Fatalf("%d connections, want 2", n)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
	// One opened after Close is closed at once.
	if err := p.For(5*PoolGroup).Publish(context.Background(), Message{}); err != ErrClosed {
		t.Fatalf("publishing after Close: %v", err)
	}
}
