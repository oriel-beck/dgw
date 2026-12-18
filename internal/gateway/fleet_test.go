package gateway

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/shard"
)

// At most three login rounds of handovers run at once.
func TestFleetBatchesHandovers(t *testing.T) {
	f := newFleet(2)
	var releases []func()
	for range 6 {
		r, err := f.slot(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		releases = append(releases, r)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := f.slot(ctx); err == nil {
		t.Fatal("a seventh handover started with max_concurrency 2")
	}
	releases[0]()
	if _, err := f.slot(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// While the shard count doubles, intent handovers wait, and each guild's
// commands go to the shard that gets its events, whichever count it has.
func TestFleetMixedCounts(t *testing.T) {
	f := newFleet(1)
	// Shard 0 of 2 split into 0 and 2 of 4; shard 1 of 2 not yet.
	for _, c := range [][2]int{{0, 4}, {1, 2}, {2, 4}} {
		f.add(shard.New(shard.Config{ID: c[0], Count: c[1]}))
	}
	if ids := f.ShardIDs(); !slices.Equal(ids, []int{0, 1, 2}) {
		t.Fatalf("ids %v", ids)
	}
	for g, want := range map[uint64]int{0: 0, 1: 1, 2: 2, 3: 1, 4: 0, 5: 1, 6: 2} {
		if got := f.GuildShard(g << 22); got != want {
			t.Errorf("guild %d: shard %d, want %d", g, got, want)
		}
	}
	f.reshape.Lock()
	if err := f.Handover(context.Background(), 1, 1); !errors.Is(err, errReshaping) {
		t.Fatalf("handover while doubling: %v", err)
	}
	f.reshape.Unlock()
	if err := f.Handover(context.Background(), 7, 1); err == nil {
		t.Fatal("handover of a shard that is not running")
	}
}
