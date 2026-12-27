package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/oriel-beck/dgw/internal/shard"
)

// errReshaping means the shard count is doubling; intent changes wait.
var errReshaping = errors.New("the shard count is doubling; intent changes wait until it is done")

// fleet is the set of running shards: what control, the saver, health
// checks and metrics see. While the shard count doubles it holds shards of
// both counts; their IDs stay unique (shard p of N, or p and p+N of 2N).
type fleet struct {
	mu     sync.Mutex
	shards map[int]*shard.Shard

	// slots bounds the handovers and splits in flight. Each one holds a
	// second session and buffers its events until the switch, and spends
	// logins that come at max_concurrency per interval: three rounds of
	// logins cover the 15-second burst wait, so logins never idle.
	slots chan struct{}
	// reshape is held shared by intent handovers and exclusively while the
	// shard count doubles, so the two never overlap.
	reshape sync.RWMutex
}

func newFleet(maxConcurrency int) *fleet {
	return &fleet{shards: map[int]*shard.Shard{}, slots: make(chan struct{}, 3*max(maxConcurrency, 1))}
}

// list returns the running shards in ID order.
func (f *fleet) list() []*shard.Shard {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*shard.Shard, 0, len(f.shards))
	for _, sh := range f.shards {
		out = append(out, sh)
	}
	slices.SortFunc(out, func(a, b *shard.Shard) int { return a.ID() - b.ID() })
	return out
}

func (f *fleet) add(sh *shard.Shard) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.shards[sh.ID()] = sh
}

// replace puts a split's successors in place of the old shard.
func (f *fleet) replace(old, lo, hi *shard.Shard) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.shards[old.ID()] == old {
		delete(f.shards, old.ID())
	}
	f.shards[lo.ID()] = lo
	f.shards[hi.ID()] = hi
}

// active reports whether sh is one of the running shards.
func (f *fleet) active(sh *shard.Shard) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.shards[sh.ID()] == sh
}

func (f *fleet) get(id int) (*shard.Shard, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	sh := f.shards[id]
	if sh == nil {
		return nil, fmt.Errorf("shard %d is not running", id)
	}
	return sh, nil
}

// slot waits for room for one more handover or split.
func (f *fleet) slot(ctx context.Context) (release func(), err error) {
	select {
	case f.slots <- struct{}{}:
		return func() { <-f.slots }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// ShardIntents implements control.Fleet.
func (f *fleet) ShardIntents() map[int]uint64 {
	out := map[int]uint64{}
	for _, sh := range f.list() {
		out[sh.ID()] = sh.Intents()
	}
	return out
}

// Handover implements control.Fleet.
func (f *fleet) Handover(ctx context.Context, id int, intents uint64) error {
	if !f.reshape.TryRLock() {
		return errReshaping
	}
	defer f.reshape.RUnlock()
	release, err := f.slot(ctx)
	if err != nil {
		return err
	}
	defer release()
	sh, err := f.get(id)
	if err != nil {
		return err
	}
	return sh.Handover(ctx, intents)
}

// ShardIDs implements control.Commander.
func (f *fleet) ShardIDs() []int {
	var ids []int
	for _, sh := range f.list() {
		ids = append(ids, sh.ID())
	}
	return ids
}

// GuildShard implements control.Commander.
func (f *fleet) GuildShard(guild uint64) int {
	for _, sh := range f.list() {
		if int((guild>>22)%uint64(sh.Count())) == sh.ID() {
			return sh.ID()
		}
	}
	return 0
}

// Send implements control.Commander.
func (f *fleet) Send(ctx context.Context, id, op int, d json.RawMessage) error {
	sh, err := f.get(id)
	if err != nil {
		return err
	}
	return sh.Send(ctx, op, d)
}

// latencies returns the heartbeat latency of each shard, by shard ID; 0 is
// not known.
func (f *fleet) latencies() []time.Duration {
	l := f.list()
	out := make([]time.Duration, len(l))
	for _, sh := range l {
		if sh.ID() < len(out) { // during a doubling, some may be missing
			out[sh.ID()] = sh.Latency()
		}
	}
	return out
}

// ready returns how many shards are connected, of how many.
func (f *fleet) ready() (int, int) {
	n, total := 0, 0
	for _, sh := range f.list() {
		total++
		if sh.Connected() {
			n++
		}
	}
	return n, total
}
