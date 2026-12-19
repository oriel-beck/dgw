package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/oriel-beck/dgw/internal/cluster"
	"github.com/oriel-beck/dgw/internal/shard"
	"github.com/oriel-beck/dgw/internal/store"
)

// splitTimeout bounds one split on a worker: two logins within the bot's
// limits, the burst, and the switch.
const splitTimeout = 10 * time.Minute

// split replaces shard p of N (r) with shards p and p+N of 2N on this
// worker, without a gap (shard.Split): control calls it while it doubles
// the shard count. It returns once the successors publish and are saved;
// the old session closes after the comparison and its saved session is
// deleted then. If the successors fail first, the old shard carries on.
//
// The successors run under leases of their own. The guild cache keeps
// the old shard's guilds: after the switch their rows carry the
// successors' lease epochs, and the successors' fences are raised once
// the old shard's last rows are written.
func (w *worker) split(r cluster.ShardRequest) error {
	ctx, cancel := context.WithTimeout(w.runCtx, splitTimeout)
	defer cancel()
	oldK := shardKey{r.App, r.Count, r.Shard}
	loK := shardKey{r.App, 2 * r.Count, r.Shard}
	hiK := shardKey{r.App, 2 * r.Count, r.Shard + r.Count}
	log := w.log.With("app", r.App, "shard", r.Shard, "shard_count", r.Count)

	w.mu.Lock()
	old := w.shards[oldK]
	switch {
	case w.stopping:
		w.mu.Unlock()
		return errors.New("the worker is stopping")
	case old == nil || !old.visible():
		w.mu.Unlock()
		return fmt.Errorf("shard %d/%d of bot %d is not running on worker %s", r.Shard, r.Count, r.App, w.cfg.ID)
	case w.shards[loK] != nil || w.shards[hiK] != nil:
		w.mu.Unlock()
		return fmt.Errorf("shard %d/%d of bot %d is splitting already", r.Shard, r.Count, r.App)
	}
	b := old.bot
	b.running += 2
	w.splitting[loK], w.splitting[hiK] = time.Time{}, time.Time{}
	w.mu.Unlock()

	var leases []*cluster.Lease
	started := false
	defer func() {
		if started {
			return // the successors' run cleans up after them
		}
		w.mu.Lock()
		delete(w.splitting, loK)
		delete(w.splitting, hiK)
		w.releaseBotLocked(b)
		w.releaseBotLocked(b)
		w.mu.Unlock()
		for _, l := range leases {
			rctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = l.Release(rctx)
			cancel()
		}
	}()
	for _, k := range []shardKey{loK, hiK} {
		l := cluster.NewLease(w.cl, store.ShardLease(k.app, k.count, k.id), w.cfg.ID, w.cfg.LeaseTTL, nil)
		ok, err := l.Acquire(ctx)
		if err != nil {
			return fmt.Errorf("lease of shard %d/%d: %w", k.id, k.count, err)
		}
		if !ok {
			return fmt.Errorf("shard %d/%d is held by another worker", k.id, k.count)
		}
		leases = append(leases, l)
	}
	var info cluster.BotInfo
	raw, ok, err := b.st.LoadValue(ctx, cluster.KeyBotInfo)
	if err == nil && (!ok || json.Unmarshal(raw, &info) != nil) {
		err = errors.New("control has not set the bot up")
	}
	if err != nil {
		return err
	}

	loLog := w.log.With("app", r.App, "shard", loK.id, "shard_count", loK.count)
	hiLog := w.log.With("app", r.App, "shard", hiK.id, "shard_count", hiK.count)
	var sp *shard.Split
	for {
		sp, err = shard.NewSplit(old.sh, w.shardConfig(b, loK, leases[0], info, loLog),
			w.shardConfig(b, hiK, leases[1], info, hiLog))
		if err == nil {
			break
		}
		if !errors.Is(err, shard.ErrBusy) {
			return err
		}
		// An intent handover's comparison is still running.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	lo := &workerShard{key: loK, bot: b, lease: leases[0], sh: sp.Lo(), done: make(chan struct{}), successor: true}
	hi := &workerShard{key: hiK, bot: b, lease: leases[1], sh: sp.Hi(), done: make(chan struct{}), successor: true}
	w.mu.Lock()
	if w.stopping {
		w.mu.Unlock()
		return errors.New("the worker is stopping")
	}
	for _, x := range []*workerShard{lo, hi} {
		sctx, stop := context.WithCancel(w.runCtx)
		x.stop = stop
		w.shards[x.key] = x
		w.wg.Add(1)
		go w.run(x, sctx, w.log.With("app", r.App, "shard", x.key.id, "shard_count", x.key.count))
	}
	started = true
	w.mu.Unlock()
	log.Info("splitting the shard", "into", []int{loK.id, hiK.id}, "count", loK.count)

	err = sp.Switch(ctx, func(ctx context.Context, states []store.ShardState) error {
		if !old.lease.Valid() || !lo.lease.Valid() || !hi.lease.Valid() {
			return errors.New("a shard lease is not valid")
		}
		if err := b.st.SaveShards(ctx, states); err != nil {
			return err
		}
		w.mu.Lock()
		old.replaced, lo.successor, hi.successor = true, false, false
		w.mu.Unlock()
		return nil
	})
	if err != nil {
		log.Warn("split failed; the shard carries on", "err", err)
		return err
	}
	// The old shard's guilds are the successors' now: their rows carry
	// the successors' epochs; once the old shard's rows are written,
	// fence them.
	if b.memory != nil {
		b.memory.SetShardWriter(loK.id, loK.count, lo.lease.Epoch())
		b.memory.SetShardWriter(hiK.id, hiK.count, hi.lease.Epoch())
	}
	if b.redis != nil {
		w.mu.Lock()
		b.redis.SetShardCounts(w.countsLocked(r.App)...)
		w.mu.Unlock()
		if err := w.flush(ctx, b); err != nil {
			log.Warn("saving the guild cache after the split failed", "err", err)
		}
		for _, x := range []*workerShard{lo, hi} {
			if err := b.redis.Fence(ctx, x.key.id, x.key.count, x.lease.Epoch()); err != nil {
				log.Warn("raising the successor's cache fence failed", "shard", x.key.id, "err", err)
			}
		}
	}
	w.mu.Lock()
	now := time.Now()
	if _, ok := w.splitting[loK]; ok {
		w.splitting[loK] = now
	}
	if _, ok := w.splitting[hiK]; ok {
		w.splitting[hiK] = now
	}
	// The old count's shard is never started here again.
	w.failed[oldK] = now.Add(time.Hour)
	w.mu.Unlock()
	log.Info("shard split", "into", []int{loK.id, hiK.id}, "count", loK.count)
	return nil
}
