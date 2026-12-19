package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/oriel-beck/dgw/internal/cluster"
	"github.com/oriel-beck/dgw/internal/discord"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/store"
)

// clusterResharder doubles a bot's shard count in a cluster, as resharder
// does in standalone mode: when a shard passes RESHARD_AT servers (unless
// AUTO_RESHARD=false or SHARDS is set), and to finish a doubling a control
// failover interrupted. Each shard of N is split on the worker running it
// (cluster.TypeSplit); control then assigns its successors there.
type clusterResharder struct {
	cc       *clusterControl
	fleet    *remoteFleet
	store    store.Store
	log      *slog.Logger
	auto     bool
	warnAt   int
	disabled string
	// slots bounds the splits in flight.
	slots int
	limit func(ctx context.Context) (discord.SessionStartLimit, error)
	// announce publishes shards.changed; saved saves BotInfo after the
	// layout changed.
	announce func(ctx context.Context, c ShardsChanged)
	saved    func(ctx context.Context) error

	mu       sync.Mutex
	stopped  error
	lastWarn time.Time
	failures int
	retryAt  time.Time
}

func (r *clusterResharder) loop(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if why := r.check(ctx); why != "" {
			r.double(ctx, why)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// check saves the shard info and returns why the count should double now,
// or "".
func (r *clusterResharder) check(ctx context.Context) string {
	lowest, highest := r.fleet.counts()
	if lowest == 0 {
		return ""
	}
	shards := r.fleet.last()
	info := ShardInfo{Count: lowest, Doubling: lowest != highest, Guilds: map[string]int{}, Warn: r.warnAt,
		Auto: r.auto, Disabled: r.disabled, Updated: time.Now()}
	busiest, most := store.ShardKey{}, 0
	for _, k := range r.fleet.keys() {
		n := 0
		if s, ok := shards[k.Shard]; ok && s.Count == k.Count {
			n = s.Guilds
		}
		info.Guilds[strconv.Itoa(k.Shard)+"/"+strconv.Itoa(k.Count)] = n
		if n > most {
			busiest, most = k, n
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped != nil {
		info.Stopped = r.stopped.Error()
	}
	if b, err := json.Marshal(info); err == nil {
		if err := r.store.SaveValue(ctx, KeyShardInfo, b); err != nil && ctx.Err() == nil {
			r.log.Warn("saving the shard info failed", "err", err)
		}
	}
	if r.stopped != nil || time.Now().Before(r.retryAt) {
		return ""
	}
	var why string
	switch {
	case lowest != highest:
		why = fmt.Sprintf("finishing the doubling from %d to %d shards", lowest, highest)
	case r.requested(ctx, lowest) != "":
		why = r.requested(ctx, lowest)
	case most > r.warnAt && r.auto && r.disabled == "":
		why = fmt.Sprintf("shard %d/%d holds %d servers, more than %d (RESHARD_AT)", busiest.Shard, busiest.Count, most, r.warnAt)
	case most > r.warnAt:
		if time.Since(r.lastWarn) >= warnEvery {
			r.lastWarn = time.Now()
			hint := "AUTO_RESHARD=false: run 'dgw shards double', send a reshard request, or set AUTO_RESHARD=true"
			if r.disabled != "" {
				hint = r.disabled
			}
			r.log.Warn("a shard is filling up: Discord allows 2,500 servers per shard", "shard", busiest.Shard,
				"count", busiest.Count, "servers", most, "warn_at", r.warnAt, "hint", hint)
		}
		return ""
	default:
		return ""
	}
	if r.disabled != "" {
		if time.Since(r.lastWarn) >= warnEvery {
			r.lastWarn = time.Now()
			r.log.Warn("not doubling the shard count", "why", why, "reason", r.disabled)
		}
		return ""
	}
	return why
}

// double splits every shard of the lowest count, at most slots at a time.
// A shard that fails is tried again at a later check; a count Discord
// refuses stops doubling until control restarts.
func (r *clusterResharder) double(ctx context.Context, why string) {
	// Wait for intent handovers in flight; new ones are refused meanwhile.
	r.fleet.reshape.Lock()
	defer r.fleet.reshape.Unlock()
	r.fleet.setDoubling(true)
	defer r.fleet.setDoubling(false)
	lowest, highest := r.fleet.counts()
	var olds []store.ShardKey
	for _, k := range r.fleet.keys() {
		if k.Count == lowest {
			olds = append(olds, k)
		}
	}
	if lowest == highest {
		l, err := r.limit(ctx)
		if err != nil {
			r.postpone(fmt.Errorf("reading the login budget: %w", err))
			return
		}
		cost := 2 * len(olds)
		reserve := max(2*lowest, int(math.Ceil(reserveShare*float64(l.Total))))
		if l.Remaining-cost < reserve {
			r.postpone(fmt.Errorf("%d logins left, %d needed, %d kept in reserve; waiting for the reset in %s",
				l.Remaining, cost, reserve, (time.Duration(l.ResetAfter) * time.Millisecond).Round(time.Second)))
			return
		}
	}
	r.log.Info("doubling the shard count", "why", why, "from", lowest, "to", 2*lowest, "splits", len(olds),
		"logins", 2*len(olds))
	r.announce(ctx, ShardsChanged{Phase: "doubling", From: lowest, To: 2 * lowest})
	if err := r.saved(ctx); err != nil {
		r.log.Warn("saving the bot info failed", "err", err)
	}
	start := time.Now()
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	sem := make(chan struct{}, max(r.slots, 1))
	for _, old := range olds {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
		}
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if err := r.split(ctx, old); err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("shard %d/%d: %w", old.Shard, old.Count, err))
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if ctx.Err() != nil {
		return
	}
	if err := errors.Join(errs...); err != nil {
		var ce *session.CloseError
		if errors.As(err, &ce) && (ce.Code == 4010 || ce.Code == 4011) {
			r.mu.Lock()
			r.stopped = fmt.Errorf("Discord refused %d shards (close code %d); restart dgw control once the count is fixed", 2*lowest, ce.Code)
			r.mu.Unlock()
			r.log.Error("doubling stopped: Discord refused the new shard count", "count", 2*lowest, "err", err)
			r.announce(ctx, ShardsChanged{Phase: "stopped", From: lowest, To: 2 * lowest, Reason: r.stopped.Error()})
			return
		}
		r.postpone(err)
		return
	}
	if err := r.saved(ctx); err != nil {
		r.log.Warn("saving the bot info failed", "err", err)
	}
	r.mu.Lock()
	r.failures = 0
	r.mu.Unlock()
	r.log.Info("shard count doubled", "count", 2*lowest, "took", time.Since(start).Round(time.Millisecond))
	r.announce(ctx, ShardsChanged{Phase: "doubled", From: lowest, To: 2 * lowest})
}

// requested returns why a requested doubling from count should run, or "".
func (r *clusterResharder) requested(ctx context.Context, count int) string {
	if by, ok := doubleRequested(ctx, r.store, count); ok {
		return requestedWhy(by, count)
	}
	return ""
}

func (r *clusterResharder) postpone(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	wait := time.Minute << min(r.failures, 6)
	r.failures++
	r.retryAt = time.Now().Add(wait)
	r.log.Warn("shard doubling postponed", "err", err, "retry_in", wait)
}

// split has the worker running shard old split it, then assigns the
// successors there. The saved sessions decide whether it happened: the
// worker saves both successors in the switch, so a reply lost to a
// connection drop still counts.
func (r *clusterResharder) split(ctx context.Context, old store.ShardKey) error {
	worker := ""
	as, err := r.cc.cl.Assignments(ctx)
	if err != nil {
		return err
	}
	for _, a := range as {
		if a.App == r.fleet.app && a.Shard == old.Shard && a.Count == old.Count {
			worker = a.Worker
		}
	}
	if worker == "" {
		return errors.New("not assigned to a worker yet")
	}
	cctx, cancel := context.WithTimeout(ctx, splitTimeout+30*time.Second)
	err = r.cc.bus.Call(cctx, worker, cluster.TypeSplit,
		cluster.ShardRequest{App: r.fleet.app, Shard: old.Shard, Count: old.Count}, nil)
	cancel()
	if err != nil {
		var ce *session.CloseError
		if errors.As(err, &ce) || !r.splitSaved(ctx, old) {
			return err
		}
		r.log.Info("the split's reply was lost, but it happened", "shard", old.Shard, "count", old.Count, "err", err)
	}
	for {
		err := r.cc.splitAssigned(ctx, r.fleet, old, worker)
		if err == nil || ctx.Err() != nil {
			return err
		}
		// The worker keeps the successors running unassigned for a while
		// (splitWindow).
		r.log.Warn("assigning a split's successors failed; retrying", "shard", old.Shard, "err", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}

// splitSaved reports whether both successors of old are saved.
func (r *clusterResharder) splitSaved(ctx context.Context, old store.ShardKey) bool {
	states, err := r.store.LoadShards(ctx)
	if err != nil {
		return false
	}
	n := 0
	for _, s := range states {
		if s.ShardCount == 2*old.Count && (s.ShardID == old.Shard || s.ShardID == old.Shard+old.Count) {
			n++
		}
	}
	return n == 2
}
