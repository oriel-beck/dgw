package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strconv"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/cache"
	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/discord"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/shard"
	"github.com/oriel-beck/dgw/internal/store"
)

// Growing the shard count (PLAN.md, "Growing the shard count").
const (
	// DefaultReshardWarn is the server count on one shard above which dgw
	// doubles the shard count (RESHARD_AT), or warns with
	// AUTO_RESHARD=false. Discord allows 2,500.
	DefaultReshardWarn = 1800
	// reserveShare is the share of the daily logins always kept, as for
	// intent changes.
	reserveShare = 0.2
	// warnEvery spaces repeated warnings.
	warnEvery = time.Hour
)

// Store keys.
const (
	// KeyDoubleRequest holds a DoubleRequest: "dgw shards double", or a
	// bot's reshard request.
	KeyDoubleRequest = "shards.double"
	// KeyShardInfo holds a ShardInfo, saved by the running dgw.
	KeyShardInfo = "shards.info"
)

// DoubleRequest asks the running dgw to double the shard count from From,
// whatever AUTO_RESHARD and RESHARD_AT say. It is ignored once the count
// is no longer From.
type DoubleRequest struct {
	From      int       `json:"from"`
	Requested time.Time `json:"requested"`
	// By is who asked: "operator" (dgw shards double) or "bot" (a reshard
	// request).
	By string `json:"by,omitempty"`
}

// ErrNoShardInfo: the running dgw has not reported its shards yet.
var ErrNoShardInfo = errors.New("dgw has not reported its shards yet; try again in a minute")

// ReshardRefusedError: the shard count cannot double now (SHARDS is set,
// or Discord refused the doubled count).
type ReshardRefusedError struct{ Reason string }

func (e *ReshardRefusedError) Error() string { return e.Reason }

// RequestDouble asks the running dgw to double the shard count (it starts
// at its next check, within RESHARD_CHECK). It returns the last shard
// report; when a doubling runs already, nothing is saved.
func RequestDouble(ctx context.Context, st store.Store, by string) (ShardInfo, error) {
	var info ShardInfo
	raw, ok, err := st.LoadValue(ctx, KeyShardInfo)
	if err != nil {
		return info, err
	}
	if !ok || json.Unmarshal(raw, &info) != nil || info.Count == 0 {
		return info, ErrNoShardInfo
	}
	switch {
	case info.Disabled != "":
		return info, &ReshardRefusedError{"doubling is off: " + info.Disabled}
	case info.Stopped != "":
		return info, &ReshardRefusedError{"doubling stopped: " + info.Stopped}
	case info.Doubling:
		return info, nil
	}
	b, _ := json.Marshal(DoubleRequest{From: info.Count, Requested: time.Now(), By: by})
	return info, st.SaveValue(ctx, KeyDoubleRequest, b)
}

// botReshard answers a bot's reshard request (control.Config.Reshard).
func botReshard(ctx context.Context, st store.Store) (control.ReshardResult, error) {
	info, err := RequestDouble(ctx, st, "bot")
	var refused *ReshardRefusedError
	if errors.As(err, &refused) {
		return control.ReshardResult{}, &control.ReshardRefused{Reason: refused.Reason}
	}
	if err != nil {
		return control.ReshardResult{}, err
	}
	return control.ReshardResult{From: info.Count, To: 2 * info.Count, Doubling: info.Doubling}, nil
}

// doubleRequested reports whether someone asked to double from count.
func doubleRequested(ctx context.Context, st store.Store, count int) (by string, ok bool) {
	b, ok, err := st.LoadValue(ctx, KeyDoubleRequest)
	if err != nil || !ok {
		return "", false
	}
	var req DoubleRequest
	if json.Unmarshal(b, &req) != nil || req.From != count {
		return "", false
	}
	if req.By == "" {
		req.By = "operator"
	}
	return req.By, true
}

// requestedWhy is the reason given for a requested doubling.
func requestedWhy(by string, count int) string {
	who := "an operator (dgw shards double)"
	if by == "bot" {
		who = "the bot (a reshard request)"
	}
	return fmt.Sprintf("%s asked to double from %d to %d shards", who, count, 2*count)
}

// ShardInfo is what the running dgw last reported about its shards.
type ShardInfo struct {
	// Count is the shard count; while it doubles, the count being left.
	Count    int  `json:"count"`
	Doubling bool `json:"doubling"`
	// Guilds is the server count per shard ("id/count").
	Guilds   map[string]int `json:"guilds"`
	Warn     int            `json:"warn"`
	Auto     bool           `json:"auto"`
	Disabled string         `json:"disabled,omitempty"`
	Stopped  string         `json:"stopped,omitempty"`
	Updated  time.Time      `json:"updated"`
}

// ShardsChanged is the data of a shards.changed announcement.
type ShardsChanged struct {
	// Phase is doubling (started or resumed after a restart), doubled
	// or stopped (Discord refused the new count; Reason says why).
	Phase  string `json:"phase"`
	From   int    `json:"from"`
	To     int    `json:"to"`
	Reason string `json:"reason,omitempty"`
}

// announceShards publishes shards.changed on the bot's status exchange.
func announceShards(ctx context.Context, pub *broker.Publisher, names broker.Names, c ShardsChanged, log *slog.Logger) {
	body, _ := json.Marshal(map[string]any{"v": shard.ProtocolVersion, "type": "shards.changed",
		"at": time.Now().UnixMilli(), "data": c})
	err := pub.Publish(ctx, broker.Message{Exchange: names.Status(), RoutingKey: "shards.changed",
		Publishing: amqp.Publishing{ContentType: "application/json", DeliveryMode: amqp.Persistent,
			Type: "shards.changed", Timestamp: time.Now(), Body: body}})
	if err != nil {
		log.Warn("shards.changed not announced", "err", err)
	}
}

func (r *resharder) tell(ctx context.Context, c ShardsChanged) {
	if r.announce != nil {
		r.announce(ctx, c)
	}
}

// slot is one shard to run at startup.
type slot struct {
	id, count int
	saved     *store.ShardState
}

// planLayout decides which shards to run from the saved sessions. Without
// a configured count, the saved layout wins over Discord's recommendation.
// A doubling interrupted by a restart leaves sessions of two counts, N and
// 2N: shard p of N is replaced by p and p+N of 2N only once both were
// saved, which a split does in one step. stale are the sessions of N that
// a saved pair replaced.
func planLayout(recommended, configured int, saved []store.ShardState, log *slog.Logger) (slots []slot, stale []store.ShardState) {
	byKey := map[[2]int]*store.ShardState{}
	top := 0
	for i := range saved {
		s := &saved[i]
		byKey[[2]int{s.ShardID, s.ShardCount}] = s
		top = max(top, s.ShardCount)
	}
	uniform := func(n int) []slot {
		out := make([]slot, n)
		for id := range out {
			out[id] = slot{id: id, count: n, saved: byKey[[2]int{id, n}]}
		}
		return out
	}
	switch {
	case configured > 0:
		return uniform(configured), nil
	case top == 0:
		return uniform(max(recommended, 1)), nil
	}
	if top != recommended {
		log.Warn("keeping the saved shard count; Discord recommends another", "saved", top, "recommended", recommended)
	}
	half := top / 2
	mixed := false
	if top%2 == 0 {
		for _, s := range saved {
			if s.ShardCount == half {
				mixed = true
			}
		}
	}
	if !mixed {
		return uniform(top), nil
	}
	for p := 0; p < half; p++ {
		lo, hi := byKey[[2]int{p, top}], byKey[[2]int{p + half, top}]
		if lo != nil && hi != nil {
			slots = append(slots, slot{id: p, count: top, saved: lo}, slot{id: p + half, count: top, saved: hi})
			if old := byKey[[2]int{p, half}]; old != nil {
				stale = append(stale, *old)
			}
			continue
		}
		slots = append(slots, slot{id: p, count: half, saved: byKey[[2]int{p, half}]})
	}
	sort.Slice(slots, func(i, j int) bool { return slots[i].id < slots[j].id })
	return slots, stale
}

// resharder doubles the shard count when a shard passes RESHARD_AT
// servers (unless AUTO_RESHARD=false), and to finish a doubling a restart
// interrupted.
type resharder struct {
	fleet    *fleet
	store    store.Store
	cache    cache.Cache
	log      *slog.Logger
	auto     bool
	warnAt   int
	disabled string // why doubling is off (SHARDS is set)
	// limit reads Discord's login budget.
	limit func(ctx context.Context) (discord.SessionStartLimit, error)
	// newSplit creates a split's successors; run runs a shard.
	newSplit func(old *shard.Shard) (*shard.Split, error)
	run      func(*shard.Shard)
	// announce publishes shards.changed on the status exchange.
	announce func(ctx context.Context, c ShardsChanged)

	mu       sync.Mutex
	doubling bool
	stopped  error // Discord refused the new count: no more attempts
	lastWarn time.Time
	failures int
	retryAt  time.Time
}

// loop checks every interval until ctx ends, and waits for a doubling in
// progress before returning.
func (r *resharder) loop(ctx context.Context, every time.Duration) {
	var wg sync.WaitGroup
	defer wg.Wait()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		if why := r.check(ctx); why != "" {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r.double(ctx, why)
			}()
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// layout returns the running shards' counts.
func (r *resharder) layout() (lowest, highest int, shards []*shard.Shard) {
	shards = r.fleet.list()
	for _, sh := range shards {
		if lowest == 0 || sh.Count() < lowest {
			lowest = sh.Count()
		}
		highest = max(highest, sh.Count())
	}
	return lowest, highest, shards
}

// guilds returns the server count of each running shard: what its session
// saw, or what the cache holds for it if more (a resumed session has not
// seen its READY).
func (r *resharder) guilds(ctx context.Context, shards []*shard.Shard) map[*shard.Shard]int {
	out := map[*shard.Shard]int{}
	for _, sh := range shards {
		out[sh] = sh.Guilds()
	}
	if r.cache == nil || !r.cache.Enabled() {
		return out
	}
	ids, err := r.cache.GuildIDs(ctx, nil)
	if err != nil {
		return out
	}
	counted := map[*shard.Shard]int{}
	for _, id := range ids {
		for _, sh := range shards {
			if int((id>>22)%uint64(sh.Count())) == sh.ID() {
				counted[sh]++
				break
			}
		}
	}
	for sh, n := range counted {
		out[sh] = max(out[sh], n)
	}
	return out
}

// check saves the shard info and returns why the count should double now,
// or "".
func (r *resharder) check(ctx context.Context) string {
	lowest, highest, shards := r.layout()
	if len(shards) == 0 {
		return ""
	}
	counts := r.guilds(ctx, shards)
	busiest, most := (*shard.Shard)(nil), 0
	info := ShardInfo{Count: lowest, Doubling: lowest != highest, Guilds: map[string]int{}, Warn: r.warnAt,
		Auto: r.auto, Disabled: r.disabled, Updated: time.Now()}
	for _, sh := range shards {
		n := counts[sh]
		info.Guilds[strconv.Itoa(sh.ID())+"/"+strconv.Itoa(sh.Count())] = n
		if n > most {
			busiest, most = sh, n
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	info.Doubling = info.Doubling || r.doubling
	if r.stopped != nil {
		info.Stopped = r.stopped.Error()
	}
	if b, err := json.Marshal(info); err == nil {
		if err := r.store.SaveValue(ctx, KeyShardInfo, b); err != nil && ctx.Err() == nil {
			r.log.Warn("saving the shard info failed", "err", err)
		}
	}
	if r.doubling || r.stopped != nil || time.Now().Before(r.retryAt) {
		return ""
	}
	var why string
	switch {
	case lowest != highest:
		why = fmt.Sprintf("finishing the doubling from %d to %d shards", lowest, highest)
	case r.requested(ctx, lowest) != "":
		why = r.requested(ctx, lowest)
	case most > r.warnAt && r.auto && r.disabled == "":
		why = fmt.Sprintf("shard %d/%d holds %d servers, more than %d (RESHARD_AT)", busiest.ID(), busiest.Count(), most, r.warnAt)
	case most > r.warnAt:
		if time.Since(r.lastWarn) >= warnEvery {
			r.lastWarn = time.Now()
			hint := "AUTO_RESHARD=false: run 'dgw shards double', send a reshard request, or set AUTO_RESHARD=true"
			if r.disabled != "" {
				hint = r.disabled
			}
			r.log.Warn("a shard is filling up: Discord allows 2,500 servers per shard", "shard", busiest.ID(),
				"count", busiest.Count(), "servers", most, "warn_at", r.warnAt, "hint", hint)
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
	r.doubling = true
	return why
}

// requested returns why a requested doubling from count should run, or "".
func (r *resharder) requested(ctx context.Context, count int) string {
	if by, ok := doubleRequested(ctx, r.store, count); ok {
		return requestedWhy(by, count)
	}
	return ""
}

// double splits every shard of the lowest count, in batches. A shard that
// fails is tried again at the next check; a count Discord refuses stops
// doubling until dgw restarts.
func (r *resharder) double(ctx context.Context, why string) {
	defer func() {
		r.mu.Lock()
		r.doubling = false
		r.mu.Unlock()
	}()
	// Wait for intent handovers in flight; new ones wait for this.
	r.fleet.reshape.Lock()
	defer r.fleet.reshape.Unlock()
	lowest, highest, shards := r.layout()
	var olds []*shard.Shard
	for _, sh := range shards {
		if sh.Count() == lowest {
			olds = append(olds, sh)
		}
	}
	if lowest == highest {
		// Starting: check the budget for the whole doubling.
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
	r.tell(ctx, ShardsChanged{Phase: "doubling", From: lowest, To: 2 * lowest})
	start := time.Now()
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for _, old := range olds {
		release, err := r.fleet.slot(ctx)
		if err != nil {
			break
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer release()
			if err := r.split(ctx, old); err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("shard %d/%d: %w", old.ID(), old.Count(), err))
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
			r.stopped = fmt.Errorf("Discord refused %d shards (close code %d); restart dgw once the count is fixed", 2*lowest, ce.Code)
			r.mu.Unlock()
			r.log.Error("doubling stopped: Discord refused the new shard count", "count", 2*lowest, "err", err)
			r.tell(ctx, ShardsChanged{Phase: "stopped", From: lowest, To: 2 * lowest, Reason: r.stopped.Error()})
			return
		}
		r.postpone(err)
		return
	}
	r.mu.Lock()
	r.failures = 0
	r.mu.Unlock()
	r.log.Info("shard count doubled", "count", 2*lowest, "took", time.Since(start).Round(time.Millisecond))
	r.tell(ctx, ShardsChanged{Phase: "doubled", From: lowest, To: 2 * lowest})
}

// postpone tries again later, waiting longer after each failure (1, 2, 4
// ... minutes, at most an hour).
func (r *resharder) postpone(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	wait := time.Minute << min(r.failures, 6)
	r.failures++
	r.retryAt = time.Now().Add(wait)
	r.log.Warn("shard doubling postponed", "err", err, "retry_in", wait)
}

// split replaces one shard with its successors.
func (r *resharder) split(ctx context.Context, old *shard.Shard) error {
	var sp *shard.Split
	for {
		var err error
		sp, err = r.newSplit(old)
		if err == nil {
			break
		}
		if !errors.Is(err, shard.ErrBusy) {
			return err
		}
		// The comparison of a handover that just ended is still running.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
	r.run(sp.Lo())
	r.run(sp.Hi())
	err := sp.Switch(ctx, func(ctx context.Context, states []store.ShardState) error {
		r.fleet.replace(old, sp.Lo(), sp.Hi())
		return r.store.SaveShards(ctx, states)
	})
	if err != nil {
		return err
	}
	// The old session stays open for the comparison. Delete it once
	// closed: the saver no longer sees it then, so it cannot write it back.
	// (After a crash before that, the next start deletes it.)
	select {
	case <-sp.Closed():
	case <-ctx.Done():
		return nil
	}
	if err := r.store.DeleteShard(context.WithoutCancel(ctx), old.ID(), old.Count()); err != nil {
		r.log.Warn("deleting the replaced session failed; the next start deletes it", "err", err)
	}
	return nil
}
