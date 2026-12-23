package rest

import (
	"context"
	"sync"
	"time"
)

// global allows at most n bot-token requests in any one-second window as
// Discord receives them. A slot is held from the send until the response:
// the response time is never earlier than Discord's receipt, so the next
// request using that slot a second later cannot land in the same window,
// whatever the network latency. After a global 429 it also pauses until
// Discord's retry_after.
type global struct {
	mu      sync.Mutex
	slots   []time.Time // when each slot frees: response time + 1s
	pausedU time.Time
}

// inFlight marks a slot whose response hasn't come yet.
var inFlight = time.Unix(1<<62, 0)

func newGlobal(n int) *global { return &global{slots: make([]time.Time, n)} }

// wait reserves a slot, waiting until deadline at most. It returns the
// slot, or -1 if the deadline or ctx comes first. Call done(slot) when the
// response arrives.
func (g *global) wait(ctx context.Context, deadline time.Time) int {
	for {
		g.mu.Lock()
		now := time.Now()
		best := 0
		for i, t := range g.slots {
			if t.Before(g.slots[best]) {
				best = i
			}
		}
		at := g.slots[best]
		if g.pausedU.After(at) {
			at = g.pausedU
		}
		if !now.Before(at) {
			g.slots[best] = inFlight
			g.mu.Unlock()
			return best
		}
		g.mu.Unlock()
		if at != inFlight && at.After(deadline) || !now.Before(deadline) {
			return -1
		}
		// A slot may free earlier than at (a response); poll in steps.
		if !sleep(ctx, min(time.Until(at), 50*time.Millisecond)) {
			return -1
		}
	}
}

// done frees a slot one second after its response.
func (g *global) done(slot int) {
	if slot < 0 {
		return
	}
	g.mu.Lock()
	g.slots[slot] = time.Now().Add(time.Second)
	g.mu.Unlock()
}

// release frees a reserved slot that was never used.
func (g *global) release(slot int) {
	if slot < 0 {
		return
	}
	g.mu.Lock()
	g.slots[slot] = time.Time{}
	g.mu.Unlock()
}

func (g *global) pause(until time.Time) {
	g.mu.Lock()
	if until.After(g.pausedU) {
		g.pausedU = until
	}
	g.mu.Unlock()
}

// bucketState is what Discord said about one bucket and major parameter.
type bucketState struct {
	limit     int // -1 until known
	remaining int
	resetAt   time.Time
	inflight  int
	lastUsed  time.Time
}

// buckets maps routes to Discord's bucket hashes and holds each bucket's
// state per major parameter.
type buckets struct {
	mu     sync.Mutex
	hashes map[string]string       // route key -> X-RateLimit-Bucket
	states map[string]*bucketState // hash (or route key) + major -> state
}

func newBuckets() *buckets {
	return &buckets{hashes: map[string]string{}, states: map[string]*bucketState{}}
}

func (b *buckets) stateKey(r route) string {
	if h, ok := b.hashes[r.key]; ok {
		return "b:" + h + ":" + r.major
	}
	return "r:" + r.key
}

// reserve waits until the route's bucket has room and takes one request
// from it. Until the bucket is known the route's queue sends one at a time,
// so there is nothing to wait for.
// If the bucket resets after deadline it returns the reset time and false
// at once.
func (b *buckets) reserve(ctx context.Context, r route, deadline time.Time) (*bucketState, time.Time, bool) {
	for {
		b.mu.Lock()
		key := b.stateKey(r)
		st := b.states[key]
		if st == nil {
			st = &bucketState{limit: -1}
			b.states[key] = st
		}
		now := time.Now()
		st.lastUsed = now
		if st.limit >= 0 && !now.Before(st.resetAt) {
			st.remaining = st.limit
		}
		if st.limit < 0 || st.remaining > 0 {
			st.remaining--
			st.inflight++
			b.mu.Unlock()
			return st, time.Time{}, true
		}
		at := st.resetAt
		b.mu.Unlock()
		if at.After(deadline) {
			return nil, at, false
		}
		if !sleep(ctx, time.Until(at)) {
			return nil, at, false
		}
	}
}

// update records the response headers of a request that reserved st.
// Once Discord names the bucket, the route uses the bucket's state, shared
// with other routes of the same bucket and major parameter.
func (b *buckets) update(r route, st *bucketState, h headers, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st.inflight--
	if h.bucket == "" {
		return
	}
	b.hashes[r.key] = h.bucket
	key := b.stateKey(r)
	cur := b.states[key]
	if cur == nil {
		cur = st
		b.states[key] = cur
	}
	cur.lastUsed = now
	if h.limit > 0 {
		cur.limit = h.limit
	}
	if h.hasRemaining {
		// Other requests of this bucket may still be in flight.
		cur.remaining = max(0, h.remaining-cur.inflight)
		cur.resetAt = now.Add(h.resetAfter)
	}
}

// blockRoute marks the route's bucket exhausted until until (after a 429).
func (b *buckets) blockRoute(r route, until time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	st := b.states[b.stateKey(r)]
	if st == nil {
		st = &bucketState{limit: -1, lastUsed: time.Now()}
		b.states[b.stateKey(r)] = st
	}
	st.remaining = 0
	if until.After(st.resetAt) {
		st.resetAt = until
	}
	if st.limit < 0 {
		st.limit = 1 // allow one request after the wait
	}
}

// sweep forgets states unused for a while.
func (b *buckets) sweep(older time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for k, st := range b.states {
		if st.inflight == 0 && st.lastUsed.Before(older) && st.resetAt.Before(older) {
			delete(b.states, k)
		}
	}
}

// invalids counts 401, 403 and 429 responses (Discord bans an IP for a
// while after 10,000 in 10 minutes), in one-second slots.
type invalids struct {
	mu     sync.Mutex
	window time.Duration
	slots  map[int64]int
	total  int
}

func newInvalids(window time.Duration) *invalids {
	return &invalids{window: window, slots: map[int64]int{}}
}

func (v *invalids) add(now time.Time) {
	v.mu.Lock()
	v.expire(now)
	v.slots[now.Unix()]++
	v.total++
	v.mu.Unlock()
}

func (v *invalids) count(now time.Time) int {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.expire(now)
	return v.total
}

func (v *invalids) expire(now time.Time) {
	oldest := now.Add(-v.window).Unix()
	for s, n := range v.slots {
		if s <= oldest {
			v.total -= n
			delete(v.slots, s)
		}
	}
}

// invalidShare is how many invalid responses one bot may cause while the
// shared budget is more than half spent.
const invalidShare = 200

// IPBudget counts the invalid responses of every bot behind this IP:
// Discord's ban is per IP, so one bot with a missing permission must not
// take the others down. Once half of the limit is spent, bots over
// invalidShare are refused; at the limit, every bot is.
type IPBudget struct {
	all   *invalids
	limit int
}

// NewIPBudget makes a budget of limit responses in window (0: the defaults
// of Config).
func NewIPBudget(limit int, window time.Duration) *IPBudget {
	if limit <= 0 {
		limit = defaultInvalidLimit
	}
	if window <= 0 {
		window = defaultInvalidWindow
	}
	return &IPBudget{all: newInvalids(window), limit: limit}
}

// Add counts one 401, 403 or 429.
func (b *IPBudget) Add() { b.all.add(time.Now()) }

// Count is the number of invalid responses in the window.
func (b *IPBudget) Count() int { return b.all.count(time.Now()) }

// Allow reports whether a bot that caused own of them may send a request.
func (b *IPBudget) Allow(own int) bool {
	n := b.Count()
	return n < b.limit && (n < b.limit/2 || own <= invalidShare)
}

// sleep waits for d or ctx; it reports whether d passed.
func sleep(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
