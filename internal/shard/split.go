package shard

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/spec"
)

// Split moves one shard's guilds to two new shards when the shard count
// doubles: with N shards becoming 2N, the guilds of shard p go to shards
// p and p+N. It works like a handover with two new sessions:
//
//  1. The successors log in with the old shard's intents. Each skips its
//     GUILD_CREATE burst and buffers only the last BufferWindow of its other
//     events; nothing of theirs is published or saved.
//  2. The old shard keeps publishing and remembers, for FingerprintWindow,
//     what it published and for which successor.
//  3. Once both are ready, all three switch in one step: the old shard
//     stops publishing and the successors publish their buffered events
//     the old one had not.
//  4. For CompareWindow the three are compared as in a handover (see
//     compare); then the old session is closed with 1000.
//
// If a successor fails before the switch, both are closed and the old
// shard carries on.
type Split struct {
	old, lo, hi *Shard
	count       int // the new shard count
	log         *slog.Logger

	// mu is held while any event of the three shards is handled, and for
	// the switch.
	mu        sync.Mutex
	published *fpSet // by the old shard before the switch
	switched  bool
	closing   bool // the comparison is over; the old shard's events are skipped
	over      bool // the split is done or aborted: the successors are on their own
	o, n      map[string]int
	closed    chan struct{}
}

// pending is a successor's state until the switch. Guarded by Shard.mu.
type pending struct {
	ready   bool
	burst   map[uint64]bool // guilds whose GUILD_CREATE is still due
	buf     []buffered
	lastSeq int64
	skipped int
	timer   *time.Timer
	err     error // why it failed, if it did

	readyOnce sync.Once
	readyCh   chan struct{} // closed when READY and the burst are over
}

func (p *pending) signal() { p.readyOnce.Do(func() { close(p.readyCh) }) }

// NewSplit creates the successors of old, a running shard with no handover
// in progress: lo becomes shard p and hi shard p+N of 2N. Their intents,
// Saved and Count are set from old; the rest of their configs is used as
// given. Run both, then call Switch.
func NewSplit(old *Shard, lo, hi Config) (*Split, error) {
	p, n := old.cfg.ID, old.cfg.Count
	lo.ID, hi.ID = p, p+n
	lo.Count, hi.Count = 2*n, 2*n
	lo.Saved, hi.Saved = nil, nil
	old.mu.Lock()
	defer old.mu.Unlock()
	switch {
	case old.runCtx == nil:
		return nil, errNotRunning
	case old.ho != nil || old.cmp != nil || old.sp != nil || old.pending != nil:
		return nil, ErrBusy
	}
	lo.Intents, hi.Intents = old.cur.intents, old.cur.intents
	s := &Split{old: old, count: 2 * n, log: old.log, published: newFPSet(old.cfg.FingerprintWindow),
		closed: make(chan struct{})}
	s.lo, s.hi = New(lo), New(hi)
	for _, x := range []*Shard{s.lo, s.hi} {
		x.pending = &pending{readyCh: make(chan struct{})}
		x.sp = s
		if pr := old.presence.Load(); pr != nil {
			x.presence.Store(pr)
		}
	}
	old.sp = s
	return s, nil
}

// Lo returns successor p (of 2N).
func (s *Split) Lo() *Shard { return s.lo }

// Hi returns successor p+N (of 2N).
func (s *Split) Hi() *Shard { return s.hi }

// Closed is closed once the old shard's session is closed after the
// comparison.
func (s *Split) Closed() <-chan struct{} { return s.closed }

// target returns the successor shard an event of the old shard belongs to.
// Events without a guild come only to shard 0.
func (s *Split) target(ev session.Event) int {
	r := broker.RouteEvent(ev.Name, ev.GuildID, ev.ChannelID, ev.ID)
	if r.Scope != spec.ScopeGuild {
		return 0
	}
	return int((r.ID >> 22) % uint64(s.count))
}

// Switch waits until both successors are ready, then switches to them and
// saves them with save. It returns once the successors publish; the old
// session is closed CompareWindow later (see Closed). If a successor fails
// first, or ctx ends, both successors are closed, the old shard keeps
// publishing and Switch returns the error: a *session.CloseError if
// Discord refused a successor's login.
func (s *Split) Switch(ctx context.Context, save func(context.Context, []store.ShardState) error) error {
	for _, x := range []*Shard{s.lo, s.hi} {
		if err := s.waitReady(ctx, x); err != nil {
			s.abort(err)
			return err
		}
	}
	s.mu.Lock()
	old, lo, hi := s.old, s.lo, s.hi
	old.mu.Lock()
	lo.mu.Lock()
	hi.mu.Lock()
	if lo.pending.err != nil || hi.pending.err != nil {
		err := errors.Join(lo.pending.err, hi.pending.err)
		hi.mu.Unlock()
		lo.mu.Unlock()
		old.mu.Unlock()
		s.mu.Unlock()
		s.abort(err)
		return err
	}
	s.o, s.n = map[string]int{}, map[string]int{}
	type out struct {
		x     *Shard
		bufs  []buffered
		epoch int64
	}
	var pub []out
	for _, x := range []*Shard{lo, hi} {
		var mine []fpEntry
		for _, e := range s.published.order {
			if e.target == x.cfg.ID {
				mine = append(mine, e)
			}
		}
		p := x.pending
		for _, e := range mine[anchor(mine, p.buf):] {
			s.o[e.fp]++
		}
	}
	stats := map[int][3]int{}
	for _, x := range []*Shard{lo, hi} {
		p := x.pending
		o := out{x: x, epoch: x.cur.epoch}
		for _, b := range p.buf {
			if s.n[b.fp]++; s.n[b.fp] <= s.o[b.fp] {
				b.done() // the old shard published it
			} else {
				o.bufs = append(o.bufs, b)
			}
		}
		stats[x.cfg.ID] = [3]int{len(o.bufs), len(p.buf) - len(o.bufs), p.skipped}
		pub = append(pub, o)
		if p.timer != nil {
			p.timer.Stop()
		}
		// Burst guilds still due (unavailable, or the burst timed out) are
		// still not news.
		x.initial = p.burst
		x.pending = nil
	}
	s.switched = true
	s.published = nil
	hi.mu.Unlock()
	lo.mu.Unlock()
	old.mu.Unlock()
	for _, o := range pub {
		for _, b := range o.bufs {
			msg := o.x.message(b.ev, o.epoch)
			msg.Confirmed = b.done
			o.x.apply(b.ev, o.epoch)
			o.x.send(msg, b.ev)
		}
	}
	s.mu.Unlock()
	if save != nil {
		if err := save(lo.pubCtx, []store.ShardState{lo.State(), hi.State()}); err != nil {
			s.log.Warn("split: saving the successors failed; they are saved again shortly", "err", err)
		}
	}
	s.log.Info("split: switched", "to", []string{lo.label, hi.label},
		"buffered_published", []int{stats[lo.cfg.ID][0], stats[hi.cfg.ID][0]},
		"buffered_dropped", []int{stats[lo.cfg.ID][1], stats[hi.cfg.ID][1]},
		"burst_skipped", []int{stats[lo.cfg.ID][2], stats[hi.cfg.ID][2]})
	time.AfterFunc(old.cfg.CompareWindow, s.end)
	return nil
}

// end closes the old session once the comparison is over.
func (s *Split) end() {
	s.mu.Lock()
	s.closing = true
	s.mu.Unlock()
	s.old.current().sess.Close(1000)
	s.mu.Lock()
	s.over = true
	for _, x := range []*Shard{s.lo, s.hi} {
		x.mu.Lock()
		x.sp = nil
		x.mu.Unlock()
	}
	s.mu.Unlock()
	close(s.closed)
	s.log.Info("split done: old session closed")
}

// waitReady waits for a successor's READY and burst.
func (s *Split) waitReady(ctx context.Context, x *Shard) error {
	x.mu.Lock()
	p := x.pending
	x.mu.Unlock()
	if p == nil {
		return errors.New("shard: the split already switched")
	}
	var other *Shard
	if x == s.lo {
		other = s.hi
	} else {
		other = s.lo
	}
	select {
	case <-p.readyCh:
		return nil
	case <-x.exited:
		return s.failure(x)
	case <-other.exited:
		return s.failure(other)
	case <-s.old.exited:
		return errors.New("the old shard stopped")
	case <-ctx.Done():
		return ctx.Err()
	}
}

// failure explains why a successor's Run returned before the switch.
func (s *Split) failure(x *Shard) error {
	x.mu.Lock()
	defer x.mu.Unlock()
	err := x.runErr
	if x.pending != nil && x.pending.err != nil {
		err = x.pending.err
	}
	if err == nil {
		err = errors.New("its session ended")
	}
	return fmt.Errorf("successor %s: %w", x.label, err)
}

// abort closes both successors before the switch; the old shard carries on.
func (s *Split) abort(err error) {
	s.mu.Lock()
	if s.switched || s.over {
		s.mu.Unlock()
		return
	}
	s.over = true
	s.old.mu.Lock()
	s.old.sp = nil
	s.old.mu.Unlock()
	s.mu.Unlock()
	for _, x := range []*Shard{s.lo, s.hi} {
		x.current().sess.Close(1000)
	}
	s.log.Warn("split failed; keeping the old shard", "err", err)
}

// handlePending handles an event of a successor before the switch. It
// returns false if the shard is not pending. The caller holds sh.sp.mu.
func (sh *Shard) handlePending(l *line, ev session.Event) bool {
	sh.mu.Lock()
	p := sh.pending
	sh.mu.Unlock()
	if p == nil {
		return false
	}
	switch ev.Name {
	case "READY":
		sh.onReady(l, ev)
		return true
	case "RESUMED":
		sh.tracker(l).skip(ev.Seq)
		return true
	}
	now := time.Now()
	sh.mu.Lock()
	t := l.track
	if ev.Seq <= p.lastSeq {
		// Replayed after a resume: already handled.
		sh.mu.Unlock()
		t.skip(ev.Seq)
		return true
	}
	p.lastSeq = ev.Seq
	if ev.Name == "GUILD_CREATE" && p.burst[ev.ID] {
		// The burst: state the old shard already had and keeps current.
		delete(p.burst, ev.ID)
		p.skipped++
		over := p.ready && len(p.burst) == 0
		sh.mu.Unlock()
		t.skip(ev.Seq)
		if over {
			p.signal()
		}
		return true
	}
	p.buf = append(p.buf, buffered{ev: ev, fp: fingerprint(ev.Name, ev.Data), done: t.add(ev.Seq)})
	i := 0
	for i < len(p.buf) && now.Sub(p.buf[i].ev.ReceivedAt) > sh.cfg.BufferWindow {
		p.buf[i].done()
		i++
	}
	if i > 0 {
		p.buf = append(p.buf[:0], p.buf[i:]...)
	}
	sh.mu.Unlock()
	return true
}

// pendingReady starts waiting for a successor's burst.
func (sh *Shard) pendingReady(p *pending, guilds []uint64) {
	sh.mu.Lock()
	p.ready = true
	p.burst = map[uint64]bool{}
	for _, id := range guilds {
		p.burst[id] = true
	}
	over := len(p.burst) == 0
	if !over {
		p.timer = time.AfterFunc(sh.cfg.BurstTimeout, p.signal)
	}
	sh.mu.Unlock()
	if over {
		p.signal()
	}
}

// failPending ends a successor before the switch.
func (sh *Shard) failPending(err error) {
	sh.mu.Lock()
	p := sh.pending
	if p == nil {
		sh.mu.Unlock()
		return
	}
	if p.err == nil {
		p.err = err
	}
	l := sh.cur
	sh.mu.Unlock()
	l.sess.Close(1000)
}

// Done is closed when Run has returned.
func (sh *Shard) Done() <-chan struct{} { return sh.exited }

// Pending reports whether the shard is a split's successor that has not
// taken over yet.
func (sh *Shard) Pending() bool {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return sh.pending != nil
}

// ID returns the shard ID; Count the shard count.
func (sh *Shard) ID() int    { return sh.cfg.ID }
func (sh *Shard) Count() int { return sh.cfg.Count }
