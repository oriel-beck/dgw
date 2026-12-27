// Package shard connects one Gateway session to the broker: each event
// becomes an AMQP message with its routing key and properties, and the
// shard tracks which events RabbitMQ has confirmed so a restart resumes
// from the right place.
package shard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/cache"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/store"
)

// ProtocolVersion is the x-dgw-v header.
const ProtocolVersion = 1

// Publisher is the part of broker.Publisher a shard uses.
type Publisher interface {
	Publish(ctx context.Context, m broker.Message) error
}

// Config configures a Shard.
type Config struct {
	ID, Count  int
	Token      string
	GatewayURL string
	// Intents for the first login (a saved session is resumed with its
	// own intents; Handover changes them).
	Intents   uint64
	Names     broker.Names
	Publisher Publisher
	// WaitIdentify grants logins (see session.Config).
	WaitIdentify func(ctx context.Context, shardID int) (done func(), err error)
	// Saved is the session saved by an earlier run, if any. It is resumed
	// whatever its intents; control changes them afterwards if needed.
	Saved *store.ShardState
	// NextEpoch returns the epoch for a new login. If nil, the current time
	// in milliseconds is used (tests).
	NextEpoch func(ctx context.Context) (int64, error)
	// SaveNew, if set, saves a new session before any of its events is
	// published, so a crash right after a login can still resume it.
	SaveNew func(ctx context.Context, st store.ShardState) error
	// ResumeReceived makes a reconnect resume after the last event
	// received, not the last confirmed one. For a publisher that keeps
	// events in this process and confirms them only once they are handled
	// (TRANSPORT=gateway): they are still here after a reconnect, and
	// replaying them all could reach further back than Discord keeps. A
	// restarted process always resumes from the confirmed sequence.
	ResumeReceived bool
	// QueueBytes bounds the events waiting to be published before the
	// session pauses (see session.Config.MaxQueueBytes). Default 8 MB.
	QueueBytes int
	// Session lets tests adjust the session config.
	Session func(*session.Config)
	Logger  *slog.Logger

	// Handover timings. Defaults: BurstTimeout 15s, BufferWindow 10s,
	// FingerprintWindow 20s, CompareWindow 10s, ContentHold 2s (see
	// Handover and compare).
	BurstTimeout      time.Duration
	BufferWindow      time.Duration
	FingerprintWindow time.Duration
	CompareWindow     time.Duration
	ContentHold       time.Duration
	// OnHandover, if set, is called at each handover step, on the goroutine
	// doing it (tests use it to crash at a chosen step).
	OnHandover func(HandoverStep)

	// State, if set, gets every published event in publish order, the
	// initial GUILD_CREATE burst (never published) and each fresh READY.
	State State
	// OnChunk, if set, gets every GUILD_MEMBERS_CHUNK. If it returns true
	// the chunk was for a command dgw sent and is not published.
	OnChunk func(data json.RawMessage) bool
}

// State is the guild cache as a shard sees it (see cache.Cache).
type State interface {
	Ready(shardID, count int, data json.RawMessage)
	Apply(name string, data json.RawMessage, pos cache.Pos)
	SetVoices(data json.RawMessage, pos cache.Pos)
	DropVoices(shardID, count int)
}

// HandoverStep names a point in a handover.
type HandoverStep string

// Handover steps, in order.
const (
	StepOpened   HandoverStep = "opened"   // the new session is starting
	StepReady    HandoverStep = "ready"    // it is READY; its GUILD_CREATE burst runs
	StepSwitched HandoverStep = "switched" // events come from the new session; it is not saved yet
	StepSaved    HandoverStep = "saved"    // the new session is saved; both are compared
	StepClosed   HandoverStep = "closed"   // the comparison is over; the old session is closed
)

// Shard runs a shard's session and publishes its events. During a
// handover it runs two: the old one publishes until the new one takes over.
type Shard struct {
	cfg   Config
	log   *slog.Logger
	label string         // x-dgw-shard
	scfg  session.Config // template for new sessions

	mu  sync.Mutex
	cur *line // the session that publishes and is saved
	ho  *handover
	cmp *compare
	// pendingGap is a lost saved session, announced after the next READY.
	pendingGap *store.ShardState
	// initial are the guilds of the publishing session's READY whose
	// GUILD_CREATE has not come yet. Those are state, not news: they go
	// to the cache and are never published.
	initial map[uint64]bool

	runCtx  context.Context // set by Run
	running int             // lines whose session is running
	exits   chan lineExit

	// presence is the last presence sent with Send, used again by every
	// new login.
	presence atomic.Pointer[json.RawMessage]

	// pubCtx is cancelled when Run has given up on publishing.
	pubCtx    context.Context
	pubCancel context.CancelFunc

	// sp is the split this shard is part of (see Split), as the old shard
	// or a successor. pending is a successor's state until the switch.
	// Both are guarded by mu; sp is read once per event, then sp.mu is
	// held while the event is handled.
	sp      *Split
	pending *pending

	exited chan struct{} // closed when Run returns
	runErr error         // what Run returned; guarded by mu
}

// line is one Discord session of the shard.
type line struct {
	sess      *session.Session
	cancel    context.CancelFunc
	connected atomic.Bool

	// Guarded by Shard.mu. intents are the session's (logged in or resumed
	// with); the rest is set at READY.
	intents   uint64
	sessionID string
	resumeURL string
	epoch     int64
	track     *tracker
	guilds    int // in READY, plus joins, minus leaves
}

type lineExit struct {
	l   *line
	err error
}

// handover is a change of intents in progress, until the switch.
type handover struct {
	intents uint64
	cand    *line
	// mu serializes the new session's events with the switch.
	mu       sync.Mutex
	finished sync.Once
	done     chan error

	// Guarded by Shard.mu.
	old      *fpSet // what the old session published
	buf      []buffered
	ready    bool
	burst    map[uint64]bool // guilds whose GUILD_CREATE is still due
	timer    *time.Timer
	switched bool
	skipped  int       // burst events not published
	lastSeq  int64     // of the new session's buffered events
	oldAt    time.Time // ReceivedAt of the old session's last event
}

func (ho *handover) finish(err error) {
	ho.finished.Do(func() { ho.done <- err })
}

// buffered is an event of the new session held until the switch.
type buffered struct {
	ev   session.Event
	fp   string
	done func() // marks it done in the new session's tracker
}

// compare runs for CompareWindow after a switch, with both sessions open.
// Each fingerprint is published as many times as the session that saw it
// more often saw it: an event of either session is published only when its
// count goes past the other session's. Counting both ways matters for
// events with identical payloads (a reaction removed twice): a one-way
// match could pair the new session's copy with an older one it never got,
// while the old session's copy arrives after the switch.
//
// When the handover adds MESSAGE_CONTENT (and drops no intent), the old
// session's messages lack the content the new session's copies carry. A
// message the old session gets first is then held for ContentHold: if the
// new session's copy comes in that time, that one is published instead;
// otherwise the held one is, late. The comparison ends once nothing is
// held.
type compare struct {
	old, new *line
	o, n     map[string]int
	hold     bool
	held     map[string][]*held
	closing  bool // CompareWindow is over: the old session's events are skipped
}

// held is a message of the old session waiting for the new session's copy.
type held struct {
	ev    session.Event
	epoch int64
	done  func()
	timer *time.Timer
}

// New creates a shard.
func New(cfg Config) *Shard {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Count <= 0 {
		cfg.Count = 1
	}
	if cfg.QueueBytes <= 0 {
		cfg.QueueBytes = 8 << 20
	}
	for _, d := range []struct {
		v   *time.Duration
		def time.Duration
	}{
		{&cfg.BurstTimeout, 15 * time.Second}, {&cfg.BufferWindow, 10 * time.Second},
		{&cfg.FingerprintWindow, 20 * time.Second}, {&cfg.CompareWindow, 10 * time.Second},
		{&cfg.ContentHold, 2 * time.Second},
	} {
		if *d.v <= 0 {
			*d.v = d.def
		}
	}
	sh := &Shard{
		cfg:    cfg,
		log:    cfg.Logger.With("shard", cfg.ID),
		label:  fmt.Sprintf("%d/%d", cfg.ID, cfg.Count),
		exits:  make(chan lineExit, 4),
		exited: make(chan struct{}),
	}
	sh.pubCtx, sh.pubCancel = context.WithCancel(context.Background())
	sh.scfg = session.Config{
		Token:         cfg.Token,
		GatewayURL:    cfg.GatewayURL,
		ShardID:       cfg.ID,
		ShardCount:    cfg.Count,
		WaitIdentify:  cfg.WaitIdentify,
		MaxQueueBytes: cfg.QueueBytes,
		Logger:        cfg.Logger,
	}
	sh.scfg.PresenceFunc = func() json.RawMessage {
		if p := sh.presence.Load(); p != nil {
			return *p
		}
		return nil
	}
	if cfg.Session != nil {
		cfg.Session(&sh.scfg)
	}
	var resume *session.ResumeState
	if sv := cfg.Saved; sv != nil && sv.SessionID != "" {
		switch {
		case sv.ShardID != cfg.ID || sv.ShardCount != cfg.Count:
			sh.log.Warn("saved session is for another shard layout; logging in", "saved", fmt.Sprintf("%d/%d", sv.ShardID, sv.ShardCount))
			sh.pendingGap = sv
		default:
			resume = &session.ResumeState{SessionID: sv.SessionID, ResumeURL: sv.ResumeURL, Seq: sv.Seq, Intents: sv.Intents}
		}
	}
	if resume != nil {
		sh.cur = sh.newLine(resume.Intents, resume)
		sh.cur.epoch = cfg.Saved.Epoch
	} else {
		sh.cur = sh.newLine(cfg.Intents, nil)
	}
	return sh
}

// newLine creates a session: a resume of saved state, or a new login.
func (sh *Shard) newLine(intents uint64, resume *session.ResumeState) *line {
	l := &line{intents: intents, track: newTracker(0)}
	if resume != nil {
		l.sessionID, l.resumeURL, l.track = resume.SessionID, resume.ResumeURL, newTracker(resume.Seq)
	}
	scfg := sh.scfg
	scfg.Intents, scfg.Resume = intents, resume
	scfg.Handler = func(ev session.Event) { sh.handle(l, ev) }
	scfg.OnState = func(st session.State) { sh.onState(l, st) }
	if !sh.cfg.ResumeReceived {
		scfg.ResumeSeq = func() int64 { return sh.tracker(l).Confirmed() }
	}
	l.sess = session.New(scfg)
	return l
}

func (sh *Shard) tracker(l *line) *tracker {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return l.track
}

// startLocked runs a line's session. sh.mu is held and Run has started.
func (sh *Shard) startLocked(l *line) {
	ctx, cancel := context.WithCancel(sh.runCtx)
	l.cancel = cancel
	sh.running++
	go func() {
		err := l.sess.Run(ctx)
		cancel()
		sh.exits <- lineExit{l, err}
	}()
}

// ErrBusy means a handover is already in progress.
var ErrBusy = errors.New("shard: a handover is already in progress")

// errNotRunning means Handover was called before Run.
var errNotRunning = errors.New("shard: not running")

// Handover changes the shard's intents without a gap:
//
//  1. Open a second session with the new intents.
//  2. Keep publishing from the old one, remembering fingerprints of what it
//     published in the last FingerprintWindow.
//  3. Wait for the new session's READY and its GUILD_CREATE burst (at most
//     BurstTimeout after READY). The burst is not published.
//  4. Buffer the new session's other events, the last BufferWindow of them.
//  5. Switch: the new session becomes the published and saved one.
//  6. Publish the buffered events the old session had not published, then
//     compare both sessions for CompareWindow (see compare).
//  7. Save the new session; after the comparison close the old one with
//     1000.
//
// It returns once the switch is done and the new session saved. If the new session fails before the
// switch, the old one stays and Handover returns the error: a
// *session.CloseError if Discord refused the session (4013 or 4014). A crash
// before step 7 leaves the old session saved; it is resumed and control
// starts the handover again.
func (sh *Shard) Handover(ctx context.Context, intents uint64) error {
	sh.mu.Lock()
	switch {
	case sh.runCtx == nil:
		sh.mu.Unlock()
		return errNotRunning
	case sh.ho != nil || sh.sp != nil || sh.pending != nil:
		sh.mu.Unlock()
		return ErrBusy
	}
	ho := &handover{intents: intents, done: make(chan error, 1), old: newFPSet(sh.cfg.FingerprintWindow)}
	ho.cand = sh.newLine(intents, nil)
	sh.ho = ho
	from := sh.cur.intents
	sh.startLocked(ho.cand)
	sh.mu.Unlock()
	sh.log.Info("handover: opening a session with the new intents", "from", from, "to", intents)
	sh.step(StepOpened)
	select {
	case err := <-ho.done:
		return err
	case <-ctx.Done():
		sh.abort(ho, ctx.Err())
		return ctx.Err()
	}
}

func (sh *Shard) step(s HandoverStep) {
	if sh.cfg.OnHandover != nil {
		sh.cfg.OnHandover(s)
	}
}

// abort drops the new session before the switch; the old one stays.
func (sh *Shard) abort(ho *handover, err error) {
	ho.mu.Lock()
	defer ho.mu.Unlock()
	sh.mu.Lock()
	if sh.ho != ho {
		sh.mu.Unlock()
		return // switched or aborted already
	}
	sh.ho = nil
	if ho.timer != nil {
		ho.timer.Stop()
	}
	ho.buf = nil
	sh.mu.Unlock()
	ho.cand.sess.Close(1000)
	sh.log.Error("handover failed; keeping the old session", "err", err)
	ho.finish(err)
}

// Send sends a gateway command (opcode 3 or 8) on the publishing session.
// A presence is also kept for later logins, which would otherwise reset
// it.
func (sh *Shard) Send(ctx context.Context, op int, d json.RawMessage) error {
	if op == 3 {
		p := append(json.RawMessage(nil), d...)
		sh.presence.Store(&p)
	}
	return sh.current().sess.Send(ctx, op, d)
}

// Latency returns the heartbeat latency of the publishing session, or 0 if
// it isn't known.
func (sh *Shard) Latency() time.Duration { return sh.current().sess.Latency() }

// Intents returns the intents of the publishing session. During a
// handover they are the old session's until the switch.
func (sh *Shard) Intents() uint64 {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return sh.cur.intents
}

// Run runs the session until ctx is done or Discord refuses it. When it
// returns, every received event has been handed to the publisher (or the
// drain timed out); confirms may still be outstanding.
func (sh *Shard) Run(ctx context.Context) (err error) {
	defer close(sh.exited)
	defer func() {
		sh.mu.Lock()
		sh.runErr = err
		sh.mu.Unlock()
	}()
	defer sh.pubCancel()
	sh.mu.Lock()
	if sh.runCtx != nil {
		sh.mu.Unlock()
		return errors.New("shard: Run called twice")
	}
	sh.runCtx = ctx
	sh.startLocked(sh.cur)
	sh.mu.Unlock()

	var (
		result   error
		stopping bool
	)
	for {
		ex := <-sh.exits
		sh.mu.Lock()
		sh.running--
		ho := sh.ho
		switch {
		case ex.l == sh.cur:
			// The publishing session ended (ctx done or a fatal close):
			// stop everything.
			if !stopping {
				stopping, result = true, ex.err
			}
			if ho != nil {
				err := ex.err
				if ctx.Err() != nil {
					err = ctx.Err()
				} else if err == nil {
					err = errors.New("the old session ended")
				}
				go sh.abort(ho, err)
				ho.cand.cancel()
			}
		case ho != nil && ex.l == ho.cand:
			err := ex.err
			if err == nil {
				err = errors.New("the new session ended before the switch")
			}
			go sh.abort(ho, err)
		}
		done := stopping && sh.running == 0
		cur := sh.cur
		sh.mu.Unlock()
		if done {
			cur.connected.Store(false)
			return result
		}
	}
}

// End closes the shard's sessions with code 1000, which ends them on
// Discord's side (the bot leaves); Run then returns.
func (sh *Shard) End() {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.ho != nil {
		sh.ho.cand.sess.Close(1000)
	}
	sh.cur.sess.Close(1000)
}

// Unconfirmed returns how many of the publishing session's events wait for
// a confirm. After Run returns, a planned move waits for 0 before saving.
func (sh *Shard) Unconfirmed() int { return sh.tracker(sh.current()).Pending() }

// Confirmed returns the publishing session's confirmed sequence.
func (sh *Shard) Confirmed() int64 { return sh.tracker(sh.current()).Confirmed() }

func (sh *Shard) current() *line {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return sh.cur
}

// Epoch returns the current position epoch.
func (sh *Shard) Epoch() int64 {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return sh.cur.epoch
}

// Guilds returns how many servers the shard holds: those in its session's
// READY, plus joins and minus leaves since. A resumed session from an
// earlier run counts from 0 until its next login.
func (sh *Shard) Guilds() int {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return sh.cur.guilds
}

// Connected reports whether the publishing session is logged in or resumed
// and receiving events.
func (sh *Shard) Connected() bool { return sh.current().connected.Load() }

// State returns what a restart needs: the publishing session. SessionID is
// empty before the first login.
func (sh *Shard) State() store.ShardState {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	l := sh.cur
	return store.ShardState{
		ShardID: sh.cfg.ID, ShardCount: sh.cfg.Count,
		SessionID: l.sessionID, ResumeURL: l.resumeURL,
		Seq: l.track.Confirmed(), Intents: l.intents, Epoch: l.epoch,
	}
}

// handle runs on a session's delivery goroutine, in event order.
func (sh *Shard) handle(l *line, ev session.Event) {
	if ev.Name == "GUILD_MEMBERS_CHUNK" && sh.cfg.OnChunk != nil && sh.cfg.OnChunk(ev.Data) {
		// The answer to a command dgw sent: it went to the caller only.
		sh.tracker(l).skip(ev.Seq)
		return
	}
	sh.mu.Lock()
	ho := sh.ho
	cand := ho != nil && ho.cand == l
	sp := sh.sp
	sh.mu.Unlock()
	if cand {
		sh.handleNew(ho, l, ev)
		return
	}
	if sp != nil {
		// The switch of a split happens under sp.mu: hold it for the
		// whole event, on all three shards.
		sp.mu.Lock()
		defer sp.mu.Unlock()
		if sp.over && sp.switched && sh == sp.old {
			// Split done: the old session is closing and its successors
			// publish everything; events it still delivers are skipped.
			sh.tracker(l).skip(ev.Seq)
			return
		}
		if sp.over {
			sp = nil // aborted, or a successor after the split
		} else if sh == sp.old {
			sp.oldAt = ev.ReceivedAt
		} else if sh.handlePending(l, ev) {
			return
		}
	}
	switch ev.Name {
	case "READY":
		sh.onReady(l, ev)
	case "RESUMED":
		sh.tracker(l).skip(ev.Seq)
	default:
		sh.publish(l, ev, sp)
	}
}

// publish publishes an event of l if l is the publishing session. sp is
// the split the shard is part of, if any; the caller holds sp.mu.
func (sh *Shard) publish(l *line, ev session.Event, sp *Split) {
	sh.mu.Lock()
	t := l.track
	c := sh.cmp
	var fp string
	switch {
	case sp != nil && sp.switched:
		// After a split's switch: the old shard and its successors are
		// compared like the two sessions of a handover.
		if sh == sp.old && sp.closing {
			sh.mu.Unlock()
			t.skip(ev.Seq)
			return
		}
		fp = fingerprint(ev.Name, ev.Data)
		mine, other := sp.n, sp.o
		if sh == sp.old {
			mine, other = sp.o, sp.n
		}
		if mine[fp]++; mine[fp] <= other[fp] {
			sh.mu.Unlock()
			t.skip(ev.Seq) // another session of the split published it
			return
		}
	case c != nil && l == c.old && c.closing:
		// The comparison is over; it only waits for held messages.
		sh.mu.Unlock()
		t.skip(ev.Seq)
		return
	case c != nil && (l == c.old || l == c.new):
		fp = fingerprint(ev.Name, ev.Data)
		if l == c.new {
			if hs := c.held[fp]; len(hs) > 0 {
				// The held copy without content is replaced by this one.
				h := hs[0]
				if c.held[fp] = hs[1:]; len(c.held[fp]) == 0 {
					delete(c.held, fp)
				}
				h.timer.Stop()
				c.o[fp]++
				c.n[fp]++
				defer h.done()
				break
			}
		}
		mine, other := c.n, c.o
		if l == c.old {
			mine, other = c.o, c.n
		}
		if l == c.old && mine[fp] >= other[fp] && c.hold && contentEvent(ev.Name) {
			h := &held{ev: ev, epoch: l.epoch, done: t.add(ev.Seq)}
			c.held[fp] = append(c.held[fp], h)
			h.timer = time.AfterFunc(sh.cfg.ContentHold, func() { sh.release(c, fp, h) })
			sh.mu.Unlock()
			return
		}
		if mine[fp]++; mine[fp] <= other[fp] {
			sh.mu.Unlock()
			t.skip(ev.Seq) // the other session published it
			return
		}
	case l != sh.cur:
		// An old session after its comparison.
		sh.mu.Unlock()
		t.skip(ev.Seq)
		return
	}
	switch ev.Name {
	case "GUILD_CREATE":
		if sh.initial[ev.ID] {
			delete(sh.initial, ev.ID)
			epoch := l.epoch
			sh.mu.Unlock()
			sh.apply(ev, epoch)
			t.skip(ev.Seq)
			return
		}
		if !unavailable(ev.Data) {
			sh.cur.guilds++ // joined
		}
	case "GUILD_DELETE":
		if !unavailable(ev.Data) {
			// Left. If before it came back, a later GUILD_CREATE is a join.
			delete(sh.initial, ev.ID)
			sh.cur.guilds = max(sh.cur.guilds-1, 0)
		}
	}
	now := time.Now()
	if ho := sh.ho; ho != nil && l == sh.cur {
		if fp == "" {
			fp = fingerprint(ev.Name, ev.Data)
		}
		ho.old.add(fp, now)
		ho.oldAt = ev.ReceivedAt
	}
	if sp != nil && sh == sp.old && !sp.switched {
		// Remember what the old shard published, and for which successor.
		if fp == "" {
			fp = fingerprint(ev.Name, ev.Data)
		}
		sp.published.addFor(fp, sp.target(ev), now)
	}
	msg := sh.message(ev, l.epoch)
	msg.Confirmed = t.add(ev.Seq)
	epoch := l.epoch
	sh.mu.Unlock()
	sh.apply(ev, epoch)
	sh.send(msg, ev)
}

// release publishes a held message whose copy the new session did not
// deliver in time.
func (sh *Shard) release(c *compare, fp string, h *held) {
	sh.mu.Lock()
	hs := c.held[fp]
	i := slices.Index(hs, h)
	if i < 0 {
		sh.mu.Unlock() // replaced meanwhile
		return
	}
	if c.held[fp] = slices.Delete(hs, i, i+1); len(c.held[fp]) == 0 {
		delete(c.held, fp)
	}
	c.o[fp]++
	msg := sh.message(h.ev, h.epoch)
	msg.Confirmed = h.done
	sh.mu.Unlock()
	sh.log.Debug("handover: published a held message without the new session's copy", "event", h.ev.Name, "seq", h.ev.Seq)
	sh.apply(h.ev, h.epoch)
	sh.send(msg, h.ev)
}

// contentEvent reports whether an event's payload depends on
// MESSAGE_CONTENT.
func contentEvent(name string) bool { return name == "MESSAGE_CREATE" || name == "MESSAGE_UPDATE" }

// apply gives an event of the publishing session to the guild cache.
func (sh *Shard) apply(ev session.Event, epoch int64) {
	if sh.cfg.State == nil {
		return
	}
	pos := cache.Pos{Epoch: epoch, Seq: ev.Seq}
	sh.cfg.State.Apply(ev.Name, ev.Data, pos)
	if ev.Name == "GUILD_CREATE" && sh.Intents()&voiceIntent != 0 {
		sh.cfg.State.SetVoices(ev.Data, pos)
	}
}

// newVoices gives the cache what the new session of a handover says about
// voice, if the old one doesn't get it. Its events are given again after the
// switch, in the same order, which changes nothing.
func (sh *Shard) newVoices(l *line, ev session.Event) {
	if sh.cfg.State == nil || l.intents&voiceIntent == 0 || sh.Intents()&voiceIntent != 0 {
		return
	}
	pos := cache.Pos{Epoch: l.epoch, Seq: ev.Seq}
	switch ev.Name {
	case "GUILD_CREATE":
		sh.cfg.State.SetVoices(ev.Data, pos)
	case "VOICE_STATE_UPDATE":
		sh.cfg.State.Apply(ev.Name, ev.Data, pos)
	}
}

// unavailable reports whether a GUILD_DELETE is an outage, not a leave.
func unavailable(data []byte) bool {
	var d struct {
		Unavailable bool `json:"unavailable"`
	}
	_ = json.Unmarshal(data, &d)
	return d.Unavailable
}

func (sh *Shard) send(msg broker.Message, ev session.Event) {
	if err := sh.cfg.Publisher.Publish(sh.pubCtx, msg); err != nil {
		// Left unconfirmed: a restart resumes before it and Discord
		// replays it.
		sh.log.Error("event not published", "event", ev.Name, "seq", ev.Seq, "err", err)
	}
}

// handleNew handles an event of the new session before the switch.
func (sh *Shard) handleNew(ho *handover, l *line, ev session.Event) {
	ho.mu.Lock()
	defer ho.mu.Unlock()
	sh.mu.Lock()
	switch {
	case ho.switched:
		// Switched (by the burst timer) since handle looked.
		sh.mu.Unlock()
		sh.handle(l, ev)
		return
	case sh.ho != ho:
		// Aborted: the session is closing.
		t := l.track
		sh.mu.Unlock()
		t.skip(ev.Seq)
		return
	}
	sh.mu.Unlock()

	switch ev.Name {
	case "READY":
		sh.onReady(l, ev)
		return
	case "RESUMED":
		sh.tracker(l).skip(ev.Seq)
		return
	}
	now := time.Now()
	sh.mu.Lock()
	t := l.track
	if ev.Seq <= ho.lastSeq {
		// Replayed after a resume of the new session: already handled.
		sh.mu.Unlock()
		t.skip(ev.Seq)
		return
	}
	ho.lastSeq = ev.Seq
	if ev.Name == "GUILD_CREATE" && ho.burst[ev.ID] {
		// Part of the burst: state the old session already had, and that
		// the old session keeps the cache up to date with. Not fed to the
		// cache: its higher epoch would hide the old session's later
		// changes. Only who is in voice may be new.
		delete(ho.burst, ev.ID)
		ho.skipped++
		over := ho.ready && len(ho.burst) == 0
		sh.mu.Unlock()
		sh.newVoices(l, ev)
		t.skip(ev.Seq)
		if over {
			sh.switchOver(ho, "burst over")
		}
		return
	}
	ho.buf = append(ho.buf, buffered{ev: ev, fp: fingerprint(ev.Name, ev.Data), done: t.add(ev.Seq)})
	ho.buf = trimBuffer(ho.buf, now, ho.oldAt, sh.cfg.BufferWindow)
	sh.mu.Unlock()
	sh.newVoices(l, ev)
}

// trimBuffer drops the buffered events the old session has certainly
// published: received more than window ago, and at least window before
// the last event the old session handled (oldAt; both sessions stamp
// events as they read them). Under load the old session can lag: an
// event dropped before it got its own copy could be lost in the
// comparison after the switch. Past 10 windows events go regardless, so
// a stalled old session cannot grow the buffer for ever.
func trimBuffer(buf []buffered, now, oldAt time.Time, window time.Duration) []buffered {
	i := 0
	for ; i < len(buf); i++ {
		at := buf[i].ev.ReceivedAt
		if now.Sub(at) <= window || oldAt.Sub(at) < window && now.Sub(at) <= 10*window {
			break
		}
		buf[i].done()
	}
	if i == 0 {
		return buf
	}
	return append(buf[:0], buf[i:]...)
}

// switchOver makes the new session the publishing one (steps 5 to 7).
// ho.mu is held.
func (sh *Shard) switchOver(ho *handover, why string) {
	sh.mu.Lock()
	if sh.ho != ho || ho.switched {
		sh.mu.Unlock()
		return
	}
	ho.switched = true
	if ho.timer != nil {
		ho.timer.Stop()
	}
	sh.ho = nil
	old, l := sh.cur, ho.cand
	sh.cur = l
	c := &compare{old: old, new: l, o: map[string]int{}, n: map[string]int{}, held: map[string][]*held{},
		hold: l.intents&messageContentIntent != 0 && old.intents&messageContentIntent == 0 && l.intents&old.intents == old.intents}
	for _, e := range ho.old.order[anchor(ho.old.order, ho.buf):] {
		c.o[e.fp]++
	}
	var pub []buffered
	for _, b := range ho.buf {
		if c.n[b.fp]++; c.n[b.fp] <= c.o[b.fp] {
			b.done() // the old session published it
		} else {
			pub = append(pub, b)
		}
	}
	dropped := len(ho.buf) - len(pub)
	ho.buf = nil
	sh.cmp = c
	// Burst guilds still due (unavailable, or the burst timed out) are
	// still not news.
	sh.initial = ho.burst
	epoch := l.epoch
	sh.mu.Unlock()
	if sh.cfg.State != nil && l.intents&voiceIntent == 0 {
		sh.cfg.State.DropVoices(sh.cfg.ID, sh.cfg.Count)
	}
	for _, b := range pub {
		msg := sh.message(b.ev, epoch)
		msg.Confirmed = b.done
		sh.apply(b.ev, epoch)
		sh.send(msg, b.ev)
	}
	sh.step(StepSwitched)
	if sh.cfg.SaveNew != nil {
		if err := sh.cfg.SaveNew(sh.pubCtx, sh.State()); err != nil {
			sh.log.Error("saving the new session failed; it is saved again shortly", "err", err)
		}
	}
	sh.step(StepSaved)
	sh.log.Info("handover: switched", "why", why, "intents", ho.intents, "buffered_published", len(pub),
		"buffered_dropped", dropped, "burst_skipped", ho.skipped)
	var end func()
	end = func() {
		sh.mu.Lock()
		c.closing = true
		if len(c.held) > 0 {
			// Wait for the held messages to be replaced or released.
			sh.mu.Unlock()
			time.AfterFunc(sh.cfg.ContentHold, end)
			return
		}
		if sh.cmp == c {
			sh.cmp = nil
		}
		sh.mu.Unlock()
		old.sess.Close(1000)
		sh.step(StepClosed)
		sh.log.Info("handover done: old session closed")
	}
	time.AfterFunc(sh.cfg.CompareWindow, end)
	ho.finish(nil)
}

// anchor returns where the new session's events start in what the old
// session published. Both sessions get the shard's events in the same
// order, so the first buffered event that is certainly unique (a new
// message or an interaction) and that the old session published marks the
// spot: what the old session published before it, the new session never
// got. Without such an event it returns len(old), so all buffered events
// are published (when unsure, publish).
func anchor(old []fpEntry, buf []buffered) int {
	unique := func(fp string) bool {
		return strings.HasPrefix(fp, "m:MESSAGE_CREATE:") || strings.HasPrefix(fp, "i:")
	}
	at := map[string]int{}
	for i, e := range old {
		if unique(e.fp) {
			if _, ok := at[e.fp]; !ok {
				at[e.fp] = i
			}
		}
	}
	for _, b := range buf {
		if i, ok := at[b.fp]; ok && unique(b.fp) {
			return i
		}
	}
	return len(old)
}

// onReady starts a new session: a new tracker and a higher epoch, so later
// positions sort after everything the previous session published. It runs
// in event order, so events of the session still queued from before keep
// the old epoch and tracker.
func (sh *Shard) onReady(l *line, ev session.Event) {
	var ready struct {
		SessionID        string `json:"session_id"`
		ResumeGatewayURL string `json:"resume_gateway_url"`
		Guilds           []struct {
			ID string `json:"id"`
		} `json:"guilds"`
	}
	_ = json.Unmarshal(ev.Data, &ready)
	epoch := time.Now().UnixMilli()
	if sh.cfg.NextEpoch != nil {
		var err error
		if epoch, err = sh.cfg.NextEpoch(sh.pubCtx); err != nil {
			// Keep positions growing even if the store is unreachable.
			sh.log.Error("no epoch from the store; using the clock", "err", err)
			epoch = max(time.Now().UnixMilli(), sh.Epoch()+1)
		}
	}
	t := newTracker(0)
	t.skip(ev.Seq)
	sh.mu.Lock()
	l.sessionID, l.resumeURL, l.epoch, l.track = ready.SessionID, ready.ResumeGatewayURL, epoch, t
	l.guilds = len(ready.Guilds)
	ho := sh.ho
	if ho != nil && ho.cand == l {
		// The new session of a handover: wait for its burst.
		ho.ready = true
		ho.burst = map[uint64]bool{}
		if l.intents&guildsIntent != 0 {
			for _, g := range ready.Guilds {
				if id, err := strconv.ParseUint(g.ID, 10, 64); err == nil {
					ho.burst[id] = true
				}
			}
		}
		over := len(ho.burst) == 0
		if !over {
			ho.timer = time.AfterFunc(sh.cfg.BurstTimeout, func() {
				ho.mu.Lock()
				defer ho.mu.Unlock()
				sh.switchOver(ho, "burst timeout")
			})
		}
		sh.mu.Unlock()
		sh.log.Info("handover: new session ready", "session", ready.SessionID, "burst_guilds", len(ready.Guilds))
		sh.step(StepReady)
		if over {
			sh.switchOver(ho, "no burst")
		}
		return
	}
	if p := sh.pending; p != nil && l == sh.cur {
		// A successor of a split: wait for its burst; nothing is saved or
		// handed to the cache before the switch.
		var ids []uint64
		if l.intents&guildsIntent != 0 {
			for _, g := range ready.Guilds {
				if id, err := strconv.ParseUint(g.ID, 10, 64); err == nil {
					ids = append(ids, id)
				}
			}
		}
		sh.mu.Unlock()
		sh.log.Info("split: successor ready", "session", ready.SessionID, "burst_guilds", len(ids))
		sh.pendingReady(p, ids)
		return
	}
	var gap *store.ShardState
	if l == sh.cur {
		gap, sh.pendingGap = sh.pendingGap, nil
		sh.initial = map[uint64]bool{}
		if l.intents&guildsIntent != 0 {
			for _, g := range ready.Guilds {
				if id, err := strconv.ParseUint(g.ID, 10, 64); err == nil {
					sh.initial[id] = true
				}
			}
		}
	}
	sh.mu.Unlock()
	if l != sh.current() {
		return
	}
	if sh.cfg.State != nil {
		sh.cfg.State.Ready(sh.cfg.ID, sh.cfg.Count, ev.Data)
	}
	if sh.cfg.SaveNew != nil {
		if err := sh.cfg.SaveNew(sh.pubCtx, sh.State()); err != nil {
			sh.log.Error("saving the new session failed; it is saved again shortly", "err", err)
		}
	}
	if gap != nil {
		sh.announceGap(gap.SessionID, gap.Seq, "saved session not resumable")
	}
}

// guildsIntent is GUILDS: without it there is no GUILD_CREATE burst.
const (
	guildsIntent         = 1 << 0
	voiceIntent          = 1 << 7
	messageContentIntent = 1 << 15
)

// onState runs on the session's read loop and must not block.
func (sh *Shard) onState(l *line, st session.State) {
	switch st.Kind {
	case session.StateReady, session.StateResumed:
		l.connected.Store(true)
	case session.StateDisconnected, session.StateSessionLost:
		l.connected.Store(false)
	}
	if st.Kind != session.StateSessionLost {
		return
	}
	sh.mu.Lock()
	cur := l == sh.cur
	ho := sh.ho
	pend := sh.pending != nil
	sh.mu.Unlock()
	reason := "session lost"
	if st.Err != nil {
		reason = st.Err.Error()
	}
	switch {
	case cur && pend:
		go sh.failPending(fmt.Errorf("the successor's session was lost before the switch: %s", reason))
	case cur:
		go sh.announceGap(st.SessionID, sh.tracker(l).Confirmed(), reason)
	case ho != nil && ho.cand == l:
		// Logging the new session in again would spend another login.
		go sh.abort(ho, fmt.Errorf("the new session was lost before the switch: %s", reason))
	}
}

// Gap is the body of an events.gap announcement: events after Seq on the
// lost session may never be delivered.
type Gap struct {
	V          int    `json:"v"`
	Shard      int    `json:"shard"`
	ShardCount int    `json:"shardCount"`
	SessionID  string `json:"sessionId"`
	Seq        int64  `json:"seq"`
	Reason     string `json:"reason"`
	At         int64  `json:"at"`
}

func (sh *Shard) announceGap(sessionID string, seq int64, reason string) {
	sh.log.Warn("events may have been lost", "session", sessionID, "after_seq", seq, "reason", reason)
	body, _ := json.Marshal(Gap{V: ProtocolVersion, Shard: sh.cfg.ID, ShardCount: sh.cfg.Count,
		SessionID: sessionID, Seq: seq, Reason: reason, At: time.Now().UnixMilli()})
	err := sh.cfg.Publisher.Publish(sh.pubCtx, broker.Message{
		Exchange:   sh.cfg.Names.Status(),
		RoutingKey: "events.gap",
		Publishing: amqp.Publishing{
			ContentType: "application/json", DeliveryMode: amqp.Persistent, Type: "events.gap",
			Timestamp: time.Now(), Headers: amqp.Table{"x-dgw-v": int32(ProtocolVersion), "x-dgw-shard": sh.label},
			Body: body,
		},
	})
	if err != nil {
		sh.log.Error("events.gap not announced", "err", err)
	}
}

// message builds the AMQP message for an event. The body is the "d" value
// byte for byte; everything else travels in properties.
func (sh *Shard) message(ev session.Event, epoch int64) broker.Message {
	r := broker.RouteEvent(ev.Name, ev.GuildID, ev.ChannelID, ev.ID)
	return broker.Message{
		Exchange:   sh.cfg.Names.Events(),
		RoutingKey: broker.RoutingKey(ev.Name, r),
		Publishing: amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			MessageId:    ev.SessionID + ":" + strconv.FormatInt(ev.Seq, 10),
			Type:         ev.Name,
			Timestamp:    ev.ReceivedAt,
			Headers: amqp.Table{
				"x-dgw-v":     int32(ProtocolVersion),
				"x-dgw-shard": sh.label,
				"x-dgw-pos":   strconv.FormatInt(epoch, 10) + "-" + strconv.FormatInt(ev.Seq, 10),
				// AMQP timestamps hold whole seconds only.
				"x-dgw-received-ms": ev.ReceivedAt.UnixMilli(),
			},
			Body: ev.Data,
		},
	}
}
