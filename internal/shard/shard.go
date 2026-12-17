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
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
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
	// own intents; Relogin changes them).
	Intents   uint64
	Names     broker.Names
	Publisher Publisher
	// WaitIdentify grants logins (see session.Config).
	WaitIdentify func(ctx context.Context, shardID int) error
	// Saved is the session saved by an earlier run, if any. It is resumed
	// whatever its intents; control changes them afterwards if needed.
	Saved *store.ShardState
	// NextEpoch returns the epoch for a new login. If nil, the current time
	// in milliseconds is used (tests).
	NextEpoch func(ctx context.Context) (int64, error)
	// SaveNew, if set, saves a new session before any of its events is
	// published, so a crash right after a login can still resume it.
	SaveNew func(ctx context.Context, st store.ShardState) error
	// QueueBytes bounds the events waiting to be published before the
	// session pauses (see session.Config.MaxQueueBytes). Default 8 MB.
	QueueBytes int
	// Session lets tests adjust the session config.
	Session func(*session.Config)
	Logger  *slog.Logger
}

// Shard runs one session and publishes its events.
type Shard struct {
	cfg   Config
	log   *slog.Logger
	sess  *session.Session
	label string // x-dgw-shard

	scfg session.Config // template for new sessions

	mu sync.Mutex
	// sessIntents are the intents of the current session (logged in or
	// resumed with).
	sessIntents uint64
	// next is a requested re-login; waiter is the one waiting for READY.
	next, waiter *relogin
	sessionID    string
	resumeURL    string
	intents      uint64
	epoch        int64
	track        *tracker

	connected atomic.Bool

	// pendingGap is a lost saved session, announced after the next READY.
	pendingGap *store.ShardState

	// pubCtx is cancelled when Run has given up on publishing.
	pubCtx    context.Context
	pubCancel context.CancelFunc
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
	sh := &Shard{
		cfg:   cfg,
		log:   cfg.Logger.With("shard", cfg.ID),
		label: fmt.Sprintf("%d/%d", cfg.ID, cfg.Count),
		track: newTracker(0),
	}
	sh.pubCtx, sh.pubCancel = context.WithCancel(context.Background())
	scfg := session.Config{
		Token:         cfg.Token,
		GatewayURL:    cfg.GatewayURL,
		ShardID:       cfg.ID,
		ShardCount:    cfg.Count,
		Intents:       cfg.Intents,
		WaitIdentify:  cfg.WaitIdentify,
		Handler:       sh.handle,
		OnState:       sh.onState,
		ResumeSeq:     sh.Confirmed,
		MaxQueueBytes: cfg.QueueBytes,
		Logger:        cfg.Logger,
	}
	if sv := cfg.Saved; sv != nil && sv.SessionID != "" {
		switch {
		case sv.ShardID != cfg.ID || sv.ShardCount != cfg.Count:
			sh.log.Warn("saved session is for another shard layout; logging in", "saved", fmt.Sprintf("%d/%d", sv.ShardID, sv.ShardCount))
			sh.pendingGap = sv
		default:
			sh.sessionID, sh.resumeURL, sh.intents, sh.epoch = sv.SessionID, sv.ResumeURL, sv.Intents, sv.Epoch
			sh.track = newTracker(sv.Seq)
			scfg.Resume = &session.ResumeState{SessionID: sv.SessionID, ResumeURL: sv.ResumeURL, Seq: sv.Seq, Intents: sv.Intents}
		}
	}
	sh.sessIntents = cfg.Intents
	if scfg.Resume != nil {
		sh.sessIntents = scfg.Resume.Intents
	}
	if cfg.Session != nil {
		cfg.Session(&scfg)
	}
	sh.scfg = scfg
	sh.sess = session.New(scfg)
	return sh
}

// relogin is a request to log in again with other intents.
type relogin struct {
	intents, fallback uint64
	done              chan error
}

// ErrBusy means a re-login is already in progress.
var ErrBusy = errors.New("shard: a re-login is already in progress")

// Relogin ends the session (close code 1000), announces events.gap and
// logs in with intents. It returns once the new session is ready. If
// Discord refuses the new session (4013 or 4014) the shard logs in again
// with fallback and Relogin returns the *session.CloseError.
//
// A plain close loses the events in between; milestone 7 replaces it with
// a handover.
func (sh *Shard) Relogin(ctx context.Context, intents, fallback uint64) error {
	req := &relogin{intents: intents, fallback: fallback, done: make(chan error, 1)}
	sh.mu.Lock()
	if sh.next != nil || sh.waiter != nil {
		sh.mu.Unlock()
		return ErrBusy
	}
	sh.next = req
	sess := sh.sess
	sh.mu.Unlock()
	sess.Close(1000)
	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Intents returns the intents of the current session. During a re-login
// it returns the previous ones until the new session is ready.
func (sh *Shard) Intents() uint64 {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	switch {
	case sh.next != nil:
		return sh.sessIntents // the old session is still closing
	case sh.waiter != nil:
		return sh.waiter.fallback
	}
	return sh.sessIntents
}

// startLocked replaces the session with a new login. sh.mu is held.
func (sh *Shard) startLocked(intents uint64, waiter *relogin) {
	scfg := sh.scfg
	scfg.Intents, scfg.Resume = intents, nil
	sh.sessIntents, sh.waiter = intents, waiter
	sh.sess = session.New(scfg)
}

// Run runs the session until ctx is done or Discord refuses it. When it
// returns, every received event has been handed to the publisher (or the
// drain timed out); confirms may still be outstanding.
func (sh *Shard) Run(ctx context.Context) error {
	defer sh.pubCancel()
	defer sh.connected.Store(false)
	for {
		sh.mu.Lock()
		sess := sh.sess
		sh.mu.Unlock()
		err := sess.Run(ctx)

		sh.mu.Lock()
		req, waiter := sh.next, sh.waiter
		sh.next, sh.waiter = nil, nil
		if ctx.Err() != nil {
			sh.mu.Unlock()
			for _, r := range []*relogin{req, waiter} {
				if r != nil {
					r.done <- ctx.Err()
				}
			}
			return err
		}
		switch {
		case req != nil:
			// The old session ended on request: log in with the new intents.
			oldID, oldSeq := sh.sessionID, sh.track.Confirmed()
			sh.startLocked(req.intents, req)
			sh.mu.Unlock()
			if oldID != "" {
				sh.announceGap(oldID, oldSeq, "intents changed: logged in again")
			}
			sh.log.Info("logging in with new intents", "intents", req.intents)
		case waiter != nil:
			// The new login failed before READY: go back.
			if err == nil {
				err = errors.New("session ended before READY")
			}
			sh.startLocked(waiter.fallback, nil)
			sh.mu.Unlock()
			sh.log.Error("Discord refused the new intents; logging in with the previous ones", "err", err)
			waiter.done <- err
		default:
			sh.mu.Unlock()
			return err
		}
	}
}

// Confirmed returns the current session's confirmed sequence.
func (sh *Shard) Confirmed() int64 {
	sh.mu.Lock()
	t := sh.track
	sh.mu.Unlock()
	return t.Confirmed()
}

// Epoch returns the current position epoch.
func (sh *Shard) Epoch() int64 {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return sh.epoch
}

// Connected reports whether the session is logged in or resumed and
// receiving events.
func (sh *Shard) Connected() bool { return sh.connected.Load() }

// State returns what a restart needs. SessionID is empty before the first
// login.
func (sh *Shard) State() store.ShardState {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	return store.ShardState{
		ShardID: sh.cfg.ID, ShardCount: sh.cfg.Count,
		SessionID: sh.sessionID, ResumeURL: sh.resumeURL,
		Seq: sh.track.Confirmed(), Intents: sh.intents, Epoch: sh.epoch,
	}
}

// handle runs on the session's delivery goroutine, in event order.
func (sh *Shard) handle(ev session.Event) {
	switch ev.Name {
	case "READY":
		sh.onReady(ev)
		return
	case "RESUMED":
		sh.mu.Lock()
		t := sh.track
		sh.mu.Unlock()
		t.skip(ev.Seq)
		return
	}
	sh.mu.Lock()
	t, epoch := sh.track, sh.epoch
	sh.mu.Unlock()
	msg := sh.message(ev, epoch)
	msg.Confirmed = t.add(ev.Seq)
	if err := sh.cfg.Publisher.Publish(sh.pubCtx, msg); err != nil {
		// Left unconfirmed: a restart resumes before it and Discord
		// replays it.
		sh.log.Error("event not published", "event", ev.Name, "seq", ev.Seq, "err", err)
	}
}

// onReady starts a new session: a new tracker and a higher epoch, so later
// positions sort after everything the previous session published. It runs
// in event order, so events of the old session still queued keep the old
// epoch and tracker.
func (sh *Shard) onReady(ev session.Event) {
	var ready struct {
		SessionID        string `json:"session_id"`
		ResumeGatewayURL string `json:"resume_gateway_url"`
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
	sh.sessionID, sh.resumeURL, sh.intents, sh.epoch, sh.track = ready.SessionID, ready.ResumeGatewayURL, sh.sessIntents, epoch, t
	gap := sh.pendingGap
	sh.pendingGap = nil
	waiter := sh.waiter
	sh.waiter = nil
	sh.mu.Unlock()
	if waiter != nil {
		defer func() { waiter.done <- nil }()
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

// onState runs on the session's read loop and must not block.
func (sh *Shard) onState(st session.State) {
	switch st.Kind {
	case session.StateReady, session.StateResumed:
		sh.connected.Store(true)
	case session.StateDisconnected, session.StateSessionLost:
		sh.connected.Store(false)
	}
	if st.Kind == session.StateSessionLost {
		reason := "session lost"
		if st.Err != nil {
			reason = st.Err.Error()
		}
		go sh.announceGap(st.SessionID, sh.Confirmed(), reason)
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
