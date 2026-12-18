package control

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/spec"
)

// Intent policies (INTENT_POLICY).
const (
	PolicyAuto    = "auto"
	PolicyApprove = "approve"
	PolicyLocked  = "locked"
)

// AutoCostShare is the share of the daily login total a change may cost
// under the auto policy without approval.
const AutoCostShare = 0.05

// ReserveShare is the share of the daily total always kept, if that is
// more than one login per shard.
const ReserveShare = 0.20

// Store keys.
const (
	keyPending  = "intents.pending"
	keyApproval = "intents.approval"
)

// Fleet is the shards, seen from control.
type Fleet interface {
	// ShardIntents returns the intents of each shard's session, by shard
	// ID. While the shard count doubles, the IDs are those of shards of
	// both counts.
	ShardIntents() map[int]uint64
	// Handover moves shard id to a session with intents, without a gap.
	// If Discord refuses them the shard keeps its session and Handover
	// returns the *session.CloseError.
	Handover(ctx context.Context, id int, intents uint64) error
}

// Budget is Discord's login budget (GET /gateway/bot session_start_limit).
type Budget struct {
	Total, Remaining int
	ResetAfter       time.Duration
	MaxConcurrency   int
}

// Pending is a change waiting for approval, as saved for dgw intents.
type Pending struct {
	Intents      uint64    `json:"intents"`
	Names        []string  `json:"names"`
	Adds         []string  `json:"adds"`
	Shards       []int     `json:"shards"`
	Cost         int       `json:"cost"`
	EstimatedSec int       `json:"estimatedSeconds"`
	Total        int       `json:"total"`
	Remaining    int       `json:"remaining"`
	Reason       string    `json:"reason"`
	Created      time.Time `json:"created"`
}

// Approval is written by dgw intents approve.
type Approval struct {
	Intents  uint64    `json:"intents"`
	Approved time.Time `json:"approved"`
}

// plan is one change: log these shards in with intents.
type plan struct {
	intents uint64
	shards  []int
	current map[int]uint64 // each shard's intents before the change
	created time.Time
}

// outcome reports a finished change attempt to the control loop.
type outcome struct {
	plan     plan
	applied  bool
	approval *Pending // approval needed
	budget   bool     // not enough logins left; try again later
	blocked  uint64   // intents Discord refused
	err      error
}

// intentState is control's view of the intents; owned by the loop.
type intentState struct {
	blocked uint64
	// After Discord refuses an intent the application flags enable, it is
	// retried no sooner than unblockAfter; backoff doubles each time.
	unblockAfter time.Time
	backoff      time.Duration
	lastGrow     time.Time // when the desired intents last grew
	pendingSince time.Time // when a change first became necessary
	changing     bool
	awaiting     *Pending // waiting for approval
	retryAt      time.Time
	lastDesired  uint64
	lastAnnounce string
}

// desired is the union of the baseline and every service's intents,
// without those Discord refused.
func (s *Server) desired() uint64 {
	d := s.cfg.Intents
	for _, sv := range s.services {
		d |= sv.Intents
	}
	return d &^ s.intents.blocked
}

// Desired returns the intents a new login should use. Call it before Run
// (the gateway uses it for first logins); the loop owns the state after.
func (s *Server) Desired() uint64 { return s.desired() }

// DesiredNow returns the desired intents as of the loop's last tick; safe
// from any goroutine (cluster control saves them for the workers).
func (s *Server) DesiredNow() uint64 { return s.desiredNow.Load() }

// activeAll returns the intents every shard has.
func (s *Server) activeAll() uint64 {
	if s.cfg.Fleet == nil {
		return s.cfg.Intents
	}
	all := ^uint64(0)
	shards := s.cfg.Fleet.ShardIntents()
	if len(shards) == 0 {
		return 0
	}
	for _, in := range shards {
		all &= in
	}
	return all
}

// statusFor fills in the intents part of a reply for instance intents.
func (s *Server) statusFor(r *Reply, want uint64) {
	missing := want &^ s.activeAll()
	r.MissingIntents = orEmpty(intentNames(missing))
	r.BlockedIntents = orEmpty(intentNames(want & s.intents.blocked))
	switch {
	case missing == 0:
		r.Status = StatusActive
	case s.intents.awaiting != nil && missing&^s.intents.awaiting.Intents == 0:
		r.Status = StatusApprovalNeeded
	default:
		r.Status = StatusPending
	}
}

// allowed returns the intents registrations may ask for.
func (s *Server) allowed() uint64 {
	if s.cfg.Allowed != 0 {
		return s.cfg.Allowed
	}
	return spec.Known()&^spec.Privileged() | s.appPriv
}

// Allowed returns the intents registrations may ask for now.
func (s *Server) Allowed() uint64 { return s.allowed() }

// refreshApp reads the application's privileged intents and unblocks
// refused ones that are now enabled.
func (s *Server) refreshApp(ctx context.Context) error {
	if s.cfg.AppIntents == nil {
		return nil
	}
	s.appChecked = s.now()
	cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	priv, err := s.cfg.AppIntents(cctx)
	if err != nil {
		return err
	}
	if priv != s.appPriv {
		s.log.Info("the application's privileged intents changed", "enabled", intentNames(priv))
	}
	s.appPriv = priv
	st := &s.intents
	if retry := st.blocked & priv; retry != 0 && !s.now().Before(st.unblockAfter) {
		st.blocked &^= retry
		s.log.Info("the Developer Portal now enables refused intents; adding them", "intents", intentNames(retry))
		s.noteDesired()
	}
	return nil
}

// recheckApp reads the application flags again if a registration would be
// refused for privileged intents and they were not read recently.
func (s *Server) recheckApp(ctx context.Context, want uint64) {
	bad := (want&^s.allowed() | want&s.intents.blocked) & spec.Privileged()
	if bad == 0 || s.cfg.AppIntents == nil || s.now().Sub(s.appChecked) < s.cfg.AppCheckMin {
		return
	}
	if err := s.refreshApp(ctx); err != nil {
		s.log.Warn("reading the application's privileged intents failed", "err", err)
	}
}

// checkIntents decides whether a registration's intents may be used.
func (s *Server) checkIntents(ctx context.Context, want uint64) *rejection {
	s.recheckApp(ctx, want)
	if bad := want &^ s.allowed(); bad != 0 {
		rej := reject(CodeIntentNotAllowed, "not allowed (ALLOWED_INTENTS; privileged intents must be enabled in the Developer Portal)")
		rej.missing = intentNames(bad)
		return rej
	}
	if bad := want & s.intents.blocked; bad != 0 {
		rej := reject(CodeIntentNotAllowed, "Discord refused these intents; enable them in the Developer Portal (dgw notices within a minute)")
		rej.missing = intentNames(bad)
		return rej
	}
	if s.cfg.Policy == PolicyLocked {
		if bad := want &^ s.activeAll(); bad != 0 {
			rej := reject(CodeIntentNotAllowed, "INTENT_POLICY=locked: only active intents can be used")
			rej.missing = intentNames(bad)
			return rej
		}
	}
	return nil
}

// noteDesired records growth of the desired intents, for the debounce.
func (s *Server) noteDesired() {
	d := s.desired()
	s.desiredNow.Store(d)
	if d&^s.intents.lastDesired != 0 {
		s.intents.lastGrow = s.now()
	}
	s.intents.lastDesired = d
}

// evaluate runs on each tick: it starts a change when one is due.
func (s *Server) evaluate(ctx context.Context) {
	s.desiredNow.Store(s.desired())
	st := &s.intents
	if s.cfg.Fleet == nil || st.changing {
		return
	}
	now := s.now()
	desired := s.desired()
	current := s.cfg.Fleet.ShardIntents()
	var shards []int
	for id, in := range current {
		if desired&^in != 0 {
			shards = append(shards, id)
		}
	}
	slices.Sort(shards)
	if len(shards) == 0 {
		if st.awaiting != nil || !st.pendingSince.IsZero() {
			st.awaiting, st.pendingSince = nil, time.Time{}
			s.savePending(ctx, nil)
		}
		return
	}
	if st.pendingSince.IsZero() {
		st.pendingSince = now
	}
	if now.Before(st.retryAt) {
		return
	}
	if now.Sub(st.lastGrow) < s.cfg.ChangeDelay && now.Sub(st.pendingSince) < s.cfg.ChangeDelayMax {
		return
	}
	approved := false
	if a := st.awaiting; a != nil {
		approved = s.approved(ctx, a) && desired&^a.Intents == 0
		if !approved && a.Intents == desired && sameInts(a.Shards, shards) {
			return // still waiting for the operator
		}
	}
	p := plan{intents: desired, shards: shards, current: current, created: now}
	st.changing = true
	go func() { s.results <- s.change(ctx, p, approved) }()
}

// approved reports whether an operator approved the pending change.
func (s *Server) approved(ctx context.Context, p *Pending) bool {
	b, ok, err := s.cfg.Store.LoadValue(ctx, keyApproval)
	if err != nil || !ok {
		return false
	}
	var a Approval
	if json.Unmarshal(b, &a) != nil {
		return false
	}
	return p.Intents&^a.Intents == 0 && !a.Approved.Before(p.Created)
}

// change checks the policy and the budget, then logs the shards in again:
// one first, the rest after it worked. It runs in its own goroutine and
// only talks to the fleet, Discord and the store.
func (s *Server) change(ctx context.Context, p plan, approved bool) outcome {
	out := outcome{plan: p}
	b, err := s.cfg.Budget(ctx)
	if err != nil {
		out.err, out.budget = fmt.Errorf("reading the login budget: %w", err), true
		return out
	}
	cost := len(p.shards)
	reserve := max(len(p.current), int(math.Ceil(ReserveShare*float64(b.Total))))
	var added uint64
	for _, id := range p.shards {
		added |= p.intents &^ p.current[id]
	}
	pending := &Pending{Intents: p.intents, Names: intentNames(p.intents), Adds: intentNames(added),
		Shards: p.shards, Cost: cost, EstimatedSec: estimate(cost, b.MaxConcurrency, s.cfg.IdentifyInterval),
		Total: b.Total, Remaining: b.Remaining, Created: p.created}
	if !approved {
		switch {
		case s.cfg.Policy == PolicyApprove:
			pending.Reason = "INTENT_POLICY=approve"
		case float64(cost) > AutoCostShare*float64(b.Total):
			pending.Reason = fmt.Sprintf("costs %d logins, more than %d%% of the daily %d", cost, int(AutoCostShare*100), b.Total)
		}
		if pending.Reason != "" {
			out.approval = pending
			return out
		}
	}
	if b.Remaining-cost < reserve {
		out.budget = true
		out.err = fmt.Errorf("%d logins left, %d needed, %d kept in reserve; waiting for the reset in %s",
			b.Remaining, cost, reserve, b.ResetAfter.Round(time.Second))
		return out
	}

	// One shard first: if Discord refuses the intents, stop there.
	first := p.shards[0]
	if err := s.cfg.Fleet.Handover(ctx, first, p.intents); err != nil {
		var ce *session.CloseError
		if errors.As(err, &ce) && (ce.Code == 4013 || ce.Code == 4014) {
			out.blocked = refused(added, ce.Code)
		}
		out.err = err
		return out
	}
	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
	)
	for _, id := range p.shards[1:] {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Logins wait for their permit inside the session.
			if err := s.cfg.Fleet.Handover(ctx, id, p.intents); err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("shard %d: %w", id, err))
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	out.err = errors.Join(errs...)
	out.applied = out.err == nil
	return out
}

// refused guesses which added intents Discord refused: privileged ones for
// 4014, unknown bits for 4013; all added ones if that finds none.
func refused(added uint64, code int) uint64 {
	var bad uint64
	if code == 4014 {
		bad = added & spec.Privileged()
	} else {
		bad = added &^ spec.Known()
	}
	if bad == 0 {
		bad = added
	}
	return bad
}

// finish handles a change attempt's outcome on the control loop.
func (s *Server) finish(ctx context.Context, ch statusPublisher, o outcome) {
	st := &s.intents
	st.changing = false
	switch {
	case o.applied:
		s.log.Info("intents changed", "intents", spec.Names(o.plan.intents), "shards", len(o.plan.shards))
		st.awaiting, st.pendingSince = nil, time.Time{}
		s.savePending(ctx, nil)
		s.announce(ctx, ch, "intents.active", map[string]any{"intents": intentNames(o.plan.intents)})
	case o.approval != nil:
		if st.awaiting == nil || st.awaiting.Intents != o.approval.Intents {
			s.log.Warn("an intent change waits for approval (dgw intents approve)",
				"intents", o.approval.Names, "cost", o.approval.Cost, "reason", o.approval.Reason)
			s.announce(ctx, ch, "intents.approval_needed", o.approval)
		}
		st.awaiting = o.approval
		s.savePending(ctx, o.approval)
	case o.blocked != 0:
		st.blocked |= o.blocked
		st.pendingSince = time.Time{}
		// If the flags already enable them, the gateway has not caught up
		// with the Developer Portal: wait longer each time.
		if o.blocked&s.appPriv != 0 {
			st.backoff = min(max(2*st.backoff, s.cfg.AppRefresh), s.cfg.BlockBackoffMax)
		} else {
			st.backoff = 0
		}
		st.unblockAfter = s.now().Add(st.backoff)
		s.log.Error("Discord refused intents; they are retried once the Developer Portal enables them",
			"blocked", intentNames(o.blocked), "retry_after", st.backoff, "err", o.err)
		s.announce(ctx, ch, "intents.blocked", map[string]any{"intents": intentNames(o.blocked), "reason": o.err.Error()})
	default:
		// Budget, or a shard failed: try again later.
		st.retryAt = s.now().Add(s.cfg.ChangeRetry)
		s.log.Warn("intent change postponed", "err", o.err, "retry_in", s.cfg.ChangeRetry)
	}
}

func (s *Server) savePending(ctx context.Context, p *Pending) {
	b := []byte("null")
	if p != nil {
		b, _ = json.Marshal(p)
	}
	if err := s.cfg.Store.SaveValue(ctx, keyPending, b); err != nil {
		s.log.Error("saving the pending intent change failed", "err", err)
	}
}

// statusPublisher publishes status announcements (an *amqp.Channel).
type statusPublisher interface {
	PublishWithContext(ctx context.Context, exchange, key string, mandatory, immediate bool, msg amqp.Publishing) error
}

func (s *Server) announce(ctx context.Context, ch statusPublisher, key string, body any) {
	if ch == nil {
		return
	}
	b, _ := json.Marshal(map[string]any{"v": Version, "type": key, "at": s.now().UnixMilli(), "data": body})
	pctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := ch.PublishWithContext(pctx, s.cfg.Bot.Names.Status(), key, false, false, amqp.Publishing{
		ContentType: "application/json", Type: key, Body: b,
	}); err != nil {
		s.log.Warn("announcing failed", "type", key, "err", err)
	}
}

// estimate is how long logging cost shards in takes, in seconds.
func estimate(cost, maxConcurrency int, interval time.Duration) int {
	maxConcurrency = max(maxConcurrency, 1)
	rounds := (cost + maxConcurrency - 1) / maxConcurrency
	return int((time.Duration(rounds) * interval).Seconds())
}

func sameInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// LoadPending returns the change waiting for approval, if any.
func LoadPending(ctx context.Context, st interface {
	LoadValue(context.Context, string) ([]byte, bool, error)
}) (*Pending, error) {
	b, ok, err := st.LoadValue(ctx, keyPending)
	if err != nil || !ok {
		return nil, err
	}
	var p *Pending
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}

// Approve records an operator's approval of intents.
func Approve(ctx context.Context, st interface {
	SaveValue(context.Context, string, []byte) error
}, intents uint64, at time.Time) error {
	b, _ := json.Marshal(Approval{Intents: intents, Approved: at})
	return st.SaveValue(ctx, keyApproval, b)
}
