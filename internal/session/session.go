// Package session runs one Discord Gateway session for one shard: login,
// heartbeats, resume and reconnects.
//
// It reads only op, s, t and the routing IDs of each payload and hands the
// event data on as the original bytes. Events go through an in-memory queue
// to the handler, so a slow handler never delays heartbeats. The caller
// chooses the sequence number a resume starts from (see Config.ResumeSeq),
// so events not yet safely stored are replayed by Discord.
package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

// ShutdownCode is the close code used when the session stops but should stay
// resumable. Any code except 1000 and 1001 keeps a Discord session alive.
const ShutdownCode = 4200

// Config configures a Session.
type Config struct {
	// Token is the bot token, without the "Bot " prefix.
	Token string
	// GatewayURL is the "url" from GET /gateway/bot.
	GatewayURL string
	// ShardID and ShardCount select the shard. ShardCount 0 means 1.
	ShardID, ShardCount int
	// Intents for a new login. A resume keeps the intents the session
	// logged in with.
	Intents uint64
	// NoCompression turns off the zstd-stream transport.
	NoCompression bool
	// Presence is an optional initial presence for identify.
	Presence any
	// PresenceFunc, if set, is asked at every identify and wins over
	// Presence unless it returns nil.
	PresenceFunc func() json.RawMessage

	// Resume, if set, makes the first connection resume this session.
	Resume *ResumeState
	// ResumeSeq returns the sequence number to resume from. If nil, the last
	// received sequence is used.
	ResumeSeq func() int64
	// WaitIdentify is called before every login and must block until a
	// login is allowed (max_concurrency, daily budget). If it returns an
	// error the session stops with it. Otherwise the session calls done
	// once, right after the identify is sent or when the attempt fails
	// before that: Discord counts the interval between logins from when
	// they arrive, not from when the connection was opened.
	WaitIdentify func(ctx context.Context, shardID int) (done func(), err error)
	// WaitConnect, if set, is called before every connection, resume or
	// login, and must block until one is allowed (in a cluster: while the
	// worker holds a valid lease for the shard). If it returns an error
	// the session stops with it.
	WaitConnect func(ctx context.Context) error

	// Handler receives every dispatch in order, on one goroutine.
	Handler func(Event)
	// OnState is told about connection changes. It is called from the read
	// loop and must not block.
	OnState func(State)

	// MaxQueueBytes bounds the events waiting for the handler. Above it the
	// session closes the connection (resumable) and reconnects once the
	// queue has drained to half. Default 64 MB.
	MaxQueueBytes int
	// DrainTimeout bounds how long Run waits for the handler to finish
	// queued events after stopping. Default 10s.
	DrainTimeout time.Duration
	// MinBackoff and MaxBackoff bound the wait between failed connection
	// attempts. Defaults 1s and 60s.
	MinBackoff, MaxBackoff time.Duration
	// HelloTimeout bounds the wait for Hello. Default 20s.
	HelloTimeout time.Duration
	// ReadLimit is the largest payload accepted. Default 128 MB.
	ReadLimit int64

	Logger *slog.Logger
}

func (c *Config) defaults() {
	if c.ShardCount <= 0 {
		c.ShardCount = 1
	}
	if c.MaxQueueBytes <= 0 {
		c.MaxQueueBytes = 64 << 20
	}
	if c.DrainTimeout <= 0 {
		c.DrainTimeout = 10 * time.Second
	}
	if c.MinBackoff <= 0 {
		c.MinBackoff = time.Second
	}
	if c.MaxBackoff <= 0 {
		c.MaxBackoff = 60 * time.Second
	}
	if c.HelloTimeout <= 0 {
		c.HelloTimeout = 20 * time.Second
	}
	if c.ReadLimit <= 0 {
		c.ReadLimit = 128 << 20
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

// ResumeState is what a resume needs.
type ResumeState struct {
	SessionID string
	ResumeURL string
	Seq       int64
	// Intents the session logged in with. A resume cannot change them.
	Intents uint64
}

// Event is one dispatch (opcode 0).
type Event struct {
	Name string
	Seq  int64
	// Data is the "d" value, byte for byte. It is a sub-slice of Raw.
	Data []byte
	// Raw is the whole payload.
	Raw []byte
	// Routing IDs from the top level of Data; 0 when absent.
	GuildID, ChannelID, ID uint64
	// SessionID is the Discord session the event arrived on.
	SessionID  string
	ReceivedAt time.Time
}

// StateKind says what happened to the connection.
type StateKind int

const (
	// StateReady: a new session logged in (READY received).
	StateReady StateKind = iota + 1
	// StateResumed: a session resumed (RESUMED received).
	StateResumed
	// StateDisconnected: the connection ended. Err says why.
	StateDisconnected
	// StateSessionLost: the session can no longer be resumed; the next
	// connection logs in again and events in between are lost.
	StateSessionLost
)

func (k StateKind) String() string {
	switch k {
	case StateReady:
		return "ready"
	case StateResumed:
		return "resumed"
	case StateDisconnected:
		return "disconnected"
	case StateSessionLost:
		return "session_lost"
	}
	return fmt.Sprintf("StateKind(%d)", int(k))
}

// State describes a connection change.
type State struct {
	Kind      StateKind
	SessionID string
	ResumeURL string
	Intents   uint64
	Seq       int64
	Err       error
}

// CloseError is a close code sent by Discord.
type CloseError struct {
	Code   int
	Reason string
}

func (e *CloseError) Error() string {
	return fmt.Sprintf("gateway closed with %d (%s)", e.Code, e.Reason)
}

// Fatal reports whether Discord says not to reconnect after this code.
func (e *CloseError) Fatal() bool { return FatalCode(e.Code) }

// FatalCode reports whether a close code means "don't reconnect": bad token,
// invalid shard, sharding required, invalid API version, invalid or
// disallowed intents.
func FatalCode(code int) bool {
	switch code {
	case 4004, 4010, 4011, 4012, 4013, 4014:
		return true
	}
	return false
}

// NewSessionCode reports whether a close code ends the session, so the next
// connection must log in again: invalid seq and session timed out.
func NewSessionCode(code int) bool { return code == 4007 || code == 4009 }

// Session is one Gateway session. Create it with New and start it with Run.
type Session struct {
	cfg Config
	log *slog.Logger
	q   *queue

	mu       sync.Mutex
	resume   ResumeState // SessionID empty: log in
	stopCode int

	lastSeq atomic.Int64
	// live is the connection while it is logged in or resumed.
	live    atomic.Pointer[wsConn]
	stop    chan struct{}
	stopped sync.Once
}

// New creates a session.
func New(cfg Config) *Session {
	cfg.defaults()
	s := &Session{
		cfg:      cfg,
		log:      cfg.Logger.With("shard", cfg.ShardID),
		q:        newQueue(),
		stop:     make(chan struct{}),
		stopCode: ShutdownCode,
	}
	if cfg.Resume != nil {
		s.resume = *cfg.Resume
		s.lastSeq.Store(cfg.Resume.Seq)
	}
	return s
}

// State returns what a later resume needs. Seq is the last received
// sequence; callers that save state should save their confirmed sequence
// instead.
func (s *Session) State() ResumeState {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.resume
	st.Seq = s.lastSeq.Load()
	return st
}

// QueuedBytes returns the size of the events waiting for the handler.
func (s *Session) QueuedBytes() int { return s.q.size() }

// Latency returns how long Discord took to acknowledge the last heartbeat of
// the live connection. It is 0 without a connection and until its first ACK,
// which comes up to one heartbeat interval (about 41 s) after the connect.
func (s *Session) Latency() time.Duration {
	c := s.live.Load()
	if c == nil {
		return 0
	}
	return time.Duration(c.rtt.Load())
}

// ErrNotConnected means the session has no live connection now.
var ErrNotConnected = errors.New("session: not connected")

// Send sends a command: opcode 3 (presence update) or 8 (request guild
// members). Discord closes a connection that sends more than 120 payloads a
// minute, heartbeats included: callers must limit commands.
func (s *Session) Send(ctx context.Context, op int, d json.RawMessage) error {
	if op != 3 && op != 8 {
		return fmt.Errorf("session: opcode %d is not a command", op)
	}
	c := s.live.Load()
	if c == nil {
		return ErrNotConnected
	}
	return c.send(ctx, op, d)
}

// Close stops the session with the close code. ShutdownCode keeps it
// resumable; 1000 ends it on Discord's side. Run then returns.
func (s *Session) Close(code int) {
	s.mu.Lock()
	s.stopCode = code
	s.mu.Unlock()
	s.stopped.Do(func() { close(s.stop) })
}

// Run connects and keeps the session alive until ctx is done, Close is
// called or Discord sends a fatal close code. On a stop it closes the
// connection (with ShutdownCode unless Close chose another), waits up to
// DrainTimeout for the handler to finish queued events and returns nil. On a
// fatal close it returns a *CloseError.
func (s *Session) Run(ctx context.Context) error {
	returned := make(chan struct{})
	defer close(returned)
	go func() {
		select {
		case <-ctx.Done():
			s.Close(ShutdownCode)
		case <-s.stop:
		case <-returned:
		}
	}()
	delivered := make(chan struct{})
	go s.deliver(delivered)

	err := s.loop()

	s.q.close()
	select {
	case <-delivered:
	case <-time.After(s.cfg.DrainTimeout):
		s.log.Warn("handler did not drain the event queue in time", "queued_bytes", s.q.size())
	}
	return err
}

func (s *Session) deliver(done chan<- struct{}) {
	defer close(done)
	for {
		ev, ok := s.q.pop()
		if !ok {
			return
		}
		if s.cfg.Handler != nil {
			s.cfg.Handler(ev)
		}
	}
}

func (s *Session) stopping() bool {
	select {
	case <-s.stop:
		return true
	default:
		return false
	}
}

// Errors that end one connection and say how to continue.
var (
	errReconnect    = errors.New("discord asked to reconnect")
	errZombie       = errors.New("heartbeat not acknowledged")
	errBackpressure = errors.New("event queue full")
	errStopped      = errors.New("stopped")
)

// stopError ends Run with the wrapped error.
type stopError struct{ err error }

func (e stopError) Error() string { return e.err.Error() }
func (e stopError) Unwrap() error { return e.err }

// invalidSessionDelay is how long to wait after Invalid Session. Discord
// asks for a random 1-5 seconds. Tests shorten it.
var invalidSessionDelay = func() time.Duration { return time.Second + rand.N(4*time.Second) }

// invalidSession is an Invalid Session (op 9).
type invalidSession struct{ resumable bool }

func (e invalidSession) Error() string {
	return fmt.Sprintf("invalid session (resumable: %t)", e.resumable)
}

func (s *Session) loop() error {
	failures := 0
	for {
		if s.stopping() {
			return nil
		}
		healthy, err := s.connect()
		if s.stopping() {
			return nil
		}
		s.mu.Lock()
		sid := s.resume.SessionID
		s.mu.Unlock()
		s.state(State{Kind: StateDisconnected, SessionID: sid, Seq: s.lastSeq.Load(), Err: err})

		var ce *CloseError
		var inv invalidSession
		var se stopError
		wait := time.Duration(0)
		switch {
		case errors.As(err, &se):
			s.log.Error("session stopped", "err", se.err)
			return se.err
		case errors.As(err, &ce) && ce.Fatal():
			s.log.Error("gateway refused the session", "code", ce.Code, "reason", ce.Reason)
			return ce
		case errors.As(err, &ce) && NewSessionCode(ce.Code):
			s.loseSession(err)
		case errors.As(err, &inv):
			// Discord: wait 1-5 seconds before identifying again.
			wait = invalidSessionDelay()
			if !inv.resumable {
				s.loseSession(err)
			}
		case errors.Is(err, errBackpressure):
			s.q.waitBelow(s.cfg.MaxQueueBytes/2, s.stop)
		}

		if healthy {
			failures = 0
		} else if !errors.As(err, &inv) {
			failures++
			wait = max(wait, s.backoff(failures))
		}
		if wait > 0 {
			s.log.Info("reconnecting", "in", wait.Round(time.Millisecond), "err", err)
			select {
			case <-time.After(wait):
			case <-s.stop:
				return nil
			}
		} else {
			s.log.Info("reconnecting", "err", err)
		}
	}
}

func (s *Session) backoff(failures int) time.Duration {
	d := s.cfg.MinBackoff << min(failures-1, 16)
	if d > s.cfg.MaxBackoff || d <= 0 {
		d = s.cfg.MaxBackoff
	}
	// Full jitter in the upper half.
	return d/2 + rand.N(d/2+1)
}

// loseSession forgets the session so the next connection logs in.
func (s *Session) loseSession(err error) {
	s.mu.Lock()
	had := s.resume.SessionID != ""
	old := s.resume
	s.resume = ResumeState{}
	s.mu.Unlock()
	if had {
		s.log.Warn("session lost; logging in again", "session", old.SessionID, "err", err)
		s.state(State{Kind: StateSessionLost, SessionID: old.SessionID, Seq: s.lastSeq.Load(), Err: err})
	}
}

func (s *Session) state(st State) {
	if s.cfg.OnState != nil {
		s.cfg.OnState(st)
	}
}
