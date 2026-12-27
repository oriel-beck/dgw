package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/url"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/klauspost/compress/zstd"
)

// connect runs one WebSocket connection until it ends. healthy is true if
// the connection got as far as READY or RESUMED.
func (s *Session) connect() (healthy bool, err error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-s.stop:
			cancel()
		case <-ctx.Done():
		}
	}()

	s.mu.Lock()
	rs := s.resume
	s.mu.Unlock()
	resuming := rs.SessionID != ""

	if s.cfg.WaitConnect != nil {
		if err := s.cfg.WaitConnect(ctx); err != nil {
			if s.stopping() {
				return false, errStopped
			}
			return false, stopError{fmt.Errorf("connection not permitted: %w", err)}
		}
	}
	identified := func() {}
	if !resuming && s.cfg.WaitIdentify != nil {
		done, err := s.cfg.WaitIdentify(ctx, s.cfg.ShardID)
		if err != nil {
			if s.stopping() {
				return false, errStopped
			}
			return false, stopError{fmt.Errorf("login not permitted: %w", err)}
		}
		if done != nil {
			identified = sync.OnceFunc(done)
		}
	}
	defer identified() // the attempt failed before the identify

	base := s.cfg.GatewayURL
	if resuming && rs.ResumeURL != "" {
		base = rs.ResumeURL
	}
	u, err := gatewayURL(base, !s.cfg.NoCompression)
	if err != nil {
		return false, stopError{err}
	}
	dctx, dcancel := context.WithTimeout(ctx, 30*time.Second)
	ws, _, err := websocket.Dial(dctx, u, &websocket.DialOptions{CompressionMode: websocket.CompressionDisabled})
	dcancel()
	if err != nil {
		return false, fmt.Errorf("dial: %w", err)
	}
	ws.SetReadLimit(s.cfg.ReadLimit)

	c := &wsConn{s: s, ws: ws, identified: identified}
	defer c.finish()
	defer s.live.CompareAndSwap(c, nil)

	// On a stop, close with the chosen code; Read then returns.
	go func() {
		<-ctx.Done()
		if s.stopping() {
			s.mu.Lock()
			code := s.stopCode
			s.mu.Unlock()
			c.closeWith(code, "shutting down")
		}
	}()

	return c.run(ctx, rs, resuming)
}

// wsConn is the state of one connection.
type wsConn struct {
	s  *Session
	ws *websocket.Conn

	acked atomic.Bool
	// beatAt is when the heartbeat without an ACK yet was sent, and rtt how
	// long the last ACK took. Both in nanoseconds; 0 is none.
	beatAt, rtt atomic.Int64

	beatNow chan struct{}
	// reason, if set, explains why we ended the connection ourselves.
	reason atomic.Pointer[error]
	closed atomic.Bool

	sessionID string
	// identified releases the login permit once the identify is sent.
	identified func()
}

func (c *wsConn) setReason(err error) { c.reason.CompareAndSwap(nil, &err) }

// closeWith sends a close frame without waiting for the handshake.
func (c *wsConn) closeWith(code int, reason string) {
	if c.closed.Swap(true) {
		return
	}
	go c.ws.Close(websocket.StatusCode(code), reason)
}

// finish closes the connection if nothing else did. It uses ShutdownCode,
// which keeps the session resumable.
func (c *wsConn) finish() { c.closeWith(ShutdownCode, "reconnecting") }

func (c *wsConn) run(ctx context.Context, rs ResumeState, resuming bool) (healthy bool, err error) {
	s := c.s
	r := newPayloadReader(c.ws, !s.cfg.NoCompression)
	defer r.close()

	// Hello.
	helloTimer := time.AfterFunc(s.cfg.HelloTimeout, func() {
		c.setReason(errors.New("no Hello received"))
		c.ws.CloseNow()
	})
	raw, err := r.next()
	helloTimer.Stop()
	if err != nil {
		return false, c.readErr(err)
	}
	env, err := parseEnvelope(raw)
	if err != nil || env.Op != 10 {
		return false, fmt.Errorf("expected Hello, got %q", truncate(raw))
	}
	var hello struct {
		HeartbeatInterval int64 `json:"heartbeat_interval"`
	}
	if err := json.Unmarshal(env.D, &hello); err != nil || hello.HeartbeatInterval <= 0 {
		return false, fmt.Errorf("bad Hello: %q", truncate(raw))
	}
	interval := time.Duration(hello.HeartbeatInterval) * time.Millisecond

	c.acked.Store(true)
	c.beatNow = make(chan struct{}, 1)
	go c.heartbeat(ctx, interval)

	if resuming {
		seq := s.lastSeq.Load()
		if s.cfg.ResumeSeq != nil {
			seq = s.cfg.ResumeSeq()
		}
		s.lastSeq.Store(seq)
		c.sessionID = rs.SessionID
		err = c.send(ctx, 6, map[string]any{"token": s.cfg.Token, "session_id": rs.SessionID, "seq": seq})
	} else {
		s.lastSeq.Store(0)
		err = c.send(ctx, 2, c.identifyData())
		c.identified()
	}
	if err != nil {
		return false, c.readErr(err)
	}

	for {
		raw, err := r.next()
		if err != nil {
			return healthy, c.readErr(err)
		}
		env, err := parseEnvelope(raw)
		if err != nil {
			s.log.Warn("skipping malformed payload", "err", err, "payload", truncate(raw))
			continue
		}
		switch env.Op {
		case 0:
			if env.HasSeq {
				s.lastSeq.Store(env.Seq)
			}
			switch env.T {
			case "READY":
				if err := c.onReady(env); err != nil {
					return healthy, err
				}
				healthy = true
			case "RESUMED":
				healthy = true
				s.live.Store(c)
				s.log.Info("session resumed", "session", c.sessionID, "seq", env.Seq)
				s.state(State{Kind: StateResumed, SessionID: c.sessionID, ResumeURL: rs.ResumeURL, Intents: rs.Intents, Seq: env.Seq})
			}
			g, ch, id := routingIDs(env.D)
			queued := s.q.push(Event{
				Name: env.T, Seq: env.Seq, Data: env.D, Raw: raw,
				GuildID: g, ChannelID: ch, ID: id,
				SessionID: c.sessionID, ReceivedAt: time.Now(),
			})
			if queued > s.cfg.MaxQueueBytes {
				s.log.Warn("event queue full; pausing the connection", "queued_bytes", queued)
				return healthy, errBackpressure
			}
		case 1:
			select {
			case c.beatNow <- struct{}{}:
			default:
			}
		case 7:
			return healthy, errReconnect
		case 9:
			return healthy, invalidSession{resumable: string(env.D) == "true"}
		case 11:
			c.acked.Store(true)
			if at := c.beatAt.Swap(0); at != 0 {
				c.rtt.Store(max(time.Now().UnixNano()-at, 1))
			}
		default:
			s.log.Debug("ignoring opcode", "op", env.Op)
		}
	}
}

func (c *wsConn) onReady(env envelope) error {
	s := c.s
	var ready struct {
		SessionID        string `json:"session_id"`
		ResumeGatewayURL string `json:"resume_gateway_url"`
	}
	if err := json.Unmarshal(env.D, &ready); err != nil || ready.SessionID == "" {
		return fmt.Errorf("bad READY: %v", err)
	}
	c.sessionID = ready.SessionID
	st := ResumeState{SessionID: ready.SessionID, ResumeURL: ready.ResumeGatewayURL, Seq: env.Seq, Intents: s.cfg.Intents}
	s.mu.Lock()
	s.resume = st
	s.mu.Unlock()
	// Live before the state is announced: whoever reacts to StateReady
	// can send at once.
	s.live.Store(c)
	s.log.Info("session ready", "session", st.SessionID, "intents", st.Intents)
	s.state(State{Kind: StateReady, SessionID: st.SessionID, ResumeURL: st.ResumeURL, Intents: st.Intents, Seq: env.Seq})
	return nil
}

func (c *wsConn) identifyData() map[string]any {
	s := c.s
	d := map[string]any{
		"token":   s.cfg.Token,
		"intents": s.cfg.Intents,
		"properties": map[string]string{
			"os": runtime.GOOS, "browser": "dgw", "device": "dgw",
		},
		"shard": []int{s.cfg.ShardID, s.cfg.ShardCount},
	}
	if s.cfg.Presence != nil {
		d["presence"] = s.cfg.Presence
	}
	if s.cfg.PresenceFunc != nil {
		if p := s.cfg.PresenceFunc(); p != nil {
			d["presence"] = p
		}
	}
	return d
}

// heartbeat sends heartbeats until ctx ends. A heartbeat whose ACK has not
// arrived by the next one marks the connection a zombie and drops it.
func (c *wsConn) heartbeat(ctx context.Context, interval time.Duration) {
	timer := time.NewTimer(time.Duration(rand.Float64() * float64(interval)))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-c.beatNow:
			// Requested by Discord: beat now, without the ACK check.
			if err := c.beat(ctx); err != nil {
				return
			}
			continue
		case <-timer.C:
		}
		if !c.acked.Swap(false) {
			c.s.log.Warn("heartbeat not acknowledged; reconnecting")
			c.setReason(errZombie)
			// Drop without a close frame: the session stays resumable.
			c.closed.Store(true)
			c.ws.CloseNow()
			return
		}
		if err := c.beat(ctx); err != nil {
			return
		}
		timer.Reset(interval)
	}
}

func (c *wsConn) beat(ctx context.Context) error {
	var seq any
	if n := c.s.lastSeq.Load(); n > 0 {
		seq = n
	}
	// A second heartbeat before the ACK keeps the first one's time: the
	// next ACK answers the first.
	c.beatAt.CompareAndSwap(0, time.Now().UnixNano())
	return c.send(ctx, 1, seq)
}

func (c *wsConn) send(ctx context.Context, op int, d any) error {
	b, err := json.Marshal(struct {
		Op int `json:"op"`
		D  any `json:"d"`
	}{op, d})
	if err != nil {
		return err
	}
	wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return c.ws.Write(wctx, websocket.MessageText, b)
}

// readErr turns a read error into the reason the connection ended.
func (c *wsConn) readErr(err error) error {
	if r := c.reason.Load(); r != nil {
		return *r
	}
	if c.s.stopping() {
		return errStopped
	}
	if code := websocket.CloseStatus(err); code != -1 {
		var ce websocket.CloseError
		reason := ""
		if errors.As(err, &ce) {
			reason = ce.Reason
		}
		return &CloseError{Code: int(code), Reason: reason}
	}
	return err
}

func gatewayURL(base string, zstdStream bool) (string, error) {
	u, err := url.Parse(base)
	if err != nil {
		return "", fmt.Errorf("bad gateway URL: %w", err)
	}
	q := u.Query()
	q.Set("v", "10")
	q.Set("encoding", "json")
	if zstdStream {
		q.Set("compress", "zstd-stream")
	} else {
		q.Del("compress")
	}
	u.RawQuery = q.Encode()
	if u.Path == "" {
		u.Path = "/"
	}
	return u.String(), nil
}

func truncate(b []byte) string {
	if len(b) > 200 {
		return string(b[:200]) + "..."
	}
	return string(b)
}

// payloadReader returns one Gateway payload per call. With zstd-stream the
// whole connection is one zstd stream and each WebSocket message holds the
// compressed bytes of exactly one payload.
type payloadReader struct {
	ws  *websocket.Conn
	fr  *frameReader
	dec *zstd.Decoder
	jd  *json.Decoder
}

func newPayloadReader(ws *websocket.Conn, zstdStream bool) *payloadReader {
	r := &payloadReader{ws: ws}
	if zstdStream {
		r.fr = &frameReader{ws: ws}
		dec, err := zstd.NewReader(r.fr, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxWindow(1<<27))
		if err != nil {
			panic(err) // only fails on bad options
		}
		r.dec = dec
		r.jd = json.NewDecoder(dec)
	}
	return r
}

func (r *payloadReader) next() ([]byte, error) {
	if r.dec == nil {
		_, b, err := r.ws.Read(context.Background())
		return b, err
	}
	var raw json.RawMessage
	if err := r.jd.Decode(&raw); err != nil {
		if r.fr.err != nil {
			return nil, r.fr.err
		}
		return nil, fmt.Errorf("zstd stream: %w", err)
	}
	return raw, nil
}

func (r *payloadReader) close() {
	if r.dec != nil {
		r.dec.Close()
	}
}

// frameReader reads WebSocket messages as one byte stream.
type frameReader struct {
	ws  *websocket.Conn
	cur []byte
	err error
}

func (f *frameReader) Read(p []byte) (int, error) {
	for len(f.cur) == 0 {
		_, b, err := f.ws.Read(context.Background())
		if err != nil {
			f.err = err
			return 0, io.ErrUnexpectedEOF
		}
		f.cur = b
	}
	n := copy(p, f.cur)
	f.cur = f.cur[n:]
	return n, nil
}
