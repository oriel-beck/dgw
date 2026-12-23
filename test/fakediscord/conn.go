package fakediscord

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/klauspost/compress/zstd"

	"github.com/oriel-beck/dgw/spec"
)

// outItem is one entry in a connection's write queue: a payload, or a close.
type outItem struct {
	payload []byte
	at      time.Time // when it was queued
	close   bool
	code    int // 0 with close = drop without a close frame
	reason  string
}

type conn struct {
	s        *Server
	ws       *websocket.Conn
	zstd     bool
	onResume bool // connected on resume_gateway_url

	out       chan outItem
	done      chan struct{}
	closeOnce sync.Once
	// serverClosed is set when the server ended the connection, so the
	// client's echoed close code is not taken as its own.
	serverClosed atomic.Bool
	noAck        atomic.Bool
	lastBeat     atomic.Int64 // unix nanos

	session *session     // guarded by Server.mu
	latency atomic.Int64 // delivery delay in nanoseconds (Config.Latency)
	sends   []time.Time  // read loop only
}

func (s *Server) serveWS(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	compress := q.Get("compress")
	if compress != "" && compress != "zstd-stream" {
		http.Error(w, "unsupported compress", http.StatusBadRequest)
		return
	}
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{CompressionMode: websocket.CompressionDisabled})
	if err != nil {
		return
	}
	ws.SetReadLimit(1 << 20)
	c := &conn{
		s:        s,
		ws:       ws,
		zstd:     compress == "zstd-stream",
		onResume: strings.HasPrefix(r.URL.Path, "/resume"),
		out:      make(chan outItem, s.cfg.QueueSize),
		done:     make(chan struct{}),
	}
	c.lastBeat.Store(time.Now().UnixNano())

	s.mu.Lock()
	s.conns[c] = struct{}{}
	s.stats.Connections++
	s.mu.Unlock()

	go c.writer()
	go c.watchdog()

	if v := q.Get("v"); v != "" && v != "10" {
		c.closeAfterQueue(4012, "Invalid API version")
	} else if enc := q.Get("encoding"); enc != "" && enc != "json" {
		c.closeAfterQueue(4002, "Decode error")
	} else {
		c.enqueue([]byte(fmt.Sprintf(`{"op":10,"s":null,"t":null,"d":{"heartbeat_interval":%d}}`,
			s.cfg.HeartbeatInterval.Milliseconds())))
	}

	code := c.readLoop()

	close(c.done)
	s.mu.Lock()
	delete(s.conns, c)
	if ss := c.session; ss != nil && ss.conn == c {
		ss.conn = nil
		ss.disconnectedAt = time.Now()
		if !c.serverClosed.Load() && (code == websocket.StatusNormalClosure || code == websocket.StatusGoingAway) {
			ss.invalid = true
			s.stats.BadCloses++
		}
	}
	s.mu.Unlock()
	ws.CloseNow()
}

// enqueue queues a payload. A client too slow to drain 65536 queued payloads
// is dropped.
func (c *conn) enqueue(p []byte) {
	select {
	case c.out <- outItem{payload: p, at: time.Now()}:
	default:
		c.serverClosed.Store(true)
		c.ws.CloseNow()
	}
}

// closeAfterQueue closes the connection once the queued payloads are sent.
func (c *conn) closeAfterQueue(code int, reason string) {
	c.serverClosed.Store(true)
	select {
	case c.out <- outItem{close: true, code: code, reason: reason}:
	default:
		c.ws.CloseNow()
	}
}

// rawZstd writes a zstd stream without compressing: one frame of raw
// blocks (RFC 8878, section 3.1.1). It declares Discord's 256 KiB window,
// so the client's decoder needs its usual buffers.
type rawZstd struct{ started bool }

func (z *rawZstd) append(b, payload []byte) []byte {
	if !z.started {
		z.started = true
		// Magic number, no frame options, window log 18.
		b = append(b, 0x28, 0xb5, 0x2f, 0xfd, 0, (18-10)<<3)
	}
	for len(payload) > 0 {
		n := min(len(payload), 128<<10)
		h := uint32(n) << 3 // not the last block, type 0 (raw)
		b = append(b, byte(h), byte(h>>8), byte(h>>16))
		b = append(b, payload[:n]...)
		payload = payload[n:]
	}
	return b
}

func (c *conn) writer() {
	var (
		buf bytes.Buffer
		enc *zstd.Encoder
		raw *rawZstd
	)
	if c.zstd && c.s.cfg.RawZstd {
		raw = &rawZstd{}
	} else if c.zstd {
		// Discord's settings: level 6, window log 18 (256 KiB), from
		// https://discord.com/blog/how-discord-reduced-websocket-traffic-by-40-percent.
		// The window decides what each session costs the client.
		enc, _ = zstd.NewWriter(&buf, zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(1<<18),
			zstd.WithEncoderLevel(zstd.EncoderLevelFromZstd(6)))
		defer enc.Close()
	}
	for {
		var it outItem
		select {
		case it = <-c.out:
		case <-c.done:
			return
		}
		if it.close {
			c.closeOnce.Do(func() {
				if it.code == 0 {
					c.ws.CloseNow()
					return
				}
				// Close waits for the client's reply; don't block the queue.
				go c.ws.Close(websocket.StatusCode(it.code), it.reason)
			})
			return
		}
		if d := time.Duration(c.latency.Load()); d > 0 {
			// Payloads keep their order: each waits for the ones before.
			select {
			case <-time.After(time.Until(it.at.Add(d))):
			case <-c.done:
				return
			}
		}
		typ, data := websocket.MessageText, it.payload
		if raw != nil {
			typ, data = websocket.MessageBinary, raw.append(nil, it.payload)
		}
		if enc != nil {
			buf.Reset()
			if _, err := enc.Write(it.payload); err != nil {
				c.ws.CloseNow()
				return
			}
			if err := enc.Flush(); err != nil {
				c.ws.CloseNow()
				return
			}
			typ, data = websocket.MessageBinary, buf.Bytes()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err := c.ws.Write(ctx, typ, data)
		cancel()
		if err != nil {
			c.ws.CloseNow()
			return
		}
	}
}

// watchdog closes the connection with 4009 when heartbeats stop.
func (c *conn) watchdog() {
	tick := time.NewTicker(c.s.cfg.HeartbeatInterval / 4)
	defer tick.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-tick.C:
			last := time.Unix(0, c.lastBeat.Load())
			if time.Since(last) > c.s.cfg.HeartbeatTimeout {
				// 4009 means the session is gone: clients must identify.
				c.s.mu.Lock()
				if c.session != nil {
					c.session.invalid = true
				}
				c.s.mu.Unlock()
				c.closeAfterQueue(4009, "Session timed out")
				return
			}
		}
	}
}

type inbound struct {
	Op int             `json:"op"`
	D  json.RawMessage `json:"d"`
}

// readLoop handles client payloads until the connection ends. It returns the
// close code the client sent, or -1.
func (c *conn) readLoop() websocket.StatusCode {
	for {
		_, data, err := c.ws.Read(context.Background())
		if err != nil {
			return websocket.CloseStatus(err)
		}
		if c.rateLimited() {
			c.closeAfterQueue(4008, "Rate limited")
			continue
		}
		var p inbound
		if err := json.Unmarshal(data, &p); err != nil {
			c.closeAfterQueue(4002, "Decode error")
			continue
		}
		switch p.Op {
		case 1:
			c.lastBeat.Store(time.Now().UnixNano())
			c.s.mu.Lock()
			c.s.stats.Heartbeats++
			c.s.mu.Unlock()
			if !c.noAck.Load() {
				c.enqueue([]byte(`{"op":11,"s":null,"t":null,"d":null}`))
			}
		case 2:
			c.identify(p.D)
		case 6:
			c.resume(p.D)
		case 3, 4, 8, 31, 43:
			c.s.mu.Lock()
			ss := c.session
			if ss != nil && (p.Op == 3 || p.Op == 8) {
				c.s.stats.Commands++
				c.s.commands = append(c.s.commands, Command{SessionID: ss.id, Op: p.Op, Data: append(json.RawMessage(nil), p.D...)})
				if p.Op == 8 {
					c.s.memberChunksLocked(ss, p.D)
				}
			}
			c.s.mu.Unlock()
			if ss == nil {
				c.closeAfterQueue(4003, "Not authenticated")
			}
		default:
			c.closeAfterQueue(4001, "Unknown opcode")
		}
	}
}

// rateLimited records one client payload and reports whether the client has
// gone over the send limit.
func (c *conn) rateLimited() bool {
	now := time.Now()
	cut := now.Add(-c.s.cfg.SendWindow)
	i := 0
	for i < len(c.sends) && c.sends[i].Before(cut) {
		i++
	}
	c.sends = append(c.sends[i:], now)
	return len(c.sends) > c.s.cfg.SendLimit
}

type identifyData struct {
	Token    string          `json:"token"`
	Intents  *uint64         `json:"intents"`
	Shard    []int           `json:"shard"`
	Presence json.RawMessage `json:"presence"`
}

func (c *conn) identify(raw json.RawMessage) {
	s := c.s
	var d identifyData
	if err := json.Unmarshal(raw, &d); err != nil {
		c.closeAfterQueue(4002, "Decode error")
		return
	}
	shardID, shardCount := 0, 1
	if len(d.Shard) == 2 {
		shardID, shardCount = d.Shard[0], d.Shard[1]
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case c.session != nil:
		c.closeAfterQueue(4005, "Already authenticated")
		return
	case s.tokenReset || d.Token != s.cfg.Token:
		c.closeAfterQueue(4004, "Authentication failed")
		return
	case d.Intents == nil || *d.Intents&^(spec.Known()|s.cfg.ExtraIntents) != 0:
		c.closeAfterQueue(4013, "Invalid intent(s)")
		return
	case *d.Intents&spec.Privileged()&^s.privileged != 0:
		c.closeAfterQueue(4014, "Disallowed intent(s)")
		return
	case len(d.Shard) != 0 && (len(d.Shard) != 2 || shardCount < 1 || shardID < 0 || shardID >= shardCount):
		c.closeAfterQueue(4010, "Invalid shard")
		return
	case shardCount < s.cfg.MinShards:
		c.closeAfterQueue(4011, "Sharding required")
		return
	}
	if len(s.failNext) > 0 {
		code := s.failNext[0]
		s.failNext = s.failNext[1:]
		c.closeAfterQueue(code, "fake identify failure")
		return
	}
	now := time.Now()
	bucket := shardID % s.cfg.MaxConcurrency
	if last, ok := s.lastIdentify[bucket]; ok && now.Sub(last) < s.cfg.IdentifyInterval {
		s.stats.IdentifyRateLimited++
		c.enqueue([]byte(`{"op":9,"s":null,"t":null,"d":false}`))
		return
	}
	if s.remaining <= 0 {
		// Going over the daily budget ends every session and resets the token.
		s.tokenReset = true
		s.stats.TokenResets++
		for other := range s.conns {
			other.closeAfterQueue(4004, "Authentication failed")
		}
		for _, ss := range s.sessions {
			ss.invalid = true
		}
		return
	}
	s.lastIdentify[bucket] = now
	s.remaining--
	s.stats.Identifies++

	ss := &session{id: newSessionID(), shardID: shardID, shardCount: shardCount, intents: *d.Intents, conn: c,
		presence: d.Presence}
	s.sessions[ss.id] = ss
	s.indexLocked(ss)
	c.session = ss
	c.setLatency(ss)

	var unavailable []map[string]any
	var mine []Guild
	for _, g := range s.guildList() {
		if int((g.ID>>22)%uint64(shardCount)) == shardID {
			mine = append(mine, g)
			unavailable = append(unavailable, map[string]any{"id": strconv.FormatUint(g.ID, 10), "unavailable": true})
		}
	}
	if unavailable == nil {
		unavailable = []map[string]any{}
	}
	ready, _ := json.Marshal(map[string]any{
		"v":                  10,
		"user":               s.botUser(),
		"guilds":             unavailable,
		"session_id":         ss.id,
		"resume_gateway_url": s.ResumeURL(),
		"shard":              []int{shardID, shardCount},
		"application":        map[string]any{"id": strconv.FormatUint(s.cfg.ApplicationID, 10), "flags": s.appFlags()},
	})
	s.deliverLocked(ss, "READY", ready)
	if spec.Allowed("GUILD_CREATE", spec.ScopeGuild, ss.intents) {
		for _, g := range mine {
			if g.Unavailable {
				continue
			}
			s.deliverLocked(ss, "GUILD_CREATE", s.guildPayload(g.ID))
		}
	}
}

type resumeData struct {
	Token     string `json:"token"`
	SessionID string `json:"session_id"`
	Seq       *int64 `json:"seq"`
}

func (c *conn) resume(raw json.RawMessage) {
	s := c.s
	var d resumeData
	if err := json.Unmarshal(raw, &d); err != nil {
		c.closeAfterQueue(4002, "Decode error")
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if c.session != nil {
		c.closeAfterQueue(4005, "Already authenticated")
		return
	}
	if s.tokenReset || d.Token != s.cfg.Token {
		c.closeAfterQueue(4004, "Authentication failed")
		return
	}
	ss := s.sessions[d.SessionID]
	if ss == nil || !s.resumableLocked(ss, time.Now()) {
		s.stats.FailedResumes++
		c.enqueue([]byte(`{"op":9,"s":null,"t":null,"d":false}`))
		return
	}
	var seq int64
	if d.Seq != nil {
		seq = *d.Seq
	}
	if seq > ss.seq {
		c.closeAfterQueue(4007, "Invalid seq")
		return
	}
	// The events after seq must still be in the replay buffer.
	if len(ss.buf) > 0 && ss.buf[0].seq > seq+1 {
		s.stats.FailedResumes++
		ss.invalid = true
		c.enqueue([]byte(`{"op":9,"s":null,"t":null,"d":false}`))
		return
	}
	// A resume on another connection takes the session over. Assumption to
	// confirm against real Discord (PLAN.md, "Assumptions to confirm").
	if old := ss.conn; old != nil {
		old.session = nil
		old.closeAfterQueue(4000, "Session resumed elsewhere")
	}
	ss.conn = c
	c.session = ss
	c.setLatency(ss)
	s.stats.Resumes++
	if !c.onResume {
		s.stats.ResumesOffURL++
	}
	for _, e := range ss.buf {
		if e.seq > seq {
			c.enqueue(e.payload)
		}
	}
	s.deliverLocked(ss, "RESUMED", []byte(`{}`))
}

// setLatency applies Config.Latency to the connection. Server.mu is held.
func (c *conn) setLatency(ss *session) {
	if f := c.s.cfg.Latency; f != nil {
		c.latency.Store(int64(f(ss.id, ss.shardID)))
	}
}
