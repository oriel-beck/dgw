// Package fakediscord is a fake Discord Gateway and REST server for tests.
//
// It covers login, heartbeats, resume with replay, intent filtering, the
// zstd-stream transport, close codes, many shards, several sessions per shard,
// login limits and GET /gateway/bot. Tests inject events with Dispatch and make
// the server misbehave with the control methods (Disconnect, SendReconnect,
// SendInvalidSession, SetHeartbeatAck, FailNextIdentify, ...).
package fakediscord

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/oriel-beck/dgw/spec"
)

// Config sets up a fake server. Zero values get the defaults noted per field.
type Config struct {
	// Token is the bot token clients must use. Default "fake-token".
	Token string
	// Shards is the shard count recommended by GET /gateway/bot. Default 1.
	Shards int
	// MinShards makes identify with fewer shards fail with 4011. Default 0.
	MinShards int
	// MaxConcurrency is the identify concurrency. Default 1.
	MaxConcurrency int
	// SessionStartTotal is the daily login budget. Default 1000.
	SessionStartTotal int
	// IdentifyInterval is the minimum time between identifies in one
	// rate-limit bucket. Default 5s.
	IdentifyInterval time.Duration
	// HeartbeatInterval is sent in Hello. Default 41.25s.
	HeartbeatInterval time.Duration
	// HeartbeatTimeout closes a connection with 4009 when no heartbeat came
	// for this long. Default 1.5 x HeartbeatInterval.
	HeartbeatTimeout time.Duration
	// ResumeWindow is how long a disconnected session stays resumable.
	// Default 2 minutes.
	ResumeWindow time.Duration
	// ReplayBuffer is the number of events kept per session for resume.
	// Default 100000.
	ReplayBuffer int
	// SendLimit events per SendWindow from a client are allowed before the
	// server closes with 4008. Default 120 per 60s.
	SendLimit  int
	SendWindow time.Duration
	// Privileged is the set of privileged intents enabled for the app.
	// Default: all of them. Set NoPrivileged to enable none.
	Privileged   uint64
	NoPrivileged bool
	// ExtraIntents are intent bits the server accepts beyond the known ones,
	// to simulate intents newer than the spec map.
	ExtraIntents uint64
	// ApplicationID and BotUserID identify the bot. Defaults 1000 and 1001.
	ApplicationID uint64
	BotUserID     uint64
	// Latency, if set, delays every payload sent on a session's connection
	// by the returned duration, keeping their order. It is called once per
	// identify or resume.
	Latency func(sessionID string, shardID int) time.Duration
	// Guilds the bot is in. Each is sent as GUILD_CREATE after READY to the
	// shard that owns it.
	Guilds []Guild
	// QueueSize is how many payloads may wait for a slow client. Default
	// 65536; tests with thousands of bots need less.
	QueueSize int
	// RawZstd sends valid zstd-stream data without compressing it, which
	// saves this server an encoder per connection (0.7 MB); the client's
	// decoder needs as much memory as with Discord.
	RawZstd bool
	// REST sets the REST API's rate limits.
	REST RESTConfig
}

// Guild is a guild the bot is in.
type Guild struct {
	ID uint64
	// Data is the GUILD_CREATE payload. If nil, a minimal guild is used. The
	// "id" field is always set.
	Data map[string]any
	// Unavailable guilds are listed in READY but never get a GUILD_CREATE,
	// as in an outage.
	Unavailable bool
	// Members is the member count, answered to opcode 8 in chunks of 1000.
	Members int
}

func (c *Config) defaults() {
	if c.Token == "" {
		c.Token = "fake-token"
	}
	if c.Shards <= 0 {
		c.Shards = 1
	}
	if c.MaxConcurrency <= 0 {
		c.MaxConcurrency = 1
	}
	if c.SessionStartTotal <= 0 {
		c.SessionStartTotal = 1000
	}
	if c.IdentifyInterval <= 0 {
		c.IdentifyInterval = 5 * time.Second
	}
	if c.HeartbeatInterval <= 0 {
		c.HeartbeatInterval = 41250 * time.Millisecond
	}
	if c.HeartbeatTimeout <= 0 {
		c.HeartbeatTimeout = c.HeartbeatInterval * 3 / 2
	}
	if c.ResumeWindow <= 0 {
		c.ResumeWindow = 2 * time.Minute
	}
	if c.ReplayBuffer <= 0 {
		c.ReplayBuffer = 100000
	}
	if c.SendLimit <= 0 {
		c.SendLimit = 120
	}
	if c.SendWindow <= 0 {
		c.SendWindow = 60 * time.Second
	}
	if c.Privileged == 0 && !c.NoPrivileged {
		c.Privileged = spec.Privileged()
	}
	if c.QueueSize <= 0 {
		c.QueueSize = 1 << 16
	}
	if c.ApplicationID == 0 {
		c.ApplicationID = 1000
	}
	if c.BotUserID == 0 {
		c.BotUserID = 1001
	}
}

// Stats counts what clients did. Read it with Server.Stats.
type Stats struct {
	Connections         int // WebSocket connections accepted
	Identifies          int // accepted identifies (each costs one login)
	IdentifyRateLimited int // identifies refused for breaking max_concurrency
	Resumes             int // successful resumes
	ResumesOffURL       int // successful resumes not made on resume_gateway_url
	FailedResumes       int // resumes answered with Invalid Session
	TokenResets         int // times the login budget ran out
	Heartbeats          int
	Commands            int // opcodes 3 and 8 received
	BadCloses           int // client closes with 1000/1001 (session ended)
}

// Command is an opcode 3 or 8 a client sent.
type Command struct {
	SessionID string
	Op        int
	Data      json.RawMessage
}

// Server is a running fake Discord.
type Server struct {
	cfg Config
	hs  *httptest.Server // nil when a Multi hosts it
	url string

	mu       sync.Mutex
	sessions map[string]*session
	// byShard indexes the sessions that may still get events by shard
	// count, then shard ID, so Dispatch does not look at every session.
	byShard      map[int]map[int][]*session
	conns        map[*conn]struct{}
	lastIdentify map[int]time.Time
	remaining    int
	privileged   uint64 // what the gateway accepts
	appPriv      uint64 // what the application flags say
	tokenReset   bool
	failNext     []int
	stats        Stats
	commands     []Command
	rest         *restState
	gs           guildStore
}

type session struct {
	id         string
	shardID    int
	shardCount int
	intents    uint64
	seq        int64
	// buf holds the latest dispatches for replay, oldest first.
	buf            []dispatch
	conn           *conn
	disconnectedAt time.Time
	invalid        bool
	presence       json.RawMessage // from identify
}

type dispatch struct {
	seq     int64
	payload []byte
}

// New starts a fake server. Close it when done.
func New(cfg Config) *Server {
	s := newServer(cfg)
	s.hs = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	s.url = s.hs.URL
	return s
}

func newServer(cfg Config) *Server {
	cfg.defaults()
	s := &Server{
		cfg:          cfg,
		sessions:     map[string]*session{},
		byShard:      map[int]map[int][]*session{},
		conns:        map[*conn]struct{}{},
		lastIdentify: map[int]time.Time{},
		remaining:    cfg.SessionStartTotal,
		privileged:   cfg.Privileged,
		appPriv:      cfg.Privileged,
		rest:         newRESTState(cfg.REST),
		gs:           guildStore{guilds: map[uint64]*guildState{}},
	}
	for _, g := range cfg.Guilds {
		s.gs.guilds[g.ID] = newGuildState(g)
	}
	return s
}

// TrimReplay forgets all but the newest keep events of every session, as
// Discord does with events a client has had for a while. A client that has
// not saved a newer resume point then cannot resume.
func (s *Server) TrimReplay(keep int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, ss := range s.sessions {
		if over := len(ss.buf) - keep; over > 0 {
			ss.buf = append(ss.buf[:0:0], ss.buf[over:]...)
		}
	}
}

// Close stops the server and drops every connection.
func (s *Server) Close() {
	s.mu.Lock()
	for c := range s.conns {
		c.ws.CloseNow()
	}
	s.mu.Unlock()
	if s.hs != nil {
		s.hs.CloseClientConnections()
		s.hs.Close()
	}
}

// URL is the REST base, such as http://127.0.0.1:1234. The API lives under
// /api/v10.
func (s *Server) URL() string { return s.url }

// GatewayURL is the URL returned by GET /gateway/bot.
func (s *Server) GatewayURL() string { return "ws" + strings.TrimPrefix(s.url, "http") }

// ResumeURL is the resume_gateway_url sent in READY.
func (s *Server) ResumeURL() string { return s.GatewayURL() + "/resume" }

// Token returns the bot token clients must use.
func (s *Server) Token() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cfg.Token
}

// SetToken replaces the bot token, as a reset in the Developer Portal does:
// the old one is rejected from now on (sessions logged in with it stay
// until they reconnect), the new one is accepted.
func (s *Server) SetToken(token string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cfg.Token, s.tokenReset = token, false
}

// ApplicationID returns the bot's application ID.
func (s *Server) ApplicationID() uint64 { return s.cfg.ApplicationID }

// SetTokenValid makes the bot token rejected (false: 401 on REST, 4004 on
// identify and resume, as after a reset in the Developer Portal) or
// accepted again (true).
func (s *Server) SetTokenValid(ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tokenReset = !ok
}

// Stats returns a copy of the counters.
func (s *Server) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stats
}

// Commands returns the opcode 3 and 8 payloads received so far.
func (s *Server) Commands() []Command {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Command(nil), s.commands...)
}

// SessionInfo describes one Gateway session.
type SessionInfo struct {
	ID         string
	ShardID    int
	ShardCount int
	Intents    uint64
	Seq        int64
	Connected  bool
	Resumable  bool
	// Presence is the presence sent with identify, if any.
	Presence json.RawMessage
}

// Sessions lists every session, ordered by shard then ID.
func (s *Server) Sessions() []SessionInfo {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	out := make([]SessionInfo, 0, len(s.sessions))
	for _, ss := range s.sessions {
		out = append(out, SessionInfo{
			ID: ss.id, ShardID: ss.shardID, ShardCount: ss.shardCount,
			Intents: ss.intents, Seq: ss.seq, Connected: ss.conn != nil,
			Resumable: s.resumableLocked(ss, now), Presence: ss.presence,
		})
	}
	sort.Slice(out, func(a, b int) bool {
		if out[a].ShardID != out[b].ShardID {
			return out[a].ShardID < out[b].ShardID
		}
		return out[a].ID < out[b].ID
	})
	return out
}

// Remaining returns the logins left in the daily budget.
func (s *Server) Remaining() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.remaining
}

// SetRemaining sets the logins left in the daily budget.
func (s *Server) SetRemaining(n int) {
	s.mu.Lock()
	s.remaining = n
	s.mu.Unlock()
}

// FailNextIdentify makes the next identify close the connection with code.
// Calls queue up.
func (s *Server) FailNextIdentify(code int) {
	s.mu.Lock()
	s.failNext = append(s.failNext, code)
	s.mu.Unlock()
}

// Disconnect closes the session's connection with the close code. Code 0
// drops the TCP connection without a close frame. Events already queued for
// the connection are sent first. The session stays resumable.
func (s *Server) Disconnect(sessionID string, code int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, err := s.connLocked(sessionID)
	if err != nil {
		return err
	}
	c.closeAfterQueue(code, "fake disconnect")
	return nil
}

// SendReconnect sends opcode 7 to the session.
func (s *Server) SendReconnect(sessionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, err := s.connLocked(sessionID)
	if err != nil {
		return err
	}
	c.enqueue([]byte(`{"op":7,"d":null}`))
	return nil
}

// SendInvalidSession sends opcode 9. If resumable is false, the session also
// becomes invalid, so a later resume fails.
func (s *Server) SendInvalidSession(sessionID string, resumable bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, err := s.connLocked(sessionID)
	if err != nil {
		return err
	}
	if !resumable {
		s.sessions[sessionID].invalid = true
	}
	c.enqueue([]byte(fmt.Sprintf(`{"op":9,"d":%t}`, resumable)))
	return nil
}

// RequestHeartbeat sends opcode 1, asking the client to heartbeat now.
func (s *Server) RequestHeartbeat(sessionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, err := s.connLocked(sessionID)
	if err != nil {
		return err
	}
	c.enqueue([]byte(`{"op":1,"d":null}`))
	return nil
}

// SetHeartbeatAck turns heartbeat ACKs for the session's connection on or
// off, simulating a zombie connection.
func (s *Server) SetHeartbeatAck(sessionID string, ack bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	c, err := s.connLocked(sessionID)
	if err != nil {
		return err
	}
	c.noAck.Store(!ack)
	return nil
}

// InvalidateSession makes later resumes of the session fail.
func (s *Server) InvalidateSession(sessionID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ss := s.sessions[sessionID]; ss != nil {
		ss.invalid = true
	}
}

func (s *Server) connLocked(sessionID string) (*conn, error) {
	ss := s.sessions[sessionID]
	if ss == nil {
		return nil, fmt.Errorf("fakediscord: no session %q", sessionID)
	}
	if ss.conn == nil {
		return nil, fmt.Errorf("fakediscord: session %q is not connected", sessionID)
	}
	return ss.conn, nil
}

func (s *Server) resumableLocked(ss *session, now time.Time) bool {
	if ss.invalid {
		return false
	}
	if ss.conn == nil && now.Sub(ss.disconnectedAt) > s.cfg.ResumeWindow {
		ss.invalid = true
		return false
	}
	return true
}

// Event is a Gateway event to dispatch.
type Event struct {
	// Name is the event name, such as MESSAGE_CREATE.
	Name string
	// GuildID routes a guild event to the shard that owns the guild.
	GuildID uint64
	// Scope defaults to guild when GuildID is set and global otherwise.
	// DM and global events go to shard 0, as on Discord.
	Scope spec.Scope
	// Data is the "d" value: json.RawMessage, []byte or anything
	// json.Marshal accepts.
	Data any
}

// Dispatch sends the event to every live session that should get it: the
// owning shard, with intents that allow it. Sessions that are disconnected
// but resumable store it for replay. It returns the number of sessions that
// got the event.
func (s *Server) Dispatch(ev Event) int {
	d, err := rawData(ev.Data)
	if err != nil {
		panic(fmt.Sprintf("fakediscord: event data: %v", err))
	}
	scope := ev.Scope
	if scope == "" {
		scope = spec.ScopeGlobal
		if ev.GuildID != 0 {
			scope = spec.ScopeGuild
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	n := 0
	for count, shards := range s.byShard {
		shard := 0
		if scope == spec.ScopeGuild {
			shard = int((ev.GuildID >> 22) % uint64(count))
		}
		list := shards[shard]
		live := list[:0]
		for _, ss := range list {
			if !s.resumableLocked(ss, now) {
				continue // dropped from the index for good
			}
			live = append(live, ss)
			if spec.Allowed(ev.Name, scope, ss.intents) {
				s.deliverLocked(ss, ev.Name, s.filterContent(ev.Name, scope, ss.intents, d))
				n++
			}
		}
		clear(list[len(live):])
		switch {
		case len(live) > 0:
			shards[shard] = live
		case list != nil:
			delete(shards, shard)
			if len(shards) == 0 {
				delete(s.byShard, count)
			}
		}
	}
	return n
}

// indexLocked adds a new session to byShard.
func (s *Server) indexLocked(ss *session) {
	m := s.byShard[ss.shardCount]
	if m == nil {
		m = map[int][]*session{}
		s.byShard[ss.shardCount] = m
	}
	m[ss.shardID] = append(m[ss.shardID], ss)
}

func (s *Server) deliverLocked(ss *session, name string, d []byte) {
	ss.seq++
	p := make([]byte, 0, len(d)+len(name)+40)
	p = append(p, `{"op":0,"s":`...)
	p = strconv.AppendInt(p, ss.seq, 10)
	p = append(p, `,"t":`...)
	p = strconv.AppendQuote(p, name)
	p = append(p, `,"d":`...)
	p = append(p, d...)
	p = append(p, '}')
	ss.buf = append(ss.buf, dispatch{seq: ss.seq, payload: p})
	if over := len(ss.buf) - s.cfg.ReplayBuffer; over > 0 {
		ss.buf = ss.buf[over:] // append copies only the kept part when it grows
	}
	if ss.conn != nil {
		ss.conn.enqueue(p)
	}
}

// filterContent empties the user-content fields of guild messages for
// sessions without MESSAGE_CONTENT, except messages by the bot or that
// mention it.
func (s *Server) filterContent(name string, scope spec.Scope, intents uint64, d []byte) []byte {
	mc, _ := spec.ByName("MESSAGE_CONTENT")
	if intents&mc.Mask() != 0 || scope != spec.ScopeGuild ||
		(name != "MESSAGE_CREATE" && name != "MESSAGE_UPDATE") {
		return d
	}
	var m map[string]json.RawMessage
	if json.Unmarshal(d, &m) != nil {
		return d
	}
	bot := strconv.FormatUint(s.cfg.BotUserID, 10)
	var author struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(m["author"], &author)
	var mentions []struct {
		ID string `json:"id"`
	}
	_ = json.Unmarshal(m["mentions"], &mentions)
	if author.ID == bot {
		return d
	}
	for _, u := range mentions {
		if u.ID == bot {
			return d
		}
	}
	for _, k := range []string{"content"} {
		if _, ok := m[k]; ok {
			m[k] = json.RawMessage(`""`)
		}
	}
	for _, k := range []string{"embeds", "attachments", "components"} {
		if _, ok := m[k]; ok {
			m[k] = json.RawMessage(`[]`)
		}
	}
	delete(m, "poll")
	out, _ := json.Marshal(m)
	return out
}

func rawData(v any) ([]byte, error) {
	switch d := v.(type) {
	case nil:
		return []byte("null"), nil
	case json.RawMessage:
		return d, nil
	case []byte:
		return d, nil
	default:
		return json.Marshal(d)
	}
}

func newSessionID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func (s *Server) serveHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		s.serveWS(w, r)
		return
	}
	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/api/v10/gateway":
		writeJSON(w, 200, map[string]any{"url": s.GatewayURL()})
	case r.Method == http.MethodGet && r.URL.Path == "/api/v10/gateway/bot":
		if !s.authorized(w, r) {
			return
		}
		s.mu.Lock()
		body := map[string]any{
			"url":    s.GatewayURL(),
			"shards": s.cfg.Shards,
			"session_start_limit": map[string]any{
				"total":           s.cfg.SessionStartTotal,
				"remaining":       s.remaining,
				"reset_after":     14400000,
				"max_concurrency": s.cfg.MaxConcurrency,
			},
		}
		s.mu.Unlock()
		writeJSON(w, 200, body)
	case r.Method == http.MethodGet && r.URL.Path == "/api/v10/applications/@me":
		if !s.authorized(w, r) {
			return
		}
		s.mu.Lock()
		flags := s.appFlags()
		s.mu.Unlock()
		writeJSON(w, 200, map[string]any{
			"id":    strconv.FormatUint(s.cfg.ApplicationID, 10),
			"name":  "fakebot",
			"flags": flags,
			"bot":   s.botUser(),
		})
	case strings.HasPrefix(r.URL.Path, "/api/v10/"):
		s.serveREST(w, r)
	default:
		writeJSON(w, 404, map[string]any{"message": "404: Not Found", "code": 0})
	}
}

// SetPrivileged enables privileged intents, as in the Developer Portal:
// the application flags and the gateway both change.
func (s *Server) SetPrivileged(mask uint64) {
	s.mu.Lock()
	s.privileged, s.appPriv = mask, mask
	s.mu.Unlock()
}

// SetAppPrivileged changes only what the application flags report, as if
// the gateway had not caught up with a Developer Portal change yet.
func (s *Server) SetAppPrivileged(mask uint64) {
	s.mu.Lock()
	s.appPriv = mask
	s.mu.Unlock()
}

// appFlags returns the application flags for the enabled privileged
// intents. s.mu is held.
func (s *Server) appFlags() uint64 {
	var f uint64
	has := func(name string) bool {
		in, _ := spec.ByName(name)
		return s.appPriv&in.Mask() != 0
	}
	if has("GUILD_PRESENCES") {
		f |= 1 << 12 // GATEWAY_PRESENCE
	}
	if has("GUILD_MEMBERS") {
		f |= 1 << 14 // GATEWAY_GUILD_MEMBERS
	}
	if has("MESSAGE_CONTENT") {
		f |= 1 << 18 // GATEWAY_MESSAGE_CONTENT
	}
	return f
}

func (s *Server) botUser() map[string]any {
	return map[string]any{
		"id":            strconv.FormatUint(s.cfg.BotUserID, 10),
		"username":      "fakebot",
		"discriminator": "0",
		"bot":           true,
	}
}

func (s *Server) authorized(w http.ResponseWriter, r *http.Request) bool {
	s.mu.Lock()
	reset, token := s.tokenReset, s.cfg.Token
	s.mu.Unlock()
	if reset || r.Header.Get("Authorization") != "Bot "+token {
		s.rest.mu.Lock()
		s.rest.stats.Unauthorized++
		s.rest.mu.Unlock()
		writeJSON(w, 401, map[string]any{"message": "401: Unauthorized", "code": 0})
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
