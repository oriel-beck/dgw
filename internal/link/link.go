// Package link serves TRANSPORT=gateway: instances connect to dgw with one
// WebSocket (GET /dgw/v1/gateway) instead of to RabbitMQ. It carries the
// same control requests and replies, and the events of the queues a reply
// lists. One connection can register any number of bots.
//
// The frames are JSON text messages, described in spec/gateway.schema.json.
package link

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"github.com/oriel-beck/dgw/internal/membroker"
)

// Path is where the front serves the gateway.
const Path = "/dgw/v1/gateway"

// Version is the hello frame's v.
const Version = 1

// Error codes of the error frame (spec/errors.json).
const (
	CodeBadRequest    = "BAD_REQUEST"
	CodeQueueNotYours = "QUEUE_NOT_ALLOWED"
)

// Request is one control request.
type Request struct {
	Body []byte
	// Conn identifies the connection, for Send and Grant.
	Conn string
	ID   string
	// From is the client's address, Private whether tokens may travel on
	// the connection (TLS, or a private network).
	From    string
	Private bool
}

// Config configures a Server.
type Config struct {
	Broker *membroker.Broker
	// Request is called for every control request, on the connection's
	// read goroutine: answer with Send.
	Request func(Request)
	// PingInterval is how often clients get a ping frame (default 15s); a
	// connection that is silent for three of them is closed.
	PingInterval time.Duration
	// GrantTimeout closes a connection that has not registered a bot by
	// then. Default 60s.
	GrantTimeout time.Duration
	Logger       *slog.Logger
}

// Server accepts instances' connections.
type Server struct {
	cfg  Config
	log  *slog.Logger
	next atomic.Uint64

	mu      sync.Mutex
	conns   map[string]*conn
	stopped bool
}

// New creates a server.
func New(cfg Config) *Server {
	if cfg.PingInterval <= 0 {
		cfg.PingInterval = 15 * time.Second
	}
	if cfg.GrantTimeout <= 0 {
		cfg.GrantTimeout = time.Minute
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Server{cfg: cfg, log: cfg.Logger.With("component", "link"), conns: map[string]*conn{}}
}

// Connections is how many instances are connected.
func (s *Server) Connections() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

var errGone = errors.New("link: the instance is no longer connected")

func (s *Server) conn(id string) *conn {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.conns[id]
}

// Send sends a reply, or a message that follows one (typ
// GUILD_MEMBERS_CHUNK), to a connection.
func (s *Server) Send(_ context.Context, connID, id, typ string, body []byte) error {
	c := s.conn(connID)
	if c == nil {
		return errGone
	}
	b := append(make([]byte, 0, len(body)+len(id)+48), `{"op":"reply","id":`...)
	b = appendString(b, id)
	if typ != "" {
		b = append(b, `,"t":`...)
		b = appendString(b, typ)
	}
	b = append(b, `,"d":`...)
	b = append(append(b, body...), '}')
	c.control(b)
	return nil
}

// Grant lets a connection consume the queues of the bot in namespace, and
// sends it the bot's status announcements. app is the application ID, key
// the hash of the bot key the instance has (see Revoke).
func (s *Server) Grant(connID, namespace string, app uint64, key [32]byte) {
	if c := s.conn(connID); c != nil {
		c.grant(namespace, app, key)
	}
}

// Revoke ends what connections were granted with a bot key that no longer
// works.
func (s *Server) Revoke(keys ...[32]byte) {
	s.mu.Lock()
	conns := make([]*conn, 0, len(s.conns))
	for _, c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	for _, c := range conns {
		c.revoke(keys)
	}
}

// Close closes every connection: clients reconnect.
func (s *Server) Close() {
	s.mu.Lock()
	s.stopped = true
	conns := make([]*conn, 0, len(s.conns))
	for _, c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	var wg sync.WaitGroup
	for _, c := range conns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c.end(websocket.StatusServiceRestart, "dgw is stopping")
			<-c.done
		}()
	}
	wg.Wait()
}

// ServeHTTP accepts a connection and serves it until it ends.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{CompressionMode: websocket.CompressionDisabled})
	if err != nil {
		return // Accept answered
	}
	ws.SetReadLimit(1 << 20)
	from, private := origin(r)
	ctx, cancel := context.WithCancel(context.Background())
	c := &conn{s: s, ws: ws, id: strconv.FormatUint(s.next.Add(1), 10), from: from, private: private,
		ctx: ctx, cancel: cancel, wake: make(chan struct{}, 1), done: make(chan struct{}),
		grants: map[string]*grant{}, consumers: map[string]*consumer{}}
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		cancel()
		_ = ws.Close(websocket.StatusServiceRestart, "dgw is stopping")
		return
	}
	s.conns[c.id] = c
	s.mu.Unlock()
	s.log.Info("instance connected", "conn", c.id, "from", from)
	c.serve()
	s.mu.Lock()
	delete(s.conns, c.id)
	s.mu.Unlock()
	close(c.done)
}

// origin returns the client's address and whether its connection may carry
// tokens. Behind a reverse proxy on a private address the forwarded
// headers count.
func origin(r *http.Request) (from string, private bool) {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	if r.TLS != nil {
		return host, true
	}
	if !isPrivate(host) {
		return host, false
	}
	if f := r.Header.Values("X-Forwarded-For"); len(f) > 0 {
		hops := strings.Split(f[len(f)-1], ",")
		host = strings.TrimSpace(hops[len(hops)-1])
	}
	return host, isPrivate(host) || strings.EqualFold(r.Header.Get("X-Forwarded-Proto"), "https")
}

func isPrivate(host string) bool {
	ip := net.ParseIP(host)
	return ip != nil && (ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast())
}

// appendString appends s as a JSON string.
func appendString(b []byte, s string) []byte {
	for i := range len(s) {
		if c := s[i]; c < 0x20 || c >= 0x7f || c == '"' || c == '\\' {
			q, _ := json.Marshal(s)
			return append(b, q...)
		}
	}
	return append(append(append(b, '"'), s...), '"')
}
