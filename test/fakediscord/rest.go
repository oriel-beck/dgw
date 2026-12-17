package fakediscord

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// RESTConfig sets the fake REST API's rate limits.
type RESTConfig struct {
	// GlobalPerSecond is the global limit for bot-token requests. Default 50.
	GlobalPerSecond int
	// BucketLimit requests per BucketWindow are allowed per route and major
	// parameter (channel, guild or webhook). Defaults 5 per second.
	BucketLimit  int
	BucketWindow time.Duration
	// Delay is added before every REST response (tests use it to keep
	// requests in flight).
	Delay time.Duration
}

func (c *RESTConfig) defaults() {
	if c.GlobalPerSecond <= 0 {
		c.GlobalPerSecond = 50
	}
	if c.BucketLimit <= 0 {
		c.BucketLimit = 5
	}
	if c.BucketWindow <= 0 {
		c.BucketWindow = time.Second
	}
}

// RESTRequest is a REST call the fake received (only those that passed the
// token check and the rate limits, plus injected failures).
type RESTRequest struct {
	Method, Path string
	Route        string // method, template and major parameter
	Header       http.Header
	Body         []byte
	At           time.Time
	// Status is what the fake answered.
	Status int
}

// RESTStats counts REST outcomes.
type RESTStats struct {
	Requests      int // answered with a 2xx or an injected status
	Unauthorized  int // 401 for a bad token
	Limited       int // 429 from the bucket or global limits
	GlobalLimited int
	Injected      int // injected statuses (FailNextREST)
}

type restState struct {
	cfg     RESTConfig
	mu      sync.Mutex
	buckets map[string]*fakeBucket
	second  int64 // unix second of the global window
	global  int   // bot-token requests in that second
	reqs    []RESTRequest
	stats   RESTStats
	inject  []injected
	nextID  int
}

type fakeBucket struct {
	count   int
	resetAt time.Time
}

type injected struct {
	route  string // "" = any route
	status int
}

func newRESTState(cfg RESTConfig) *restState {
	cfg.defaults()
	return &restState{cfg: cfg, buckets: map[string]*fakeBucket{}}
}

// RESTRequests returns the recorded REST calls.
func (s *Server) RESTRequests() []RESTRequest {
	s.rest.mu.Lock()
	defer s.rest.mu.Unlock()
	return append([]RESTRequest(nil), s.rest.reqs...)
}

// RESTStats returns the REST counters.
func (s *Server) RESTStats() RESTStats {
	s.rest.mu.Lock()
	defer s.rest.mu.Unlock()
	return s.rest.stats
}

// FailNextREST makes the next request whose route contains match (any
// route if empty) get status instead of being handled. For 429 the body
// says retry_after 0.1s with scope "user". The request is recorded.
func (s *Server) FailNextREST(match string, status int) {
	s.rest.mu.Lock()
	s.rest.inject = append(s.rest.inject, injected{match, status})
	s.rest.mu.Unlock()
}

// route returns the rate-limit route of a path: the method, the path with
// IDs replaced by ":id" except the major parameter (the ID after channels,
// guilds or webhooks, and a webhook's token), and whether the route needs
// no bot token (interaction callbacks and webhooks with a token).
func route(method, path string) (key string, ownToken bool, interaction bool) {
	parts := strings.Split(strings.Trim(strings.TrimPrefix(path, "/api/v10"), "/"), "/")
	for i, p := range parts {
		if i > 0 {
			switch parts[i-1] {
			case "channels", "guilds", "webhooks":
				continue // major parameter
			}
			if i > 1 && parts[i-2] == "webhooks" {
				continue // webhook token
			}
			if i > 1 && parts[i-2] == "interactions" {
				parts[i] = ":token"
				continue
			}
		}
		if _, err := strconv.ParseUint(p, 10, 64); err == nil {
			parts[i] = ":id"
		}
	}
	interaction = len(parts) == 4 && parts[0] == "interactions" && parts[3] == "callback"
	ownToken = interaction || (len(parts) >= 3 && parts[0] == "webhooks")
	return method + " /" + strings.Join(parts, "/"), ownToken, interaction
}

func (s *Server) serveREST(w http.ResponseWriter, r *http.Request) {
	rs := s.rest
	body, err := io.ReadAll(r.Body)
	if err != nil {
		writeJSON(w, 400, map[string]any{"message": "bad body", "code": 0})
		return
	}
	if d := rs.cfg.Delay; d > 0 {
		time.Sleep(d)
	}
	key, ownToken, interaction := route(r.Method, r.URL.Path)
	if !ownToken && !s.authorized(w, r) {
		rs.mu.Lock()
		rs.stats.Unauthorized++
		rs.mu.Unlock()
		return
	}
	now := time.Now()
	rs.mu.Lock()
	rec := RESTRequest{Method: r.Method, Path: r.URL.Path, Route: key, Header: r.Header.Clone(), Body: body, At: now}

	for i, inj := range rs.inject {
		if inj.route == "" || strings.Contains(key, inj.route) {
			rs.inject = append(rs.inject[:i], rs.inject[i+1:]...)
			rs.stats.Injected++
			rec.Status = inj.status
			rs.reqs = append(rs.reqs, rec)
			rs.mu.Unlock()
			if inj.status == 429 {
				write429(w, 0.1, "user", false)
				return
			}
			writeJSON(w, inj.status, map[string]any{"message": fmt.Sprintf("%d: injected", inj.status), "code": 0})
			return
		}
	}

	// Global limit, except interaction callbacks and webhooks with a token.
	if !ownToken {
		if sec := now.Unix(); sec != rs.second {
			rs.second, rs.global = sec, 0
		}
		if rs.global >= rs.cfg.GlobalPerSecond {
			rs.stats.Limited++
			rs.stats.GlobalLimited++
			after := float64(time.Unix(rs.second+1, 0).Sub(now)) / float64(time.Second)
			rs.mu.Unlock()
			write429(w, after, "global", true)
			return
		}
		rs.global++
	}
	if !interaction {
		b := rs.buckets[key]
		if b == nil || !now.Before(b.resetAt) {
			b = &fakeBucket{resetAt: now.Add(rs.cfg.BucketWindow)}
			rs.buckets[key] = b
		}
		h := w.Header()
		sum := sha256.Sum256([]byte(templateOf(key)))
		h.Set("X-RateLimit-Bucket", hex.EncodeToString(sum[:8]))
		h.Set("X-RateLimit-Limit", strconv.Itoa(rs.cfg.BucketLimit))
		resetAfter := float64(b.resetAt.Sub(now)) / float64(time.Second)
		h.Set("X-RateLimit-Reset-After", strconv.FormatFloat(resetAfter, 'f', 3, 64))
		h.Set("X-RateLimit-Reset", strconv.FormatFloat(float64(b.resetAt.UnixMilli())/1000, 'f', 3, 64))
		if b.count >= rs.cfg.BucketLimit {
			rs.stats.Limited++
			h.Set("X-RateLimit-Remaining", "0")
			rs.mu.Unlock()
			write429(w, resetAfter, "user", false)
			return
		}
		b.count++
		h.Set("X-RateLimit-Remaining", strconv.Itoa(rs.cfg.BucketLimit-b.count))
	}
	rs.stats.Requests++
	rs.nextID++
	id := rs.nextID
	status := 200
	if interaction {
		status = 204
	}
	rec.Status = status
	rs.reqs = append(rs.reqs, rec)
	rs.mu.Unlock()
	if status == 204 {
		w.WriteHeader(204)
		return
	}
	writeJSON(w, status, map[string]any{"id": strconv.Itoa(id), "route": key, "bytes": len(body)})
}

// templateOf drops the major parameter, so routes of different channels
// share a bucket hash, as on Discord.
func templateOf(key string) string {
	parts := strings.Split(key, "/")
	for i := 1; i < len(parts); i++ {
		switch parts[i-1] {
		case "channels", "guilds", "webhooks":
			parts[i] = ":major"
		}
	}
	return strings.Join(parts, "/")
}

func write429(w http.ResponseWriter, after float64, scope string, global bool) {
	h := w.Header()
	h.Set("Retry-After", strconv.Itoa(int(after+0.999)))
	h.Set("X-RateLimit-Scope", scope)
	if global {
		h.Set("X-RateLimit-Global", "true")
	}
	writeJSON(w, 429, map[string]any{"message": "You are being rate limited.", "retry_after": after, "global": global})
}
