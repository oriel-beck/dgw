package fakediscord

import (
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
)

// Multi serves the REST API of several fake bots on one address, as
// Discord does: each request goes to the server whose current bot token it
// carries (after SetToken, the new one). Each server's gateway URL stays
// its own. Requests with an unknown token get 401.
type Multi struct {
	srv     *httptest.Server
	mu      sync.Mutex
	servers []*Server
	hosted  map[string]*Server // by application ID
	tokens  map[string]*Server
}

// NewMulti starts a front for the servers; Add adds more later.
func NewMulti(servers ...*Server) *Multi {
	m := &Multi{hosted: map[string]*Server{}, tokens: map[string]*Server{}}
	for _, s := range servers {
		m.Add(s)
	}
	m.srv = httptest.NewServer(http.HandlerFunc(m.serve))
	return m
}

// Add routes requests with the server's token to it.
func (m *Multi) Add(s *Server) {
	m.mu.Lock()
	m.servers = append(m.servers, s)
	m.mu.Unlock()
}

// Host makes a server without an address of its own: its gateway is on the
// Multi's, below /bots/<application ID>. For thousands of bots.
func (m *Multi) Host(cfg Config) *Server {
	s := newServer(cfg)
	app := strconv.FormatUint(s.cfg.ApplicationID, 10)
	s.url = m.srv.URL + "/bots/" + app
	m.mu.Lock()
	m.hosted[app], m.tokens[s.cfg.Token] = s, s
	m.mu.Unlock()
	return s
}

// URL is the base URL (use URL()+"/api/v10" as the API base).
func (m *Multi) URL() string { return m.srv.URL }

// Close stops the front (not the servers).
func (m *Multi) Close() { m.srv.Close() }

func (m *Multi) serve(w http.ResponseWriter, r *http.Request) {
	if rest, ok := strings.CutPrefix(r.URL.Path, "/bots/"); ok {
		app, path, _ := strings.Cut(rest, "/")
		m.mu.Lock()
		s := m.hosted[app]
		m.mu.Unlock()
		if s == nil {
			http.NotFound(w, r)
			return
		}
		r.URL.Path = "/" + path
		s.serveHTTP(w, r)
		return
	}
	token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bot ")
	var s *Server
	m.mu.Lock()
	if h := m.tokens[token]; h != nil && h.Token() == token {
		m.mu.Unlock()
		h.serveHTTP(w, r)
		return
	}
	for _, c := range m.servers {
		if c.Token() == token {
			s = c
			break
		}
	}
	m.mu.Unlock()
	if s == nil {
		writeJSON(w, 401, map[string]any{"message": "401: Unauthorized", "code": 0})
		return
	}
	u, _ := url.Parse(s.URL())
	httputil.NewSingleHostReverseProxy(u).ServeHTTP(w, r)
}
