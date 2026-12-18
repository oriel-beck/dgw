package fakediscord

import (
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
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
}

// NewMulti starts a front for the servers; Add adds more later.
func NewMulti(servers ...*Server) *Multi {
	m := &Multi{}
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

// URL is the base URL (use URL()+"/api/v10" as the API base).
func (m *Multi) URL() string { return m.srv.URL }

// Close stops the front (not the servers).
func (m *Multi) Close() { m.srv.Close() }

func (m *Multi) serve(w http.ResponseWriter, r *http.Request) {
	token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bot ")
	var s *Server
	m.mu.Lock()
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
