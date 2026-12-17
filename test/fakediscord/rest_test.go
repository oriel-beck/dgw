package fakediscord

import (
	"bytes"
	"encoding/json"
	"net/http"
	"testing"
	"time"
)

func restCall(t *testing.T, s *Server, method, path, auth string, body []byte) *http.Response {
	t.Helper()
	req, err := http.NewRequest(method, s.URL()+"/api/v10"+path, bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

func TestRoute(t *testing.T) {
	cases := []struct {
		method, path, key string
		own, interaction  bool
	}{
		{"POST", "/api/v10/channels/1/messages", "POST /channels/1/messages", false, false},
		{"PATCH", "/api/v10/channels/1/messages/22", "PATCH /channels/1/messages/:id", false, false},
		{"PUT", "/api/v10/guilds/3/members/44/roles/55", "PUT /guilds/3/members/:id/roles/:id", false, false},
		{"POST", "/api/v10/interactions/7/tok/callback", "POST /interactions/:id/:token/callback", true, true},
		{"POST", "/api/v10/webhooks/8/tok", "POST /webhooks/8/tok", true, false},
		{"GET", "/api/v10/webhooks/8", "GET /webhooks/8", false, false},
	}
	for _, c := range cases {
		key, own, inter := route(c.method, c.path)
		if key != c.key || own != c.own || inter != c.interaction {
			t.Errorf("%s %s: %q %v %v", c.method, c.path, key, own, inter)
		}
	}
}

func TestRESTBucketLimit(t *testing.T) {
	s := New(Config{REST: RESTConfig{BucketLimit: 2, BucketWindow: 300 * time.Millisecond}})
	defer s.Close()
	auth := "Bot " + s.Token()
	r1 := restCall(t, s, "POST", "/channels/1/messages", auth, []byte(`{}`))
	if r1.StatusCode != 200 || r1.Header.Get("X-RateLimit-Remaining") != "1" || r1.Header.Get("X-RateLimit-Limit") != "2" ||
		r1.Header.Get("X-RateLimit-Bucket") == "" || r1.Header.Get("X-RateLimit-Reset-After") == "" {
		t.Fatalf("first: %d %v", r1.StatusCode, r1.Header)
	}
	// Another channel: same bucket hash, separate count.
	r2 := restCall(t, s, "POST", "/channels/2/messages", auth, []byte(`{}`))
	if r2.Header.Get("X-RateLimit-Bucket") != r1.Header.Get("X-RateLimit-Bucket") || r2.Header.Get("X-RateLimit-Remaining") != "1" {
		t.Fatalf("other channel: %v", r2.Header)
	}
	restCall(t, s, "POST", "/channels/1/messages", auth, []byte(`{}`))
	r4 := restCall(t, s, "POST", "/channels/1/messages", auth, []byte(`{}`))
	var body struct {
		RetryAfter float64 `json:"retry_after"`
		Global     bool    `json:"global"`
	}
	_ = json.NewDecoder(r4.Body).Decode(&body)
	if r4.StatusCode != 429 || r4.Header.Get("X-RateLimit-Scope") != "user" || body.Global || body.RetryAfter <= 0 {
		t.Fatalf("over the limit: %d %v %+v", r4.StatusCode, r4.Header, body)
	}
	time.Sleep(time.Duration(body.RetryAfter*float64(time.Second)) + 10*time.Millisecond)
	if r := restCall(t, s, "POST", "/channels/1/messages", auth, []byte(`{}`)); r.StatusCode != 200 {
		t.Fatalf("after the reset: %d", r.StatusCode)
	}
	if st := s.RESTStats(); st.Requests != 4 || st.Limited != 1 {
		t.Fatalf("stats %+v", st)
	}
}

func TestRESTGlobalLimit(t *testing.T) {
	s := New(Config{REST: RESTConfig{GlobalPerSecond: 3}})
	defer s.Close()
	// Wait for the start of a second so all calls fall in one.
	time.Sleep(time.Until(time.Now().Truncate(time.Second).Add(time.Second)))
	auth := "Bot " + s.Token()
	for i := range 3 {
		if r := restCall(t, s, "POST", "/channels/"+string(rune('1'+i))+"/messages", auth, nil); r.StatusCode != 200 {
			t.Fatalf("call %d: %d", i, r.StatusCode)
		}
	}
	// Interaction callbacks and webhooks with a token are exempt and need
	// no bot token.
	if r := restCall(t, s, "POST", "/interactions/1/tok/callback", "", []byte(`{"type":4}`)); r.StatusCode != 204 {
		t.Fatalf("callback: %d", r.StatusCode)
	}
	if r := restCall(t, s, "POST", "/webhooks/9/tok", "", []byte(`{}`)); r.StatusCode != 200 {
		t.Fatalf("webhook: %d", r.StatusCode)
	}
	r := restCall(t, s, "POST", "/channels/9/messages", auth, nil)
	if r.StatusCode != 429 || r.Header.Get("X-RateLimit-Global") != "true" || r.Header.Get("X-RateLimit-Scope") != "global" {
		t.Fatalf("global: %d %v", r.StatusCode, r.Header)
	}
	if st := s.RESTStats(); st.GlobalLimited != 1 {
		t.Fatalf("stats %+v", st)
	}
}

func TestRESTAuthAndInjection(t *testing.T) {
	s := New(Config{})
	defer s.Close()
	if r := restCall(t, s, "POST", "/channels/1/messages", "Bot wrong", nil); r.StatusCode != 401 {
		t.Fatalf("bad token: %d", r.StatusCode)
	}
	s.FailNextREST("/channels/1/messages", 502)
	s.FailNextREST("", 429)
	auth := "Bot " + s.Token()
	if r := restCall(t, s, "POST", "/channels/1/messages", auth, []byte("a")); r.StatusCode != 502 {
		t.Fatalf("injected 502: %d", r.StatusCode)
	}
	r := restCall(t, s, "POST", "/channels/1/messages", auth, []byte("b"))
	if r.StatusCode != 429 || r.Header.Get("Retry-After") != "1" {
		t.Fatalf("injected 429: %d %v", r.StatusCode, r.Header)
	}
	restCall(t, s, "POST", "/channels/1/messages", auth, []byte("c"))
	reqs := s.RESTRequests()
	if len(reqs) != 3 || string(reqs[2].Body) != "c" || reqs[0].Status != 502 || reqs[2].Status != 200 {
		t.Fatalf("requests %+v", reqs)
	}
	if st := s.RESTStats(); st.Unauthorized != 1 || st.Injected != 2 || st.Requests != 1 {
		t.Fatalf("stats %+v", st)
	}
}
