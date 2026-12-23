package rest

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/spec/spectest"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

const secret = "proxy-secret-value"

type env struct {
	srv   *fakediscord.Server
	proxy *Proxy
	hs    *httptest.Server
	logs  *syncBuf
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func newEnv(t *testing.T, fc fakediscord.Config, mod func(*Config)) *env {
	t.Helper()
	srv := fakediscord.New(fc)
	t.Cleanup(srv.Close)
	logs := &syncBuf{}
	cfg := Config{Token: srv.Token(), APIURL: srv.URL() + "/api/v10", Secret: secret,
		Logger: slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))}
	if mod != nil {
		mod(&cfg)
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	hs := httptest.NewServer(p)
	t.Cleanup(hs.Close)
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("proxy log:\n%s", logs.String())
		}
	})
	return &env{srv: srv, proxy: p, hs: hs, logs: logs}
}

// call sends a request through the proxy.
func (e *env) call(t *testing.T, method, path, auth string, body []byte, hdr ...string) (*http.Response, []byte) {
	t.Helper()
	req, _ := http.NewRequest(method, e.hs.URL+"/api/v10"+path, bytes.NewReader(body))
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	// A response the proxy answers itself matches spec/http.openapi.json.
	if resp.Header.Get("X-Dgw-Local") == "true" {
		schema := "LocalError"
		if resp.StatusCode == 429 {
			schema = "Local429"
		}
		spectest.Validate(t, "http.openapi.json#/components/schemas/"+schema, b)
	}
	return resp, b
}

const bot = "Bot " + secret

func TestPassThrough(t *testing.T) {
	e := newEnv(t, fakediscord.Config{}, nil)
	resp, body := e.call(t, "POST", "/channels/1/messages?x=1", bot, []byte(`{"content":"hi"}`),
		"Content-Type", "application/json", "X-Dgw-Service", "mod", "X-Audit-Log-Reason", "why")
	if resp.StatusCode != 200 || !strings.Contains(string(body), `"route":"POST /channels/1/messages"`) {
		t.Fatalf("%d %s", resp.StatusCode, body)
	}
	for k := range resp.Header {
		if strings.HasPrefix(strings.ToLower(k), "x-ratelimit") {
			t.Fatalf("rate limit header %s passed on", k)
		}
	}
	reqs := e.srv.RESTRequests()
	if len(reqs) != 1 {
		t.Fatalf("requests %+v", reqs)
	}
	h := reqs[0].Header
	if h.Get("Authorization") != "Bot "+e.srv.Token() || h.Get("X-Dgw-Service") != "" ||
		h.Get("X-Audit-Log-Reason") != "why" || string(reqs[0].Body) != `{"content":"hi"}` {
		t.Fatalf("forwarded %v %s", h, reqs[0].Body)
	}
	if st := e.proxy.Stats()["mod"]; st.Requests != 1 {
		t.Fatalf("stats %+v", e.proxy.Stats())
	}
}

// The milestone 8 check: a wrong secret is rejected locally and no token
// appears in the logs.
func TestWrongSecretAndNoTokensLogged(t *testing.T) {
	e := newEnv(t, fakediscord.Config{}, nil)
	for _, auth := range []string{"", "Bot wrong", "Bot " + secret + "x", secret, "Bearer " + secret} {
		resp, _ := e.call(t, "POST", "/channels/1/messages", auth, []byte(`{}`))
		if resp.StatusCode != 401 || resp.Header.Get("X-Dgw-Local") != "true" {
			t.Fatalf("auth %q: %d", auth, resp.StatusCode)
		}
	}
	if n := len(e.srv.RESTRequests()); n != 0 || e.srv.RESTStats().Unauthorized != 0 {
		t.Fatalf("Discord saw %d requests", n)
	}
	// Token-carrying paths, including failures that get logged.
	e.call(t, "POST", "/interactions/1/interaction-token-value/callback", "", []byte(`{"type":4}`))
	e.call(t, "POST", "/webhooks/2/webhook-token-value", "", []byte(`{}`))
	e.srv.FailNextREST("webhooks", 429)
	e.call(t, "POST", "/webhooks/2/webhook-token-value", "", []byte(`{}`))
	e.srv.Close() // upstream errors print URLs in Go's error text
	e.call(t, "POST", "/webhooks/2/webhook-token-value", "", []byte(`{}`))
	e.call(t, "POST", "/channels/1/messages", bot, []byte(`{}`))
	logs := e.logs.String()
	if !strings.Contains(logs, "wrong or missing secret") || !strings.Contains(logs, "request to Discord failed") {
		t.Fatalf("expected warnings missing:\n%s", logs)
	}
	for _, s := range []string{e.srv.Token(), secret, "interaction-token-value", "webhook-token-value"} {
		if strings.Contains(logs, s) {
			t.Fatalf("%q logged:\n%s", s, logs)
		}
	}
}

// Requests to one channel from many callers: after the first response the
// bucket is known, and Discord never answers 429.
func TestOneChannelNo429(t *testing.T) {
	e := newEnv(t, fakediscord.Config{REST: fakediscord.RESTConfig{BucketLimit: 5, BucketWindow: 500 * time.Millisecond}}, nil)
	var wg sync.WaitGroup
	for i := range 30 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if resp, b := e.call(t, "POST", "/channels/1/messages", bot, []byte(fmt.Sprint(i))); resp.StatusCode != 200 {
				t.Errorf("%d %s", resp.StatusCode, b)
			}
		}()
	}
	wg.Wait()
	if st := e.srv.RESTStats(); st.Limited != 0 || st.Requests != 30 {
		t.Fatalf("stats %+v", st)
	}
}

// The milestone 8 check: requests across many channels never exceed the
// global limit in any one-second window.
func TestGlobalLimit(t *testing.T) {
	const perSecond = 20
	e := newEnv(t, fakediscord.Config{REST: fakediscord.RESTConfig{GlobalPerSecond: perSecond, BucketLimit: 100}},
		func(c *Config) { c.GlobalPerSecond = perSecond })
	var wg sync.WaitGroup
	for ch := range 25 {
		for range 3 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if resp, b := e.call(t, "POST", fmt.Sprintf("/channels/%d/messages", ch+1), bot, nil); resp.StatusCode != 200 {
					t.Errorf("%d %s", resp.StatusCode, b)
				}
			}()
		}
	}
	wg.Wait()
	reqs := e.srv.RESTRequests()
	if st := e.srv.RESTStats(); st.Limited != 0 || len(reqs) != 75 {
		t.Fatalf("stats %+v, %d requests", st, len(reqs))
	}
	for i := range reqs {
		n := 0
		for j := range reqs {
			if d := reqs[j].At.Sub(reqs[i].At); d >= 0 && d < time.Second {
				n++
			}
		}
		if n > perSecond {
			t.Fatalf("%d requests within a second of %v", n, reqs[i].At)
		}
	}
}

// The milestone 8 check: interaction callbacks go out at once while other
// queues are full.
func TestCallbacksSkipQueues(t *testing.T) {
	e := newEnv(t, fakediscord.Config{REST: fakediscord.RESTConfig{GlobalPerSecond: 5, BucketLimit: 1, BucketWindow: 5 * time.Second}},
		func(c *Config) { c.GlobalPerSecond = 5; c.QueueTimeout = 3 * time.Second })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	for i := range 40 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, _ := http.NewRequestWithContext(ctx, "POST", fmt.Sprintf("%s/api/v10/channels/%d/messages", e.hs.URL, i%4+1), nil)
			req.Header.Set("Authorization", bot)
			if resp, err := http.DefaultClient.Do(req); err == nil {
				resp.Body.Close()
			}
		}()
	}
	time.Sleep(300 * time.Millisecond) // queues and the global limit are full
	for i := range 5 {
		start := time.Now()
		resp, _ := e.call(t, "POST", fmt.Sprintf("/interactions/%d/tok%d/callback", i+1, i), "", []byte(`{"type":4}`))
		if took := time.Since(start); resp.StatusCode != 204 || took > 100*time.Millisecond {
			t.Fatalf("callback %d: %d after %v", i, resp.StatusCode, took)
		}
	}
	cancel()
	wg.Wait()
}

// The milestone 8 check: a file upload that first gets a 429 arrives intact
// on the second try.
func TestUploadRetriedIntact(t *testing.T) {
	e := newEnv(t, fakediscord.Config{}, nil)
	file := make([]byte, 8<<20)
	_, _ = rand.Read(file)
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	_ = mw.WriteField("payload_json", `{"content":"file"}`)
	fw, _ := mw.CreateFormFile("files[0]", "big.bin")
	_, _ = fw.Write(file)
	_ = mw.Close()
	e.srv.FailNextREST("/channels/1/messages", 429)
	resp, b := e.call(t, "POST", "/channels/1/messages", bot, buf.Bytes(), "Content-Type", mw.FormDataContentType())
	if resp.StatusCode != 200 {
		t.Fatalf("%d %s", resp.StatusCode, b)
	}
	reqs := e.srv.RESTRequests()
	if len(reqs) != 2 || reqs[0].Status != 429 || reqs[1].Status != 200 {
		t.Fatalf("requests %d", len(reqs))
	}
	if sha256.Sum256(reqs[1].Body) != sha256.Sum256(buf.Bytes()) || reqs[1].Header.Get("Content-Type") != mw.FormDataContentType() {
		t.Fatal("upload changed on the retry")
	}
	mr := multipart.NewReader(bytes.NewReader(reqs[1].Body), mw.Boundary())
	for {
		part, err := mr.NextPart()
		if err != nil {
			t.Fatal("file part missing")
		}
		if part.FileName() == "big.bin" {
			got, _ := io.ReadAll(part)
			if !bytes.Equal(got, file) {
				t.Fatal("file differs")
			}
			break
		}
	}
}

// The milestone 8 check: a 5xx on a POST reaches the caller and Discord
// saw the request once.
func TestServerErrorNotRetried(t *testing.T) {
	e := newEnv(t, fakediscord.Config{}, nil)
	for _, status := range []int{500, 502, 503} {
		e.srv.FailNextREST("/channels/1/messages", status)
		resp, _ := e.call(t, "POST", "/channels/1/messages", bot, []byte(`{"content":"once"}`))
		if resp.StatusCode != status || resp.Header.Get("X-Dgw-Local") != "" {
			t.Fatalf("got %d, want Discord's %d", resp.StatusCode, status)
		}
	}
	if n := len(e.srv.RESTRequests()); n != 3 {
		t.Fatalf("Discord saw %d requests, want 3", n)
	}
	// Timeouts reach the caller too, without a retry.
	e2 := newEnv(t, fakediscord.Config{REST: fakediscord.RESTConfig{Delay: 300 * time.Millisecond}},
		func(c *Config) { c.UpstreamTimeout = 100 * time.Millisecond })
	resp, _ := e2.call(t, "POST", "/channels/1/messages", bot, nil)
	time.Sleep(400 * time.Millisecond)
	if resp.StatusCode != 504 || len(e2.srv.RESTRequests()) != 1 {
		t.Fatalf("timeout: %d, %d requests", resp.StatusCode, len(e2.srv.RESTRequests()))
	}
}

// A request that would wait longer than QueueTimeout gets a local 429
// with Retry-After at once.
func TestQueueTimeout(t *testing.T) {
	e := newEnv(t, fakediscord.Config{REST: fakediscord.RESTConfig{BucketLimit: 1, BucketWindow: 3 * time.Second}},
		func(c *Config) { c.QueueTimeout = 300 * time.Millisecond })
	e.call(t, "POST", "/channels/1/messages", bot, nil)
	start := time.Now()
	resp, _ := e.call(t, "POST", "/channels/1/messages", bot, nil)
	if resp.StatusCode != 429 || resp.Header.Get("Retry-After") == "" || resp.Header.Get("X-Dgw-Local") != "true" ||
		time.Since(start) > 200*time.Millisecond {
		t.Fatalf("%d %v after %v", resp.StatusCode, resp.Header, time.Since(start))
	}
	if st := e.proxy.Stats()["unknown"]; st.Local429 != 1 || len(e.srv.RESTRequests()) != 1 {
		t.Fatalf("stats %+v", st)
	}
}

// A request whose caller leaves while it waits is never sent.
func TestCallerGoneNotSent(t *testing.T) {
	e := newEnv(t, fakediscord.Config{REST: fakediscord.RESTConfig{BucketLimit: 1, BucketWindow: time.Second}}, nil)
	e.call(t, "POST", "/channels/1/messages", bot, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", e.hs.URL+"/api/v10/channels/1/messages", nil)
	req.Header.Set("Authorization", bot)
	if _, err := http.DefaultClient.Do(req); err == nil {
		t.Fatal("expected the caller's timeout")
	}
	time.Sleep(1300 * time.Millisecond) // past the bucket reset
	if n := len(e.srv.RESTRequests()); n != 1 {
		t.Fatalf("Discord saw %d requests, want 1", n)
	}
	if st := e.proxy.Stats()["unknown"]; st.Dropped != 1 {
		t.Fatalf("stats %+v", st)
	}
}

// A 401 on the bot token stops bot-token requests; token paths still work.
func TestBadBotToken(t *testing.T) {
	e := newEnv(t, fakediscord.Config{}, func(c *Config) { c.Token = "not-the-token" })
	resp, _ := e.call(t, "GET", "/users/@me", bot, nil)
	if resp.StatusCode != 401 || e.proxy.Healthy() {
		t.Fatalf("%d healthy=%v", resp.StatusCode, e.proxy.Healthy())
	}
	resp, b := e.call(t, "GET", "/users/@me", bot, nil)
	if resp.StatusCode != 503 || !strings.Contains(string(b), "BOT_TOKEN_INVALID") || e.srv.RESTStats().Unauthorized != 1 {
		t.Fatalf("%d %s", resp.StatusCode, b)
	}
	if resp, _ := e.call(t, "POST", "/interactions/1/tok/callback", "", nil); resp.StatusCode != 204 {
		t.Fatalf("callback: %d", resp.StatusCode)
	}
}

// A token check that succeeds makes bot-token requests flow again.
func TestBotTokenAcceptedAgain(t *testing.T) {
	e := newEnv(t, fakediscord.Config{}, nil)
	e.srv.SetTokenValid(false)
	if resp, _ := e.call(t, "GET", "/users/@me", bot, nil); resp.StatusCode != 401 || e.proxy.Healthy() {
		t.Fatalf("%d healthy=%v", resp.StatusCode, e.proxy.Healthy())
	}
	check := func(ctx context.Context) int {
		req, _ := http.NewRequestWithContext(ctx, "GET", e.srv.URL()+"/api/v10/gateway/bot", nil)
		resp, err := (&http.Client{Transport: e.proxy.Transport()}).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	// Without the mark, dgw's own requests are refused locally too.
	if code := check(context.Background()); code != 503 {
		t.Fatalf("unmarked: %d", code)
	}
	if code := check(WithTokenCheck(context.Background())); code != 401 || e.proxy.Healthy() {
		t.Fatalf("check while rejected: %d", code)
	}
	e.srv.SetTokenValid(true)
	if code := check(WithTokenCheck(context.Background())); code != 200 || !e.proxy.Healthy() {
		t.Fatalf("check: %d healthy=%v", code, e.proxy.Healthy())
	}
	if resp, b := e.call(t, "GET", "/users/@me", bot, nil); resp.StatusCode != 200 {
		t.Fatalf("%d %s", resp.StatusCode, b)
	}
}

// Above InvalidLimit 401/403/429 responses, requests are answered locally.
func TestInvalidRequestBudget(t *testing.T) {
	e := newEnv(t, fakediscord.Config{}, func(c *Config) { c.InvalidLimit = 3 })
	for range 3 {
		e.srv.FailNextREST("", 403)
		if resp, _ := e.call(t, "GET", "/channels/1", bot, nil); resp.StatusCode != 403 {
			t.Fatalf("%d", resp.StatusCode)
		}
	}
	resp, b := e.call(t, "GET", "/channels/1", bot, nil)
	if resp.StatusCode != 503 || !strings.Contains(string(b), "INVALID_REQUEST_BUDGET") || len(e.srv.RESTRequests()) != 3 {
		t.Fatalf("%d %s", resp.StatusCode, b)
	}
}

// Discord bans an IP, not a bot: the budget is shared, and the bots that
// spend it are refused before the others.
func TestInvalidRequestBudgetShared(t *testing.T) {
	shared := NewIPBudget(1000, 0)
	set := func(c *Config) { c.IPBudget = shared }
	bad, good := newEnv(t, fakediscord.Config{}, set), newEnv(t, fakediscord.Config{}, set)
	status := func(e *env) int {
		resp, _ := e.call(t, "GET", "/channels/1", bot, nil)
		return resp.StatusCode
	}
	bad.srv.FailNextREST("", 403)
	if got := status(bad); got != 403 || shared.Count() != 1 {
		t.Fatalf("%d, count %d", got, shared.Count())
	}
	for range 499 {
		bad.proxy.countInvalid(time.Now())
	}
	if b, g := status(bad), status(good); b != 503 || g != 200 {
		t.Fatalf("half spent: the bot that spent it got %d, the other %d", b, g)
	}
	for range 500 {
		shared.Add()
	}
	if g := status(good); g != 503 {
		t.Fatalf("spent: %d", g)
	}
}

func TestBodyLimits(t *testing.T) {
	e := newEnv(t, fakediscord.Config{}, func(c *Config) { c.MaxBody = 1000 })
	if resp, _ := e.call(t, "POST", "/channels/1/messages", bot, make([]byte, 1001)); resp.StatusCode != 413 {
		t.Fatalf("%d", resp.StatusCode)
	}
	if resp, _ := e.call(t, "POST", "/channels/1/messages", bot, make([]byte, 1000)); resp.StatusCode != 200 {
		t.Fatalf("%d", resp.StatusCode)
	}
}

// dgw's own calls share the limits through Transport.
func TestTransport(t *testing.T) {
	var n atomic.Int32
	e := newEnv(t, fakediscord.Config{}, nil)
	c := &http.Client{Transport: e.proxy.Transport()}
	req, _ := http.NewRequest("GET", e.srv.URL()+"/api/v10/channels/5", nil)
	resp, err := c.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("%v %v", resp, err)
	}
	resp.Body.Close()
	n.Add(1)
	if reqs := e.srv.RESTRequests(); len(reqs) != 1 || reqs[0].Header.Get("Authorization") != "Bot "+e.srv.Token() {
		t.Fatalf("%+v", reqs)
	}
	if _, err := c.Get("https://example.com/api/v10/x"); err == nil {
		t.Fatal("request outside the API went out")
	}
}
