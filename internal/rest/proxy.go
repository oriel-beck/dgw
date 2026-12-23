package rest

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Prefix is the path the proxy serves, as Discord does.
const Prefix = "/api/v10"

// Config configures a Proxy.
type Config struct {
	// Token is the bot token. Only the proxy holds it.
	Token string
	// APIURL is Discord's API base, e.g. https://discord.com/api/v10.
	APIURL string
	// Secret is what instances send as "Authorization: Bot <secret>".
	// Empty: instances are refused until SetSecret.
	Secret string
	// GlobalPerSecond is Discord's global limit for the bot. Default 50.
	GlobalPerSecond int
	// MaxBody caps one request body (default 100 MB), MaxTotalBody all
	// bodies held at once (default 256 MB).
	MaxBody, MaxTotalBody int64
	// QueueTimeout is the longest a request waits for its turn (default
	// 30s); then the caller gets a 429 with Retry-After.
	QueueTimeout time.Duration
	// InvalidLimit: above this many 401, 403 and 429 responses in
	// InvalidWindow, requests are answered locally with 503 (defaults 8000
	// in 10 minutes; Discord's limit is 10,000).
	InvalidLimit  int
	InvalidWindow time.Duration
	// IPBudget, if set, is shared by every bot's proxy in this process.
	IPBudget *IPBudget
	// UpstreamTimeout bounds one request to Discord. Default 30s.
	UpstreamTimeout time.Duration
	// Transport sends requests to Discord. Default http.DefaultTransport.
	Transport http.RoundTripper
	Logger    *slog.Logger
}

const (
	defaultInvalidLimit  = 8000
	defaultInvalidWindow = 10 * time.Minute
)

// Proxy forwards Discord REST calls within Discord's rate limits.
type Proxy struct {
	cfg     Config
	log     *slog.Logger
	upURL   *url.URL
	client  *http.Client
	global  *global
	buckets *buckets
	invalid *invalids

	qmu    sync.Mutex
	queues map[string]*queue

	bodyBytes atomic.Int64
	badToken  atomic.Bool
	secret    atomic.Pointer[string]

	smu   sync.Mutex
	stats map[string]*ServiceStats
}

// queue sends one route's requests one at a time, in arrival order.
type queue struct {
	sem   chan struct{}
	users int
}

// ServiceStats counts one service's requests (by X-Dgw-Service).
type ServiceStats struct {
	Requests   int // answered, by Discord or locally
	Local429   int // waited longer than QueueTimeout
	Retried429 int // 429s from Discord, retried
	Errors     int // 5xx, timeouts and other upstream errors
	Rejected   int // wrong secret, body too big, budgets
	Dropped    int // caller gone before the request was sent
}

// New creates a proxy.
func New(cfg Config) (*Proxy, error) {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.GlobalPerSecond <= 0 {
		cfg.GlobalPerSecond = 50
	}
	if cfg.MaxBody <= 0 {
		cfg.MaxBody = 100 << 20
	}
	if cfg.MaxTotalBody <= 0 {
		cfg.MaxTotalBody = 256 << 20
	}
	if cfg.QueueTimeout <= 0 {
		cfg.QueueTimeout = 30 * time.Second
	}
	if cfg.InvalidLimit <= 0 {
		cfg.InvalidLimit = defaultInvalidLimit
	}
	if cfg.InvalidWindow <= 0 {
		cfg.InvalidWindow = defaultInvalidWindow
	}
	if cfg.UpstreamTimeout <= 0 {
		cfg.UpstreamTimeout = 30 * time.Second
	}
	if cfg.Transport == nil {
		cfg.Transport = http.DefaultTransport
	}
	u, err := url.Parse(strings.TrimRight(cfg.APIURL, "/"))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, errors.New("rest: bad API URL")
	}
	p := &Proxy{
		cfg: cfg, log: cfg.Logger.With("component", "rest"), upURL: u,
		client: &http.Client{Transport: cfg.Transport, Timeout: cfg.UpstreamTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
		global:  newGlobal(cfg.GlobalPerSecond),
		buckets: newBuckets(),
		invalid: newInvalids(cfg.InvalidWindow),
		queues:  map[string]*queue{},
		stats:   map[string]*ServiceStats{},
	}
	p.SetSecret(cfg.Secret)
	return p, nil
}

// Healthy is false once Discord rejected the bot token: bot-token requests
// are then answered locally until a request made with WithTokenCheck
// succeeds.
func (p *Proxy) Healthy() bool { return !p.badToken.Load() }

type tokenCheckKey struct{}

// WithTokenCheck marks dgw's own requests that check a rejected token
// again: they are sent to Discord, and a success makes the proxy forward
// bot-token requests again.
func WithTokenCheck(ctx context.Context) context.Context {
	return context.WithValue(ctx, tokenCheckKey{}, true)
}

// Stats returns the counts per service.
func (p *Proxy) Stats() map[string]ServiceStats {
	p.smu.Lock()
	defer p.smu.Unlock()
	out := make(map[string]ServiceStats, len(p.stats))
	for k, v := range p.stats {
		out[k] = *v
	}
	return out
}

func (p *Proxy) count(service string, f func(*ServiceStats)) {
	if service == "" {
		service = "unknown"
	}
	p.smu.Lock()
	s := p.stats[service]
	if s == nil {
		s = &ServiceStats{}
		p.stats[service] = s
	}
	f(s)
	p.smu.Unlock()
}

// Run sweeps idle rate-limit state until ctx is done.
func (p *Proxy) Run(ctx context.Context) {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			p.buckets.sweep(now.Add(-5 * time.Minute))
		}
	}
}

// call is one request to send to Discord.
type call struct {
	method  string
	path    string // escaped, below Prefix
	query   string
	header  http.Header
	body    []byte
	service string
	route   route
	arrived time.Time
}

// errDropped means the caller went away before the request was sent.
var errDropped = errors.New("rest: caller gone before sending")

// do sends c within the limits. It returns Discord's response or a local
// one, or errDropped.
func (p *Proxy) do(ctx context.Context, c *call) (*http.Response, error) {
	r := c.route
	now := time.Now()
	if own := p.invalid.count(now); own >= p.cfg.InvalidLimit || p.cfg.IPBudget != nil && !p.cfg.IPBudget.Allow(own) {
		p.count(c.service, func(s *ServiceStats) { s.Rejected++ })
		return local(503, map[string]any{"message": "dgw: too many invalid requests (401, 403, 429) in the last 10 minutes; " +
			"answering locally until the count drops", "code": "INVALID_REQUEST_BUDGET"}, 0), nil
	}
	if !r.ownToken && p.badToken.Load() && ctx.Value(tokenCheckKey{}) == nil {
		p.count(c.service, func(s *ServiceStats) { s.Rejected++ })
		return local(503, map[string]any{"message": "dgw: Discord rejected the bot token", "code": "BOT_TOKEN_INVALID"}, 0), nil
	}
	deadline := c.arrived.Add(p.cfg.QueueTimeout)

	if !r.callback {
		q := p.queue(r.key)
		defer p.release(r.key, q)
		if !wait(ctx, q.sem, deadline) {
			return p.timedOut(ctx, c, time.Now().Add(time.Second))
		}
		defer func() { <-q.sem }()
	}
	for {
		var st *bucketState
		slot := -1
		if !r.callback {
			var ok bool
			var reset time.Time
			if st, reset, ok = p.buckets.reserve(ctx, r, deadline); !ok {
				return p.timedOut(ctx, c, reset)
			}
			if !r.ownToken {
				if slot = p.global.wait(ctx, deadline); slot < 0 {
					p.buckets.update(r, st, headers{}, time.Now())
					return p.timedOut(ctx, c, time.Now().Add(time.Second))
				}
			}
		}
		if ctx.Err() != nil {
			if st != nil {
				p.buckets.update(r, st, headers{}, time.Now())
			}
			p.global.release(slot)
			p.count(c.service, func(s *ServiceStats) { s.Dropped++ })
			return nil, errDropped
		}
		resp, err := p.send(ctx, c)
		p.global.done(slot)
		now := time.Now()
		if err != nil {
			if st != nil {
				p.buckets.update(r, st, headers{}, now)
			}
			p.count(c.service, func(s *ServiceStats) { s.Errors++ })
			status, msg := 502, "dgw: request to Discord failed"
			if isTimeout(err) {
				status, msg = 504, "dgw: Discord did not answer in time"
			}
			// The error text can hold the URL, and so a token: log its kind only.
			p.log.Warn("request to Discord failed", "route", r.log, "timeout", status == 504)
			return local(status, map[string]any{"message": msg, "code": 0}, 0), nil
		}
		h := parseHeaders(resp.Header)
		if st != nil {
			p.buckets.update(r, st, h, now)
		}
		switch resp.StatusCode {
		case http.StatusTooManyRequests:
			retry := h.retryAfter
			body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
			resp.Body.Close()
			var b struct {
				RetryAfter float64 `json:"retry_after"`
				Global     bool    `json:"global"`
			}
			if json.Unmarshal(body, &b) == nil && b.RetryAfter > 0 {
				retry = time.Duration(b.RetryAfter * float64(time.Second))
			}
			global := h.global || b.Global
			if h.scope != "shared" {
				p.countInvalid(now)
			}
			until := now.Add(retry)
			if global {
				p.global.pause(until)
			} else if !r.callback {
				p.buckets.blockRoute(r, until)
			}
			p.count(c.service, func(s *ServiceStats) { s.Retried429++ })
			p.log.Warn("Discord answered 429; retrying", "route", r.log, "scope", h.scope, "global", global,
				"retry_after", retry.Round(time.Millisecond))
			if until.After(deadline) {
				return p.timedOut(ctx, c, until)
			}
			if r.callback && !sleep(ctx, retry) {
				p.count(c.service, func(s *ServiceStats) { s.Dropped++ })
				return nil, errDropped
			}
			continue
		case http.StatusUnauthorized:
			p.countInvalid(now)
			if !r.ownToken && !p.badToken.Swap(true) {
				p.log.Error("Discord rejected the bot token: bot-token requests are refused until it is accepted again")
			}
		case http.StatusForbidden:
			p.countInvalid(now)
		}
		if resp.StatusCode/100 == 2 && !r.ownToken && p.badToken.Swap(false) {
			p.log.Info("Discord accepted the bot token again")
		}
		if resp.StatusCode >= 500 {
			p.count(c.service, func(s *ServiceStats) { s.Errors++ })
		}
		p.count(c.service, func(s *ServiceStats) { s.Requests++ })
		return resp, nil
	}
}

// countInvalid counts a 401, 403 or 429 from Discord.
func (p *Proxy) countInvalid(now time.Time) {
	p.invalid.add(now)
	if p.cfg.IPBudget != nil {
		p.cfg.IPBudget.Add()
	}
}

// timedOut answers a request that would wait too long (retry at until), or
// reports a caller that went away.
func (p *Proxy) timedOut(ctx context.Context, c *call, until time.Time) (*http.Response, error) {
	if ctx.Err() != nil {
		p.count(c.service, func(s *ServiceStats) { s.Dropped++ })
		return nil, errDropped
	}
	p.count(c.service, func(s *ServiceStats) { s.Local429++; s.Requests++ })
	after := max(time.Until(until), time.Second)
	return local(429, map[string]any{"message": "dgw: waited too long for the rate limit",
		"retry_after": after.Seconds(), "global": false}, after), nil
}

func (p *Proxy) send(ctx context.Context, c *call) (*http.Response, error) {
	u := *p.upURL
	u.RawPath = p.upURL.EscapedPath() + c.path
	if path, err := url.PathUnescape(u.RawPath); err == nil {
		u.Path = path
	}
	u.RawQuery = c.query
	// Once sent, finish the request even if the caller leaves: its rate
	// limit headers still count.
	req, err := http.NewRequestWithContext(context.WithoutCancel(ctx), c.method, u.String(), bytes.NewReader(c.body))
	if err != nil {
		return nil, err
	}
	req.Header = c.header.Clone()
	if !c.route.ownToken {
		req.Header.Set("Authorization", "Bot "+p.cfg.Token)
	}
	req.ContentLength = int64(len(c.body))
	return p.client.Do(req)
}

func (p *Proxy) queue(key string) *queue {
	p.qmu.Lock()
	defer p.qmu.Unlock()
	q := p.queues[key]
	if q == nil {
		q = &queue{sem: make(chan struct{}, 1)}
		p.queues[key] = q
	}
	q.users++
	return q
}

func (p *Proxy) release(key string, q *queue) {
	p.qmu.Lock()
	if q.users--; q.users == 0 {
		delete(p.queues, key)
	}
	p.qmu.Unlock()
}

// wait takes the queue's turn. Blocked senders on a channel are served in
// order, so requests go out in arrival order.
func wait(ctx context.Context, sem chan struct{}, deadline time.Time) bool {
	t := time.NewTimer(time.Until(deadline))
	defer t.Stop()
	select {
	case sem <- struct{}{}:
		return true
	case <-t.C:
	case <-ctx.Done():
	}
	return false
}

func isTimeout(err error) bool {
	var ne interface{ Timeout() bool }
	return errors.As(err, &ne) && ne.Timeout()
}

// local builds a response the proxy answers itself.
func local(status int, body any, retryAfter time.Duration) *http.Response {
	b, _ := json.Marshal(body)
	h := http.Header{"Content-Type": {"application/json"}, "X-Dgw-Local": {"true"}}
	if retryAfter > 0 {
		h.Set("Retry-After", strconv.Itoa(int((retryAfter+time.Second-1)/time.Second)))
	}
	return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(bytes.NewReader(b)), ContentLength: int64(len(b))}
}

// headers are Discord's rate limit headers.
type headers struct {
	bucket       string
	limit        int
	remaining    int
	hasRemaining bool
	resetAfter   time.Duration
	scope        string
	global       bool
	retryAfter   time.Duration
}

func parseHeaders(h http.Header) headers {
	var out headers
	out.bucket = h.Get("X-RateLimit-Bucket")
	out.limit, _ = strconv.Atoi(h.Get("X-RateLimit-Limit"))
	if v := h.Get("X-RateLimit-Remaining"); v != "" {
		out.remaining, _ = strconv.Atoi(v)
		out.hasRemaining = true
	}
	if v, err := strconv.ParseFloat(h.Get("X-RateLimit-Reset-After"), 64); err == nil {
		out.resetAfter = time.Duration(v * float64(time.Second))
	}
	out.scope = h.Get("X-RateLimit-Scope")
	out.global = h.Get("X-RateLimit-Global") == "true"
	if v, err := strconv.ParseFloat(h.Get("Retry-After"), 64); err == nil {
		out.retryAfter = time.Duration(v * float64(time.Second))
	}
	return out
}

// ServeHTTP serves Discord's paths below Prefix for instances.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	arrived := time.Now()
	service := req.Header.Get("X-Dgw-Service")
	path := req.URL.EscapedPath()
	if !strings.HasPrefix(path, Prefix+"/") {
		writeLocal(w, local(404, map[string]any{"message": "404: Not Found", "code": 0}, 0))
		return
	}
	path = strings.TrimPrefix(path, Prefix)
	r := parseRoute(req.Method, path)
	if !r.ownToken && !p.authorized(req.Header.Get("Authorization")) {
		p.count(service, func(s *ServiceStats) { s.Rejected++ })
		p.log.Warn("rejected a request with a wrong or missing secret", "route", r.log, "remote", req.RemoteAddr)
		writeLocal(w, local(401, map[string]any{"message": "401: Unauthorized", "code": 0}, 0))
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, req.Body, p.cfg.MaxBody))
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			p.count(service, func(s *ServiceStats) { s.Rejected++ })
			writeLocal(w, local(413, map[string]any{"message": "dgw: request body too large", "code": 0}, 0))
		}
		return // otherwise the caller went away
	}
	n := int64(len(body))
	if p.bodyBytes.Add(n) > p.cfg.MaxTotalBody {
		p.bodyBytes.Add(-n)
		p.count(service, func(s *ServiceStats) { s.Rejected++ })
		writeLocal(w, local(503, map[string]any{"message": "dgw: too many request bodies held; retry", "code": 0}, time.Second))
		return
	}
	defer p.bodyBytes.Add(-n)

	resp, err := p.do(req.Context(), &call{method: req.Method, path: path, query: req.URL.RawQuery,
		header: forwardHeaders(req.Header), body: body, service: service, route: r, arrived: arrived})
	if err != nil {
		return // dropped: the caller is gone
	}
	defer resp.Body.Close()
	for k, vs := range resp.Header {
		if strings.HasPrefix(strings.ToLower(k), "x-ratelimit-") || hopByHop[http.CanonicalHeaderKey(k)] {
			continue
		}
		w.Header()[k] = vs
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func writeLocal(w http.ResponseWriter, resp *http.Response) {
	for k, vs := range resp.Header {
		w.Header()[k] = vs
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

// Authorized reports whether an Authorization header carries the secret.
func (p *Proxy) Authorized(auth string) bool { return p.authorized(auth) }

func (p *Proxy) authorized(auth string) bool {
	secret := p.secret.Load()
	if secret == nil || *secret == "" {
		return false
	}
	want := "Bot " + *secret
	return subtle.ConstantTimeCompare([]byte(auth), []byte(want)) == 1
}

// SetSecret sets the secret instances must send, e.g. once the bot's
// stored secret is known.
func (p *Proxy) SetSecret(secret string) { p.secret.Store(&secret) }

var hopByHop = map[string]bool{
	"Connection": true, "Keep-Alive": true, "Proxy-Authenticate": true, "Proxy-Authorization": true,
	"Te": true, "Trailer": true, "Transfer-Encoding": true, "Upgrade": true,
}

// forwardHeaders copies the caller's headers minus its authorization,
// dgw's own headers and hop-by-hop headers.
func forwardHeaders(in http.Header) http.Header {
	out := http.Header{}
	for k, vs := range in {
		ck := http.CanonicalHeaderKey(k)
		if hopByHop[ck] || ck == "Authorization" || ck == "Content-Length" || ck == "Host" || strings.HasPrefix(ck, "X-Dgw-") {
			continue
		}
		out[ck] = vs
	}
	return out
}

// Transport returns a RoundTripper that sends dgw's own requests through
// the proxy's limits, with the bot token. Requests must be for URLs below
// the proxy's API URL.
func (p *Proxy) Transport() http.RoundTripper { return transport{p} }

type transport struct{ p *Proxy }

func (t transport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.p.upURL.EscapedPath()
	path := req.URL.EscapedPath()
	if req.URL.Host != t.p.upURL.Host || !strings.HasPrefix(path, base+"/") {
		return nil, errors.New("rest: request outside the Discord API")
	}
	var body []byte
	if req.Body != nil {
		b, err := io.ReadAll(req.Body)
		req.Body.Close()
		if err != nil {
			return nil, err
		}
		body = b
	}
	path = strings.TrimPrefix(path, base)
	resp, err := t.p.do(req.Context(), &call{method: req.Method, path: path, query: req.URL.RawQuery,
		header: forwardHeaders(req.Header), body: body, service: "dgw", route: parseRoute(req.Method, path), arrived: time.Now()})
	if err != nil {
		return nil, req.Context().Err()
	}
	resp.Request = req
	return resp, nil
}
