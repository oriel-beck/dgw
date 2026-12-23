package gateway

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/oriel-beck/dgw/internal/cache"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/internal/link"
	"github.com/oriel-beck/dgw/internal/membroker"
	"github.com/oriel-beck/dgw/internal/rest"
	"github.com/oriel-beck/dgw/internal/store"
)

// keyRESTSecret holds the secret dgw generated for a bot, so its instances
// keep working across restarts.
const keyRESTSecret = "rest.secret"

// front is dgw's HTTP server: every bot's REST proxy and state endpoints,
// picked by the REST secret a request carries, plus health and metrics
// over every bot.
type front struct {
	srv  *http.Server
	url  string
	addr string // the listen address
	// forward, if set, may serve a REST or state request instead (a
	// standby rest process forwarding it); it reports whether it did.
	forward atomic.Pointer[func(w http.ResponseWriter, r *http.Request) bool]
	// link, if set, serves GET /dgw/v1/gateway (TRANSPORT=gateway).
	link atomic.Pointer[link.Server]
	// memory, if set, holds the queues (TRANSPORT=gateway), for metrics.
	memory atomic.Pointer[membroker.Broker]
	done   chan struct{}
	// base reports whether the parts outside the bots are ready (the bot
	// manager's control connection).
	base func() bool
	log  *slog.Logger

	mu       sync.RWMutex
	bots     []*botHTTP
	bySecret map[[32]byte]*botHTTP // by the secret's SHA-256
	byApp    map[uint64]*botHTTP
}

// botHTTP is one bot's part of the front.
type botHTTP struct {
	status  *status
	handler http.Handler
	front   *front // once added
	mu      sync.Mutex
	app     uint64 // 0 until known
	secret  string // "" until known
}

func (b *botHTTP) set(app uint64, secret string) {
	if b.front != nil {
		b.front.mu.Lock()
		defer b.front.mu.Unlock()
		b.front.unindex(b)
	}
	b.mu.Lock()
	b.app, b.secret = app, secret
	b.mu.Unlock()
	if b.front != nil {
		b.front.index(b)
	}
}

func (b *botHTTP) get() (uint64, string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.app, b.secret
}

// startFront listens on listen ("" picks a free port on 127.0.0.1, for
// tests). url is the REST base URL for instances ("" derives it).
func startFront(listen, url string, base func() bool, log *slog.Logger) (*front, error) {
	if listen == "" {
		listen = "127.0.0.1:0"
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, fmt.Errorf("REST proxy: %w", err)
	}
	if url == "" {
		url = defaultURL(ln.Addr().(*net.TCPAddr))
	}
	f := &front{url: url, addr: ln.Addr().String(), done: make(chan struct{}), base: base, log: log,
		bySecret: map[[32]byte]*botHTTP{}, byApp: map[uint64]*botHTTP{}}
	mux := http.NewServeMux()
	mux.Handle(rest.Prefix+"/", http.HandlerFunc(f.serveBot))
	mux.Handle(StatePrefix+"/", http.HandlerFunc(f.serveBot))
	mux.HandleFunc("GET "+link.Path, func(w http.ResponseWriter, r *http.Request) {
		if l := f.link.Load(); l != nil {
			l.ServeHTTP(w, r)
			return
		}
		stateError(w, http.StatusNotFound, "GATEWAY_OFF", "instances connect to RabbitMQ (TRANSPORT=rabbitmq)")
	})
	f.health(mux)
	f.srv = &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		defer close(f.done)
		if err := f.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("REST proxy stopped", "err", err)
		}
	}()
	log.Info("REST proxy listening", "addr", ln.Addr().String(), "url", url)
	return f, nil
}

// stop lets requests in flight finish for up to timeout.
func (f *front) stop(timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_ = f.srv.Shutdown(ctx)
	<-f.done
}

// add serves a bot until remove is called.
func (f *front) add(b *botHTTP) (remove func()) {
	f.mu.Lock()
	f.bots = append(f.bots, b)
	b.front = f
	f.index(b)
	f.mu.Unlock()
	return func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.unindex(b)
		for i, x := range f.bots {
			if x == b {
				f.bots = append(f.bots[:i], f.bots[i+1:]...)
				return
			}
		}
	}
}

// index and unindex keep the lookups of pick; f.mu is held.
func (f *front) index(b *botHTTP) {
	if app, secret := b.get(); secret != "" {
		f.bySecret[sha256.Sum256([]byte(secret))], f.byApp[app] = b, b
	}
}

func (f *front) unindex(b *botHTTP) {
	app, secret := b.get()
	if h := sha256.Sum256([]byte(secret)); f.bySecret[h] == b {
		delete(f.bySecret, h)
	}
	if f.byApp[app] == b {
		delete(f.byApp, app)
	}
}

func (f *front) list() []*botHTTP {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return append([]*botHTTP(nil), f.bots...)
}

// pick finds the bot a request is for: by its secret, or for a path that
// carries its own token, by the webhook's application ID, else any bot
// (such routes have no per-bot limits).
func (f *front) pick(r *http.Request) *botHTTP {
	auth, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bot ")
	f.mu.RLock()
	defer f.mu.RUnlock()
	if auth != "" {
		// Looked up by hash, so the time taken says nothing about the
		// secrets.
		if b := f.bySecret[sha256.Sum256([]byte(auth))]; b != nil {
			return b
		}
	}
	own, webhook := rest.OwnToken(r.Method, r.URL.EscapedPath())
	if !own {
		return nil
	}
	if b := f.byApp[webhook]; webhook != 0 && b != nil {
		return b
	}
	for _, b := range f.bots {
		if _, secret := b.get(); secret != "" {
			return b
		}
	}
	return nil
}

func (f *front) serveBot(w http.ResponseWriter, r *http.Request) {
	if fw := f.forward.Load(); fw != nil && (*fw)(w, r) {
		return
	}
	if b := f.pick(r); b != nil {
		b.handler.ServeHTTP(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, StatePrefix+"/") {
		stateError(w, http.StatusUnauthorized, "UNAUTHORIZED", "missing or wrong Authorization: Bot <REST secret>")
		return
	}
	f.log.Warn("rejected a request with a wrong or missing secret", "path", r.URL.Path, "remote", r.RemoteAddr)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Dgw-Local", "true")
	w.WriteHeader(http.StatusUnauthorized)
	_, _ = w.Write([]byte(`{"message":"401: Unauthorized","code":0}`))
}

// readiness combines every bot's.
func (f *front) readiness() Readiness {
	up := f.base() // dgw's own control connection
	r := Readiness{Ready: up, Broker: up, Token: true, Bots: map[string]Readiness{}}
	ready, total := 0, 0
	for _, b := range f.list() {
		br := b.status.readiness()
		app, _ := b.get()
		key := "unknown"
		if app != 0 {
			key = strconv.FormatUint(app, 10)
		}
		r.Bots[key] = br
		r.Ready = r.Ready && br.Ready
		r.Broker = r.Broker && br.Broker
		r.Token = r.Token && br.Token
		var n, m int
		_, _ = fmt.Sscanf(br.ShardsReady, "%d/%d", &n, &m)
		ready, total = ready+n, total+m
	}
	r.ShardsReady = fmt.Sprintf("%d/%d", ready, total)
	return r
}

// health serves, without the REST secret:
//
//	GET /healthz   200 while the process runs
//	GET /readyz    200 when every bot is ready (every shard and RabbitMQ
//	               connected, Discord accepts the token); 503 otherwise
//	GET /metrics   Prometheus metrics
func (f *front) health(mux *http.ServeMux) {
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		rd := f.readiness()
		w.Header().Set("Content-Type", "application/json")
		if !rd.Ready {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(rd)
	})
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		&collector{bots: f.list, front: f}, eventsPublished, eventLatency, tokenChecks)
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
}

// newBotHTTP makes a bot's REST proxy and state endpoints. The front
// refuses its requests until set gives it the application and secret.
func newBotHTTP(ctx context.Context, cfg Config, log *slog.Logger) (*botHTTP, error) {
	rcfg := rest.Config{Token: cfg.Token, APIURL: cfg.APIURL,
		GlobalPerSecond: cfg.RESTGlobalPerSecond, MaxBody: cfg.RESTMaxBody, MaxTotalBody: cfg.RESTMaxTotalBody,
		IPBudget: cfg.ipBudget, Logger: log}
	if cfg.REST != nil {
		cfg.REST(&rcfg)
	}
	proxy, err := rest.New(rcfg)
	if err != nil {
		return nil, err
	}
	st := &status{proxy: proxy}
	mux := http.NewServeMux()
	mux.Handle(rest.Prefix+"/", proxy)
	mux.Handle(StatePrefix+"/", stateHandler(st.cache, proxy.Authorized))
	go proxy.Run(ctx)
	return &botHTTP{status: st, handler: mux}, nil
}

// setBot gives the bot's proxy its secret (generated once and saved in the
// bot's store) and the cache to serve, and returns the secret to hand to
// instances.
func (b *botHTTP) setBot(ctx context.Context, cfg Config, appID uint64, st store.Store, state cache.Cache, log *slog.Logger) (string, error) {
	secret, shared := cfg.restSecret, ""
	if secret == "" {
		var err error
		if secret, err = generatedSecret(ctx, st, cfg.box, appID); err != nil {
			return "", fmt.Errorf("REST proxy secret: %w", err)
		}
		shared = secret
	}
	b.status.proxy.SetSecret(secret)
	b.status.state.Store(&state)
	b.set(appID, secret)
	log.Info("REST proxy ready for instances", "secret", map[bool]string{
		true: "generated (sent to instances when they register)", false: "fixed by a test"}[shared != ""])
	return shared, nil
}

// restSecretLabel seals a bot's REST secret in its store.
func restSecretLabel(app uint64) string { return "restsecret:" + strconv.FormatUint(app, 10) }

// loadRESTSecret returns bot app's saved REST secret, sealed with
// TOKEN_KEY. A secret saved unsealed by an older dgw is sealed now.
func loadRESTSecret(ctx context.Context, st store.Store, box *joinkey.Box, app uint64) (secret string, ok bool, err error) {
	if box == nil {
		return "", false, errors.New("no TOKEN_KEY to open the REST secret with")
	}
	b, ok, err := st.LoadValue(ctx, keyRESTSecret)
	if err != nil || !ok || len(b) == 0 {
		return "", false, err
	}
	plain, err := box.Open(restSecretLabel(app), b)
	if err == nil {
		return string(plain), true, nil
	}
	if !isPlainSecret(b) {
		return "", false, fmt.Errorf("the bot's REST secret: %w", err)
	}
	if err := st.SaveValue(ctx, keyRESTSecret, box.Seal(restSecretLabel(app), b)); err != nil {
		return "", false, err
	}
	return string(b), true, nil
}

// isPlainSecret reports whether b is a secret as older versions saved it:
// 64 hex digits.
func isPlainSecret(b []byte) bool {
	if len(b) != 64 {
		return false
	}
	_, err := hex.DecodeString(string(b))
	return err == nil
}

// generatedSecret returns bot app's REST secret, generating and saving
// (sealed) one the first time.
func generatedSecret(ctx context.Context, st store.Store, box *joinkey.Box, app uint64) (string, error) {
	secret, ok, err := loadRESTSecret(ctx, st, box, app)
	if err != nil || ok {
		return secret, err
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	secret = hex.EncodeToString(raw)
	return secret, st.SaveValue(ctx, keyRESTSecret, box.Seal(restSecretLabel(app), []byte(secret)))
}

// defaultURL is the proxy's URL for instances when REST_URL is unset.
func defaultURL(a *net.TCPAddr) string {
	host := a.IP.String()
	if a.IP.IsUnspecified() {
		host, _ = os.Hostname()
	}
	return "http://" + net.JoinHostPort(host, fmt.Sprint(a.Port)) + rest.Prefix
}
