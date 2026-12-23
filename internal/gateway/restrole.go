package gateway

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/valkey-io/valkey-go"

	"github.com/oriel-beck/dgw/internal/cache"
	"github.com/oriel-beck/dgw/internal/cluster"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/internal/rest"
	"github.com/oriel-beck/dgw/internal/store"
)

// RESTRoleConfig configures a rest process of a cluster (dgw rest).
type RESTRoleConfig struct {
	// ID names this process (lease holder).
	ID string
	// Store is PostgreSQL (a store.Cluster); Box opens the bot tokens.
	Store store.Store
	Box   *joinkey.Box
	// Redis serves the guild state. Nil: only /self (CACHE=off).
	Redis valkey.Client
	// Listen is where it serves; AdvertiseURL is how the other rest
	// process reaches this one (default http://<listen address>, with
	// the host name when it listens on every address).
	Listen, AdvertiseURL string
	// Discord and proxy settings, as for dgw all.
	APIURL                        string
	RESTGlobalPerSecond           int
	RESTMaxBody, RESTMaxTotalBody int64
	// Reload is how often the active process picks up joined and left
	// bots (default 2s). Lease timings for tests.
	Reload               time.Duration
	LeaseTTL, LeaseRenew time.Duration
	Logger               *slog.Logger
}

// RunREST runs a rest process until ctx ends. Only the active process
// (the rest lease holder) talks to Discord, so one process counts the
// rate limits; a standby forwards every request to it.
func RunREST(ctx context.Context, cfg RESTRoleConfig) error {
	cl, ok := cfg.Store.(store.Cluster)
	if !ok {
		return errors.New("dgw rest: the store must be PostgreSQL")
	}
	if cfg.Reload <= 0 {
		cfg.Reload = 2 * time.Second
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	log = log.With("rest", cfg.ID)
	var active atomic.Bool
	var fwd atomic.Pointer[httputil.ReverseProxy]
	f, err := startFront(cfg.Listen, "", func() bool { return active.Load() || fwd.Load() != nil }, log)
	if err != nil {
		return err
	}
	defer f.stop(10 * time.Second)
	checker := newTokenChecker(cfg.Box, cfg.APIURL, log)
	budget := rest.NewIPBudget(0, 0)
	checker.invalid = budget
	forward := func(w http.ResponseWriter, r *http.Request) bool {
		if active.Load() {
			return checker.serve(w, r)
		}
		if p := fwd.Load(); p != nil {
			p.ServeHTTP(w, r)
			return true
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Dgw-Local", "true")
		w.Header().Set("Retry-After", "5")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"message":"no active rest process yet","code":0}`))
		return true
	}
	f.forward.Store(&forward)
	advertise := cfg.AdvertiseURL
	if advertise == "" {
		advertise = defaultAdvertise(f.addr)
	}

	// The standby side: follow the active process's address.
	go func() {
		var last string
		for {
			ls, err := cl.Leases(ctx, "rest")
			target := ""
			if err == nil && len(ls) == 1 && ls[0].Valid && ls[0].Holder != cfg.ID {
				target = string(ls[0].Info)
			}
			if target != last {
				last = target
				if u, err := url.Parse(target); target != "" && err == nil {
					p := httputil.NewSingleHostReverseProxy(u)
					p.ErrorHandler = func(w http.ResponseWriter, r *http.Request, err error) {
						w.Header().Set("X-Dgw-Local", "true")
						w.Header().Set("Retry-After", "1")
						w.WriteHeader(http.StatusBadGateway)
					}
					fwd.Store(p)
					log.Info("standby: forwarding requests to the active rest process", "to", target)
				} else {
					fwd.Store(nil)
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Second):
			}
		}
	}()

	return cluster.RunActive(ctx, cluster.ActiveConfig{Store: cl, Name: "rest", Holder: cfg.ID,
		Info: []byte(advertise), TTL: cfg.LeaseTTL, Renew: cfg.LeaseRenew, Logger: log},
		func(ctx context.Context) error {
			active.Store(true)
			defer active.Store(false)
			return serveBots(ctx, cfg, f, budget, log)
		})
}

// restBot is a bot served by the active rest process.
type restBot struct {
	token     []byte // sealed, as saved
	rawSecret []byte // sealed, as saved
	remove    func()
	cancel    context.CancelFunc
}

// serveBots keeps a proxy for every joined bot until ctx ends.
func serveBots(ctx context.Context, cfg RESTRoleConfig, f *front, budget *rest.IPBudget, log *slog.Logger) error {
	bots := map[uint64]*restBot{}
	defer func() {
		for _, b := range bots {
			b.remove()
			b.cancel()
		}
	}()
	for {
		apps, err := cfg.Store.Apps(ctx)
		if err == nil {
			seen := map[uint64]bool{}
			for _, app := range apps {
				st := cfg.Store.App(app)
				sealed, ok, err := st.LoadValue(ctx, keyBotToken)
				if err != nil || !ok {
					continue
				}
				rawSecret, ok, err := st.LoadValue(ctx, keyRESTSecret)
				if err != nil || !ok {
					continue // control has not finished setting the bot up
				}
				seen[app] = true
				if b := bots[app]; b != nil && bytes.Equal(b.token, sealed) && bytes.Equal(b.rawSecret, rawSecret) {
					continue
				}
				secret, ok, err := loadRESTSecret(ctx, st, cfg.Box, app)
				if err != nil || !ok {
					log.Error("cannot open a bot's REST secret", "app", app, "err", err)
					continue
				}
				token, err := cfg.Box.Open(tokenLabel(app), sealed)
				if err != nil {
					log.Error("cannot open a bot token", "app", app, "err", err)
					continue
				}
				if b := bots[app]; b != nil {
					b.remove()
					b.cancel()
				}
				bctx, cancel := context.WithCancel(ctx)
				blog := log.With("app", app)
				bh, err := newBotHTTP(bctx, Config{Token: string(token), APIURL: cfg.APIURL,
					RESTGlobalPerSecond: cfg.RESTGlobalPerSecond, RESTMaxBody: cfg.RESTMaxBody,
					RESTMaxTotalBody: cfg.RESTMaxTotalBody, ipBudget: budget}, blog)
				if err != nil {
					cancel()
					log.Error("cannot start a bot's REST proxy", "app", app, "err", err)
					continue
				}
				var state cache.Cache
				if cfg.Redis != nil {
					state = cache.NewRedis(cfg.Redis, app, 0, blog)
				} else {
					state = cache.NewSelfOnly(st, 0, blog)
				}
				bh.status.setApp(strconv.FormatUint(app, 10)) // the metrics' app label
				bh.status.proxy.SetSecret(string(secret))
				bh.status.state.Store(&state)
				bh.set(app, string(secret))
				bots[app] = &restBot{token: sealed, rawSecret: rawSecret, remove: f.add(bh), cancel: cancel}
				blog.Info("serving the bot's REST proxy")
			}
			for app, b := range bots {
				if !seen[app] {
					b.remove()
					b.cancel()
					delete(bots, app)
					log.Info("bot left: its REST proxy is gone", "app", app)
				}
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(cfg.Reload):
		}
	}
}

// defaultAdvertise is http://<addr>, with the host name in place of an
// unspecified address (0.0.0.0 or ::): in a container that is the name
// the other containers reach it by.
func defaultAdvertise(addr string) string {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return "http://" + addr
	}
	if ip := net.ParseIP(host); host == "" || ip != nil && ip.IsUnspecified() {
		if h, err := os.Hostname(); err == nil && h != "" {
			host = h
		}
	}
	return "http://" + net.JoinHostPort(host, port)
}
