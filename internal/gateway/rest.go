package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/oriel-beck/dgw/internal/cache"
	"github.com/oriel-beck/dgw/internal/rest"
	"github.com/oriel-beck/dgw/internal/store"
)

// keyRESTSecret holds the secret dgw generated when REST_PROXY_SECRET is
// unset, so instances keep working across restarts.
const keyRESTSecret = "rest.secret"

// restServer is the running REST proxy.
type restServer struct {
	proxy *rest.Proxy
	srv   *http.Server
	url   string
	// shared is the secret to hand to instances: set only when dgw
	// generated it.
	shared string
	done   chan struct{}
	status *status
}

// startREST starts the proxy on cfg.RESTListen and returns it. It refuses
// instances until setBot gives it the bot's secret and cache. Stop it with
// stop.
func startREST(ctx context.Context, cfg Config, log *slog.Logger) (*restServer, error) {
	rcfg := rest.Config{Token: cfg.Token, APIURL: cfg.APIURL,
		GlobalPerSecond: cfg.RESTGlobalPerSecond, MaxBody: cfg.RESTMaxBody, MaxTotalBody: cfg.RESTMaxTotalBody, Logger: log}
	if cfg.REST != nil {
		cfg.REST(&rcfg)
	}
	proxy, err := rest.New(rcfg)
	if err != nil {
		return nil, err
	}
	listen := cfg.RESTListen
	if listen == "" {
		listen = "127.0.0.1:0"
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, fmt.Errorf("REST proxy: %w", err)
	}
	url := cfg.RESTURL
	if url == "" {
		url = defaultURL(ln.Addr().(*net.TCPAddr))
	}
	mux := http.NewServeMux()
	mux.Handle(rest.Prefix+"/", proxy)
	st := &status{proxy: proxy}
	mux.Handle(StatePrefix+"/", stateHandler(st.cache, proxy.Authorized))
	health := healthHandler(st)
	for _, p := range []string{"/healthz", "/readyz", "/metrics"} {
		mux.Handle(p, health)
	}
	rs := &restServer{proxy: proxy, url: url, done: make(chan struct{}), status: st,
		srv: &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}}
	go func() {
		defer close(rs.done)
		if err := rs.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("REST proxy stopped", "err", err)
		}
	}()
	go proxy.Run(ctx)
	log.Info("REST proxy listening", "addr", ln.Addr().String(), "url", url)
	return rs, nil
}

// setBot gives the proxy the bot's secret (REST_PROXY_SECRET, or one
// generated and saved in the bot's store) and the cache to serve.
func (rs *restServer) setBot(ctx context.Context, cfg Config, st store.Store, state cache.Cache, log *slog.Logger) error {
	secret := cfg.RESTSecret
	if secret == "" {
		var err error
		if secret, err = generatedSecret(ctx, st); err != nil {
			return fmt.Errorf("REST proxy secret: %w", err)
		}
		rs.shared = secret
	}
	rs.proxy.SetSecret(secret)
	rs.status.state.Store(&state)
	log.Info("REST proxy ready for instances", "secret", map[bool]string{
		true: "generated (sent to instances when they register)", false: "REST_PROXY_SECRET"}[rs.shared != ""])
	return nil
}

// stop lets requests in flight finish for up to timeout.
func (rs *restServer) stop(timeout time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	_ = rs.srv.Shutdown(ctx)
	<-rs.done
}

func generatedSecret(ctx context.Context, st store.Store) (string, error) {
	b, ok, err := st.LoadValue(ctx, keyRESTSecret)
	if err != nil {
		return "", err
	}
	if ok && len(b) > 0 {
		return string(b), nil
	}
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	secret := hex.EncodeToString(raw)
	return secret, st.SaveValue(ctx, keyRESTSecret, []byte(secret))
}

// defaultURL is the proxy's URL for instances when REST_URL is unset.
func defaultURL(a *net.TCPAddr) string {
	host := a.IP.String()
	if a.IP.IsUnspecified() {
		host, _ = os.Hostname()
	}
	return "http://" + net.JoinHostPort(host, fmt.Sprint(a.Port)) + rest.Prefix
}
