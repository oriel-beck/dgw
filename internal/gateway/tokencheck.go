package gateway

import (
	"context"
	"crypto/hmac"
	"encoding/base64"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/oriel-beck/dgw/internal/discord"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/internal/rest"
)

// In a cluster, control checks the token of a joining bot through the rest
// role, so only the rest role talks to Discord: GET /api/v10/applications/@me
// with the new token as Authorization and TokenCheckHeader proving the
// request comes from a dgw process with the same TOKEN_KEY. The rest role
// sends it to Discord as is and answers with Discord's response.
const TokenCheckHeader = "X-Dgw-Token-Check"

const tokenCheckLabel = "token-check"

// tokenCheckInterval paces token checks: a burst of joins with bad tokens
// must not spend the invalid request budget.
const tokenCheckInterval = 200 * time.Millisecond

var tokenChecks = prometheus.NewCounterVec(prometheus.CounterOpts{
	Name: "dgw_rest_token_checks_total",
	Help: "Token checks of joining bots answered by the rest role, by result (ok, rejected, error, bad_proof).",
}, []string{"result"})

// tokenProof proves a token check comes from a process with box's
// TOKEN_KEY.
func tokenProof(box *joinkey.Box, token string) string {
	return base64.RawURLEncoding.EncodeToString(box.MAC(tokenCheckLabel, []byte(token)))
}

// tokenChecker serves token checks in the active rest process.
type tokenChecker struct {
	box    *joinkey.Box
	apiURL string
	http   *http.Client
	log    *slog.Logger
	// invalid, if set, counts the tokens Discord refused.
	invalid *rest.IPBudget

	mu   sync.Mutex
	next time.Time
}

func newTokenChecker(box *joinkey.Box, apiURL string, log *slog.Logger) *tokenChecker {
	if apiURL == "" {
		apiURL = discord.DefaultAPIURL
	}
	return &tokenChecker{box: box, apiURL: strings.TrimSuffix(apiURL, "/"),
		http: &http.Client{Timeout: 15 * time.Second}, log: log}
}

// serve answers r if it is a token check, and reports whether it was.
func (c *tokenChecker) serve(w http.ResponseWriter, r *http.Request) bool {
	proof := r.Header.Get(TokenCheckHeader)
	if proof == "" || r.Method != http.MethodGet || r.URL.Path != rest.Prefix+"/applications/@me" {
		return false
	}
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bot ")
	got, err := base64.RawURLEncoding.DecodeString(proof)
	if !ok || err != nil || !hmac.Equal(got, c.box.MAC(tokenCheckLabel, []byte(token))) {
		tokenChecks.WithLabelValues("bad_proof").Inc()
		c.log.Warn("refused a token check with a wrong proof (is TOKEN_KEY the same on every process?)", "remote", r.RemoteAddr)
		localError(w, http.StatusForbidden, `{"message":"wrong token check proof: TOKEN_KEY differs between dgw processes?","code":0}`)
		return true
	}
	if err := c.wait(r.Context()); err != nil {
		return true // the caller went away
	}
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, c.apiURL+"/applications/@me", nil)
	if err != nil {
		localError(w, http.StatusBadGateway, `{"message":"bad API URL","code":0}`)
		return true
	}
	req.Header.Set("Authorization", "Bot "+token)
	req.Header.Set("User-Agent", discord.UserAgent)
	resp, err := c.http.Do(req)
	if err != nil {
		tokenChecks.WithLabelValues("error").Inc()
		c.log.Warn("token check: Discord did not answer", "err", err)
		localError(w, http.StatusBadGateway, `{"message":"Discord did not answer","code":0}`)
		return true
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode/100 == 2:
		tokenChecks.WithLabelValues("ok").Inc()
	case resp.StatusCode == http.StatusUnauthorized:
		tokenChecks.WithLabelValues("rejected").Inc()
		if c.invalid != nil {
			c.invalid.Add()
		}
	default:
		tokenChecks.WithLabelValues("error").Inc()
	}
	if ct := resp.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, io.LimitReader(resp.Body, 1<<20))
	return true
}

// wait paces the checks to one per tokenCheckInterval.
func (c *tokenChecker) wait(ctx context.Context) error {
	c.mu.Lock()
	now := time.Now()
	at := now
	if c.next.After(now) {
		at = c.next
	}
	c.next = at.Add(tokenCheckInterval)
	c.mu.Unlock()
	if d := at.Sub(now); d > 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
	return nil
}

func localError(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Dgw-Local", "true")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, body)
}

// tokenCheckTransport adds the proof to control's token checks.
type tokenCheckTransport struct {
	box  *joinkey.Box
	base http.RoundTripper
}

func (t tokenCheckTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bot ")
	r.Header.Set(TokenCheckHeader, tokenProof(t.box, token))
	base := t.base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(r)
}

// restRoleTokenCheck checks tokens through the rest role at restURL.
func restRoleTokenCheck(restURL string, box *joinkey.Box, log *slog.Logger) func(ctx context.Context, token string) (discord.Application, error) {
	hc := &http.Client{Timeout: 20 * time.Second, Transport: tokenCheckTransport{box: box}}
	return func(ctx context.Context, token string) (discord.Application, error) {
		api := &discord.Client{BaseURL: restURL, Token: token, HTTP: hc}
		return viaRESTRole(ctx, log, func() (discord.Application, error) { return api.Application(ctx) })
	}
}
