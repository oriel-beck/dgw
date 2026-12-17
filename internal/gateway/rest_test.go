package gateway

import (
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/oriel-beck/dgw/test/fakediscord"
)

func proxyCall(t *testing.T, url, auth string) int {
	t.Helper()
	req, _ := http.NewRequest("POST", url+"/channels/1/messages", strings.NewReader(`{"content":"hi"}`))
	req.Header.Set("Authorization", auth)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

// Without REST_PROXY_SECRET, instances learn the proxy's URL and a
// generated secret when they register, and the proxy forwards with the bot
// token.
func TestRESTProxyGeneratedSecret(t *testing.T) {
	e := startGatewayWith(t, "restgen", fakediscord.Config{}, nil, "GUILD_MESSAGES")
	rep := newRPC(t, "restgen").register("svc", "i1", "GUILD_MESSAGES")
	if !strings.HasPrefix(rep.RestURL, "http://127.0.0.1:") || !strings.HasSuffix(rep.RestURL, "/api/v10") || len(rep.RestSecret) != 64 {
		t.Fatalf("reply %+v", rep)
	}
	if code := proxyCall(t, rep.RestURL, "Bot "+rep.RestSecret); code != 200 {
		t.Fatalf("status %d", code)
	}
	if code := proxyCall(t, rep.RestURL, "Bot "+e.srv.Token()); code != 401 {
		t.Fatalf("the bot token works as a secret: %d", code)
	}
	reqs := e.srv.RESTRequests()
	if len(reqs) != 1 || reqs[0].Header.Get("Authorization") != "Bot "+e.srv.Token() {
		t.Fatalf("requests %+v", reqs)
	}
}

// A secret the operator set is never sent over RabbitMQ.
func TestRESTProxyOperatorSecret(t *testing.T) {
	e := startGatewayWith(t, "restset", fakediscord.Config{}, func(c *Config) { c.RESTSecret = "operator-secret" }, "GUILD_MESSAGES")
	rep := newRPC(t, "restset").register("svc", "i1", "GUILD_MESSAGES")
	if rep.RestURL == "" || rep.RestSecret != "" {
		t.Fatalf("reply %+v", rep)
	}
	if code := proxyCall(t, rep.RestURL, "Bot operator-secret"); code != 200 {
		t.Fatalf("status %d", code)
	}
	if len(e.srv.RESTRequests()) != 1 {
		t.Fatal("not forwarded")
	}
}

// The generated secret is kept in the store, so instances keep working
// across restarts.
func TestGeneratedSecretKept(t *testing.T) {
	st := openStore(t)
	a, err := generatedSecret(context.Background(), st)
	if err != nil {
		t.Fatal(err)
	}
	b, err := generatedSecret(context.Background(), st)
	if err != nil || a != b || len(a) != 64 {
		t.Fatalf("%q %q %v", a, b, err)
	}
	if c, _ := generatedSecret(context.Background(), openStore(t)); c == a {
		t.Fatal("two stores share a secret")
	}
}
