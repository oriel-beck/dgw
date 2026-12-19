package gateway

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"testing"

	"github.com/oriel-beck/dgw/internal/joinkey"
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

// Instances learn the proxy's URL and the bot's generated secret when they
// register, and the proxy forwards with the bot token.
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

// The generated secret is kept in the store, sealed with TOKEN_KEY, so
// instances keep working across restarts; one saved unsealed by an older
// dgw is sealed on first use.
func TestGeneratedSecretKept(t *testing.T) {
	ctx := context.Background()
	tk, _ := joinkey.NewTokenKey()
	box, err := joinkey.NewBox(tk)
	if err != nil {
		t.Fatal(err)
	}
	st := openStore(t)
	a, err := generatedSecret(ctx, st, box, 1)
	if err != nil {
		t.Fatal(err)
	}
	b, err := generatedSecret(ctx, st, box, 1)
	if err != nil || a != b || len(a) != 64 {
		t.Fatalf("%q %q %v", a, b, err)
	}
	if raw, _, _ := st.LoadValue(ctx, keyRESTSecret); bytes.Contains(raw, []byte(a)) {
		t.Fatal("the REST secret is saved in plain text")
	}
	if _, _, err := loadRESTSecret(ctx, st, box, 2); err == nil {
		t.Fatal("the secret opened for another bot")
	}
	if c, _ := generatedSecret(ctx, openStore(t), box, 1); c == a {
		t.Fatal("two stores share a secret")
	}

	old := openStore(t)
	plain := strings.Repeat("ab", 32)
	if err := old.SaveValue(ctx, keyRESTSecret, []byte(plain)); err != nil {
		t.Fatal(err)
	}
	if s, err := generatedSecret(ctx, old, box, 1); err != nil || s != plain {
		t.Fatalf("an unsealed secret: %q %v", s, err)
	}
	if raw, _, _ := old.LoadValue(ctx, keyRESTSecret); bytes.Contains(raw, []byte(plain)) {
		t.Fatal("the old secret was not sealed")
	}
	if s, ok, err := loadRESTSecret(ctx, old, box, 1); err != nil || !ok || s != plain {
		t.Fatalf("after sealing: %q %v %v", s, ok, err)
	}
}
