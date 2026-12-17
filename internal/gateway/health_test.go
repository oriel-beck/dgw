package gateway

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/oriel-beck/dgw/internal/cache"
	"github.com/oriel-beck/dgw/internal/rest"
	"github.com/oriel-beck/dgw/internal/shard"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

func get(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(b)
}

// Readiness follows the shards, RabbitMQ and the token; metrics need no
// secret.
func TestHealthAndMetrics(t *testing.T) {
	e := startGatewayWith(t, "health", fakediscord.Config{Shards: 2, Guilds: []fakediscord.Guild{{ID: 1 << 22}}},
		func(c *Config) { c.Shards = 2 }, "GUILD_MESSAGES")
	base := strings.TrimSuffix(newRPC(t, "health").register("svc", "i1", "GUILD_MESSAGES").RestURL, "/api/v10")

	if code, body := get(t, base+"/healthz"); code != 200 || body != "ok\n" {
		t.Fatalf("healthz %d %q", code, body)
	}
	var rd Readiness
	waitFor(t, "ready", func() bool {
		code, body := get(t, base+"/readyz")
		_ = json.Unmarshal([]byte(body), &rd)
		return code == 200 && rd.Ready
	})
	if rd.ShardsReady != "2/2" || !rd.Broker || !rd.Token {
		t.Fatalf("readiness %+v", rd)
	}

	e.srv.SetChannel(1<<22, map[string]any{"id": "9", "name": "c"})
	e.next()
	code, body := get(t, base+"/metrics")
	for _, want := range []string{`dgw_shard_connected{shard="1"} 1`, "dgw_broker_connected 1", "dgw_token_valid 1",
		"dgw_cache_guilds 1", `dgw_events_published_total{type="CHANNEL_CREATE"}`, "go_goroutines"} {
		if code != 200 || !strings.Contains(body, want) {
			t.Fatalf("metrics %d: no %q in\n%s", code, want, body)
		}
	}

}

// Before the shards and the publisher exist, dgw is live but not ready.
func TestNotReadyWhileStarting(t *testing.T) {
	proxy, err := rest.New(rest.Config{Token: "t", Secret: "s", APIURL: "http://127.0.0.1:1/api/v10"})
	if err != nil {
		t.Fatal(err)
	}
	st := &status{proxy: proxy, state: cache.NewMemory(nil, 1, nil)}
	if rd := st.readiness(); rd.Ready || rd.Broker || rd.ShardsReady != "0/0" || !rd.Token {
		t.Fatalf("%+v", rd)
	}
	empty := []*shard.Shard{nil}
	st.shards.Store(&empty)
	if rd := st.readiness(); rd.Ready || rd.ShardsReady != "0/1" {
		t.Fatalf("%+v", rd)
	}
}
