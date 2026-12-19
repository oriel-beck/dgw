package gateway

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/rest"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/shard"
	"github.com/oriel-beck/dgw/internal/testutil"
	"github.com/oriel-beck/dgw/spec/spectest"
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
	_, body := get(t, base+"/readyz")
	spectest.Validate(t, "http.openapi.json#/components/schemas/Readiness", []byte(body))

	e.srv.SetChannel(1<<22, map[string]any{"id": "9", "name": "c"})
	e.next()
	// The confirm can come just after the consumer got the event.
	waitFor(t, "the confirm's latency", func() bool {
		_, body := get(t, base+"/metrics")
		const k = `dgw_event_latency_seconds_count{app="1000",stage="confirmed"} `
		return strings.Contains(body, k) && !strings.Contains(body, k+"0\n")
	})
	code, body := get(t, base+"/metrics")
	for _, want := range []string{`dgw_shard_connected{app="1000",shard="1"} 1`, `dgw_broker_connected{app="1000"} 1`,
		`dgw_token_valid{app="1000"} 1`, `dgw_cache_guilds{app="1000"} 1`,
		`dgw_events_published_total{app="1000",type="CHANNEL_CREATE"}`, "go_goroutines",
		`dgw_event_latency_seconds_count{app="1000",stage="queued"}`, `dgw_event_latency_seconds_count{app="1000",stage="confirmed"}`} {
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
	st := &status{proxy: proxy}
	if rd := st.readiness(); rd.Ready || rd.Broker || rd.ShardsReady != "0/0" || !rd.Token {
		t.Fatalf("%+v", rd)
	}
	fl := newFleet(1)
	fl.add(shard.New(shard.Config{Count: 1})) // not running yet
	st.fleet.Store(fl)
	if rd := st.readiness(); rd.Ready || rd.ShardsReady != "0/1" {
		t.Fatalf("%+v", rd)
	}
}

// A rejected token keeps dgw up and not ready, checking the token again,
// instead of exiting into a restart loop; once accepted, it starts.
func TestRejectedTokenWaits(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 200 * time.Millisecond})
	t.Cleanup(srv.Close)
	srv.SetTokenValid(false)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- Run(ctx, Config{box: testBox(), Token: srv.Token(), APIURL: srv.URL() + "/api/v10", AMQPURL: rabbit.URL,
			Namespace: "badtoken", IdentifyInterval: 10 * time.Millisecond, Logger: logger(), Store: openStore(t),
			RESTListen: addr, TokenRecheck: 300 * time.Millisecond,
			Session: func(c *session.Config) { c.MinBackoff = 20 * time.Millisecond }})
	}()
	base := "http://" + addr
	var rd Readiness
	waitFor(t, "not ready, token rejected", func() bool {
		resp, err := http.Get(base + "/readyz")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		_ = json.NewDecoder(resp.Body).Decode(&rd)
		return resp.StatusCode == 503 && !rd.Token
	})
	if code, _ := get(t, base+"/healthz"); code != 200 {
		t.Fatalf("healthz %d", code)
	}
	// It keeps checking, at the recheck interval, without exiting.
	time.Sleep(time.Second)
	select {
	case err := <-done:
		t.Fatalf("Run returned: %v", err)
	default:
	}
	if n := srv.RESTStats().Unauthorized; n < 2 || n > 5 {
		t.Fatalf("%d rejected checks in about a second, want one per 300ms", n)
	}
	if _, body := get(t, base+"/metrics"); !strings.Contains(body, `dgw_token_valid{app="unknown"} 0`) {
		t.Fatalf("metrics:\n%s", body)
	}

	srv.SetTokenValid(true)
	waitFor(t, "ready", func() bool {
		code, body := get(t, base+"/readyz")
		_ = json.Unmarshal([]byte(body), &rd)
		return code == 200 && rd.Ready && rd.Token
	})

	// Stopping while waiting is a clean shutdown.
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("gateway did not stop")
	}
}

// Shutting down while the token is rejected returns nil.
func TestRejectedTokenShutdown(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{})
	t.Cleanup(srv.Close)
	srv.SetTokenValid(false)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	err := Run(ctx, Config{box: testBox(), Token: srv.Token(), APIURL: srv.URL() + "/api/v10", AMQPURL: "amqp://127.0.0.1:1",
		Logger: logger(), Store: openStore(t)})
	if err != nil {
		t.Fatal(err)
	}
	if srv.RESTStats().Unauthorized != 1 {
		t.Fatalf("%d checks", srv.RESTStats().Unauthorized)
	}
}

// With no bot joined, readiness follows dgw's own control connection.
func TestReadinessWithoutBots(t *testing.T) {
	var up atomic.Bool
	f, err := startFront("127.0.0.1:0", "", up.Load, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	defer f.stop(time.Second)
	if r := f.readiness(); r.Ready || r.Broker || !r.Token || r.ShardsReady != "0/0" || len(r.Bots) != 0 {
		t.Fatalf("control down: %+v", r)
	}
	up.Store(true)
	if r := f.readiness(); !r.Ready || !r.Broker || !r.Token {
		t.Fatalf("control up: %+v", r)
	}
}
