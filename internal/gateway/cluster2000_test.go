//go:build load

package gateway

import (
	"context"
	"encoding/json"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/testutil/instance"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

// The milestone 12 check: a simulated 2,000-shard cluster (rest, control
// and three workers in this process, PostgreSQL and Valkey) starts with
// one login per shard, survives a rolling update of every worker with no
// login, and hands every shard over to more intents, with messages
// flowing throughout and none lost. Traffic is reduced (one message per
// shard per round) and compression is off, so it fits one machine.
//
//	go test -tags load -run TestCluster2000 -v -timeout 60m ./internal/gateway
func TestCluster2000(t *testing.T) {
	const shards, capacity = 2000, 800
	var guilds []fakediscord.Guild
	for i := range shards {
		guilds = append(guilds, fakediscord.Guild{ID: guild2000(i)})
	}
	a := fakediscord.New(fakediscord.Config{Token: "token-2000", ApplicationID: 7100, BotUserID: 7101,
		Shards: shards, MaxConcurrency: 16, IdentifyInterval: time.Millisecond, SessionStartTotal: 10000,
		Guilds: guilds, ReplayBuffer: 2000})
	defer a.Close()
	e := newClusterEnv(t, a)
	e.cfg.Logger = slog.New(slog.NewTextHandler(e.logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
	e.cfg.Bot.Session = func(c *session.Config) {
		c.MinBackoff = 20 * time.Millisecond
		c.NoCompression = true
	}
	base, _ := e.rest("r1")
	e.restURL = base + "/api/v10"
	e.control("c1")
	stops := map[string]func(){}
	worker := func(id string) {
		cfg := WorkerConfig{ID: id, Capacity: capacity, Store: e.db.Open(e.t), Redis: e.rdb, AMQPURL: rabbit.URL,
			Namespace: e.ns, Isolation: IsolationVhost, Box: e.cfg.Box, Poll: 200 * time.Millisecond,
			Heartbeat: time.Second, SaveInterval: time.Second, Logger: e.cfg.Logger, Session: e.cfg.Bot.Session}
		stops[id] = e.goRun("worker "+id, func(ctx context.Context) error { return RunWorker(ctx, cfg) })
	}
	for _, w := range []string{"w1", "w2", "w3"} {
		worker(w)
	}

	// Start: one login per shard.
	began := time.Now()
	c := e.client(a.Token())
	r := c.Register("svc", "i1", "GUILDS")
	if r.Status == control.StatusRejected || r.Broker == nil {
		t.Fatalf("register: %+v", r)
	}
	sink := newCounter(t, consume(t, instance.LoginURL(rabbit.URL, r.Broker), r.Queues[0]))
	running := func(what string, workers ...string) {
		t.Helper()
		waitLong(t, 15*time.Minute, what, func() bool {
			h, total := e.holders(7100), 0
			for _, n := range h {
				total += n
			}
			for _, w := range workers {
				if h[w] == 0 {
					return false
				}
			}
			return total == shards && connected(a) == shards && len(h) == len(workers)
		})
	}
	running("2000 shards on w1-w3", "w1", "w2", "w3")
	started := time.Since(began)
	if n := a.Stats().Identifies; n != shards {
		t.Fatalf("%d logins to start %d shards", n, shards)
	}

	// Traffic: a numbered CHANNEL_CREATE per shard per round, all the way
	// through the update and the handovers.
	tr := &traffic2000{srv: a, shards: shards}
	stopTraffic := tr.start()

	// Rolling update: each worker is replaced, one at a time; the shards
	// move with planned handovers, without logging in.
	before := a.Stats().Identifies
	beganUpdate := time.Now()
	for _, step := range [][2]string{{"w1", "w4"}, {"w2", "w5"}, {"w3", "w6"}} {
		worker(step[1])
		time.Sleep(3 * time.Second) // it registers with control
		stops[step[0]]()
		waitLong(t, 10*time.Minute, step[0]+"'s shards elsewhere", func() bool { return e.holders(7100)[step[0]] == 0 })
	}
	running("2000 shards on w4-w6", "w4", "w5", "w6")
	updated := time.Since(beganUpdate)
	if n := a.Stats().Identifies; n != before {
		t.Fatalf("the rolling update logged in %d times", n-before)
	}

	// Handover: a second service adds GUILD_MESSAGES; every shard moves to
	// a session with both intents, one new login each.
	beganHandover := time.Now()
	c2 := e.client(a.Token())
	c2.BotKey = r.BotKey
	if r2 := c2.Register("svc2", "j1", "GUILD_MESSAGES"); r2.Status == control.StatusRejected {
		t.Fatalf("second service: %+v", r2)
	}
	waitLong(t, 20*time.Minute, "every shard handed over", func() bool {
		n := 0
		for _, s := range a.Sessions() {
			if s.Connected && s.Intents&(1<<9) != 0 {
				n++
			}
		}
		return n == shards
	})
	handedOver := time.Since(beganHandover)
	if n := a.Stats().Identifies - before; n != shards {
		t.Fatalf("%d logins for %d handovers", n, shards)
	}

	sent := stopTraffic()
	waitLong(t, 2*time.Minute, "every message", func() bool { return sink.count() >= sent })
	if missing := sink.missing(sent); len(missing) > 0 {
		t.Fatalf("%d of %d messages lost, e.g. %v", len(missing), sent, missing[:min(10, len(missing))])
	}
	st := a.Stats()
	t.Logf("2000 shards: started in %v, rolling update of 3 workers in %v, 2000 handovers in %v; %d messages, %d logins, %d resumes",
		started.Round(time.Second), updated.Round(time.Second), handedOver.Round(time.Second), sent, st.Identifies, st.Resumes)
}

func guild2000(shard int) uint64 { return uint64(2000+shard) << 22 }

func waitLong(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// traffic2000 renames one channel per guild, every shard in turn: the
// name carries the event's number.
type traffic2000 struct {
	srv    *fakediscord.Server
	shards int
}

func (tr *traffic2000) start() (stop func() int) {
	quit, done := make(chan struct{}), make(chan int)
	go func() {
		n := 0
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-quit:
				done <- n
				return
			case <-tick.C:
				// About 1,000 events per second over the whole cluster.
				for range 1 {
					n++
					g := guild2000(n % tr.shards)
					tr.srv.SetChannel(g, map[string]any{"id": strconv.FormatUint(g+1, 10), "name": "c" + strconv.Itoa(n)})
				}
			}
		}
	}()
	return func() int { close(quit); return <-done }
}

// counter collects the numbers of the channel events delivered.
type counter struct {
	mu   sync.Mutex
	seen map[int]bool
}

func newCounter(t *testing.T, msgs <-chan amqp.Delivery) *counter {
	c := &counter{seen: map[int]bool{}}
	go func() {
		for d := range msgs {
			if d.Type != "CHANNEL_CREATE" && d.Type != "CHANNEL_UPDATE" {
				continue
			}
			var ev struct {
				Name string `json:"name"`
			}
			_ = json.Unmarshal(d.Body, &ev)
			if n, err := strconv.Atoi(strings.TrimPrefix(ev.Name, "c")); err == nil {
				c.mu.Lock()
				c.seen[n] = true
				c.mu.Unlock()
			}
		}
	}()
	return c
}

func (c *counter) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.seen)
}

func (c *counter) missing(sent int) []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []int
	for i := 1; i <= sent; i++ {
		if !c.seen[i] {
			out = append(out, i)
		}
	}
	return out
}
