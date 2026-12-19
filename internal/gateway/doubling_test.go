package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/shard"
	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/internal/testutil"
	"github.com/oriel-beck/dgw/spec"
	"github.com/oriel-beck/dgw/spec/spectest"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

func TestPlanLayout(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	row := func(id, count int) store.ShardState {
		return store.ShardState{ShardID: id, ShardCount: count, SessionID: fmt.Sprintf("s%d-%d", id, count)}
	}
	type want struct{ id, count int }
	for _, c := range []struct {
		name        string
		recommended int
		configured  int
		saved       []store.ShardState
		want        []want
		stale       int
	}{
		{"fresh", 2, 0, nil, []want{{0, 2}, {1, 2}}, 0},
		{"configured", 2, 3, []store.ShardState{row(0, 2)}, []want{{0, 3}, {1, 3}, {2, 3}}, 0},
		{"saved wins", 1, 0, []store.ShardState{row(0, 2), row(1, 2)}, []want{{0, 2}, {1, 2}}, 0},
		{"doubled", 2, 0, []store.ShardState{row(0, 4), row(1, 4), row(2, 4), row(3, 4)},
			[]want{{0, 4}, {1, 4}, {2, 4}, {3, 4}}, 0},
		// Shard 0 of 2 split; shard 1 not yet. The old row of 0 was not
		// deleted before the restart.
		{"interrupted", 2, 0, []store.ShardState{row(0, 2), row(1, 2), row(0, 4), row(2, 4)},
			[]want{{0, 4}, {1, 2}, {2, 4}}, 1},
		// Shard 1 of 2 split, its old row already deleted.
		{"interrupted, deleted", 2, 0, []store.ShardState{row(0, 2), row(1, 4), row(3, 4)},
			[]want{{0, 2}, {1, 4}, {3, 4}}, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			slots, stale := planLayout(c.recommended, c.configured, c.saved, log)
			var got []want
			for _, s := range slots {
				got = append(got, want{s.id, s.count})
				if s.saved != nil && (s.saved.ShardID != s.id || s.saved.ShardCount != s.count) {
					t.Errorf("slot %d/%d resumes %d/%d", s.id, s.count, s.saved.ShardID, s.saved.ShardCount)
				}
				if s.saved == nil && len(c.saved) > 0 && c.configured == 0 {
					t.Errorf("slot %d/%d resumes nothing", s.id, s.count)
				}
			}
			if fmt.Sprint(got) != fmt.Sprint(c.want) || len(stale) != c.stale {
				t.Fatalf("layout %v, stale %v; want %v and %d stale", got, stale, c.want, c.stale)
			}
		})
	}
}

// doubling runs dgw against one fake server and state file, restartable.
type doubling struct {
	t      *testing.T
	srv    *fakediscord.Server
	db     testutil.StoreDB
	ns     string
	msgs   <-chan amqp.Delivery
	status <-chan amqp.Delivery // shards.changed
	tweak  func(*Config)
}

func newDoubling(t *testing.T, ns string, fcfg fakediscord.Config, tweak func(*Config)) *doubling {
	testutil.NeedRabbit(t, rabbit)
	if fcfg.HeartbeatInterval == 0 {
		fcfg.HeartbeatInterval = time.Second
	}
	srv := fakediscord.New(fcfg)
	t.Cleanup(srv.Close)
	conn, err := amqp.Dial(rabbit.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	names := broker.Names{Namespace: ns}
	if err := broker.DeclareExchanges(ch, names); err != nil {
		t.Fatal(err)
	}
	q := ns + ".test"
	if _, err := ch.QueueDeclare(q, false, true, true, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := ch.QueueBind(q, "#", names.Events(), false, nil); err != nil {
		t.Fatal(err)
	}
	msgs, err := ch.Consume(q, "", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	sq := ns + ".shards"
	if _, err := ch.QueueDeclare(sq, false, true, true, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := ch.QueueBind(sq, "shards.changed", names.Status(), false, nil); err != nil {
		t.Fatal(err)
	}
	status, err := ch.Consume(sq, "", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	return &doubling{t: t, srv: srv, db: testutil.NewStoreDB(t), ns: ns, msgs: msgs, status: status, tweak: tweak}
}

// nextChange returns the next shards.changed announcement, checked
// against spec/status.schema.json.
func (d *doubling) nextChange() ShardsChanged {
	d.t.Helper()
	select {
	case m := <-d.status:
		spectest.Validate(d.t, "status.schema.json", m.Body)
		var a struct{ Data ShardsChanged }
		if err := json.Unmarshal(m.Body, &a); err != nil || m.Type != "shards.changed" {
			d.t.Fatalf("announcement %s %s: %v", m.Type, m.Body, err)
		}
		return a.Data
	case <-time.After(20 * time.Second):
		d.t.Fatal("no shards.changed announcement")
	}
	return ShardsChanged{}
}

// run starts dgw; stop stops it and closes the state file.
func (d *doubling) run() (st store.Store, stop func()) {
	t := d.t
	root := d.db.Open(t)
	mask, _ := spec.ParseNames([]string{"GUILD_MESSAGES"})
	cfg := Config{box: testBox(),
		Token: d.srv.Token(), APIURL: d.srv.URL() + "/api/v10", AMQPURL: rabbit.URL, Namespace: d.ns,
		Intents: mask, IdentifyInterval: 10 * time.Millisecond, Logger: logger(), Store: root,
		restSecret: "sec", ReshardCheck: 100 * time.Millisecond,
		Session: func(c *session.Config) { c.MinBackoff = 20 * time.Millisecond },
		// The plan's handover windows scaled down 10x.
		Shard: func(c *shard.Config) {
			c.BurstTimeout, c.BufferWindow, c.FingerprintWindow = 1500*time.Millisecond, time.Second, 2*time.Second
			c.CompareWindow, c.ContentHold = time.Second, 200*time.Millisecond
		},
	}
	if d.tweak != nil {
		d.tweak(&cfg)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("run: %v", err)
				}
			case <-time.After(30 * time.Second):
				t.Error("dgw did not stop")
			}
			root.Close()
		})
	}
	t.Cleanup(stop)
	return root.App(d.srv.ApplicationID()), stop
}

// connected counts connected sessions by shard count.
func (d *doubling) connected() map[int]int {
	out := map[int]int{}
	for _, s := range d.srv.Sessions() {
		if s.Connected {
			out[s.ShardCount]++
		}
	}
	return out
}

// join adds n servers on shard id of count, so that shard passes the
// auto-reshard threshold.
func (d *doubling) join(id, count, n int) {
	for k := range n {
		d.srv.AddGuild(fakediscord.Guild{ID: uint64(id+count*(100+k)) << 22})
	}
}

func rowCounts(t *testing.T, st store.Store) map[int]int {
	t.Helper()
	rows, err := st.LoadShards(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	out := map[int]int{}
	for _, r := range rows {
		out[r.ShardCount]++
	}
	return out
}

func shardInfo(st store.Store) (ShardInfo, bool) {
	var info ShardInfo
	b, ok, _ := st.LoadValue(context.Background(), KeyShardInfo)
	return info, ok && json.Unmarshal(b, &info) == nil
}

// sentMsg is a dispatched message.
type sentMsg struct {
	guild uint64
	at    time.Time
}

// messages dispatches MESSAGE_CREATE to the guilds at rate a second.
type messages struct {
	mu   sync.Mutex
	sent map[string]sentMsg
	stop chan struct{}
	done chan struct{}
}

func startMessages(srv *fakediscord.Server, guilds []uint64, rate int) *messages {
	m := &messages{sent: map[string]sentMsg{}, stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(m.done)
		tick := time.NewTicker(time.Second / time.Duration(rate))
		defer tick.Stop()
		for n := 1; ; n++ {
			select {
			case <-m.stop:
				return
			case <-tick.C:
			}
			g := guilds[n%len(guilds)]
			id := strconv.Itoa(n)
			m.mu.Lock()
			m.sent[id] = sentMsg{guild: g, at: time.Now()}
			m.mu.Unlock()
			srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: g,
				Data: map[string]any{"id": id, "guild_id": strconv.FormatUint(g, 10), "channel_id": "5"}})
		}
	}()
	return m
}

func (m *messages) end() {
	close(m.stop)
	<-m.done
}

// received is a published message: how often, and the shard of the last.
type received struct {
	n     int
	shard string
}

// drain reads published messages until none came for quiet.
func (d *doubling) drain(got map[string]*received, quiet time.Duration) {
	for {
		select {
		case m := <-d.msgs:
			if m.Type != "MESSAGE_CREATE" {
				continue
			}
			var b struct{ ID string }
			_ = json.Unmarshal(m.Body, &b)
			r := got[b.ID]
			if r == nil {
				r = &received{}
				got[b.ID] = r
			}
			r.n++
			r.shard, _ = m.Headers["x-dgw-shard"].(string)
		case <-time.After(quiet):
			return
		}
	}
}

// The milestone 10 check: doubling from 4 to 8 shards under traffic loses
// nothing. Each guild's messages then come from its new shard, and a
// restart resumes all 8 shards without a login.
func TestDoublingUnderTraffic(t *testing.T) {
	var fg []fakediscord.Guild
	var guilds []uint64
	for i := range 16 {
		g := uint64(i+16) << 22 // shard i % 8 of 8, i % 4 of 4
		guilds = append(guilds, g)
		fg = append(fg, fakediscord.Guild{ID: g})
	}
	// The old sessions lag 80 ms behind the new ones: at the switch the
	// successors hold events the old shards have not published yet.
	var logins atomic.Int32
	d := newDoubling(t, "double", fakediscord.Config{Shards: 4, MaxConcurrency: 4, IdentifyInterval: 10 * time.Millisecond,
		Guilds: fg, Latency: func(string, int) time.Duration {
			if logins.Add(1) <= 4 {
				return 80 * time.Millisecond
			}
			return 0
		}}, func(c *Config) { c.AutoReshard, c.ReshardWarn = true, 4 })
	st, stop := d.run()
	waitFor(t, "4 shards", func() bool { return d.connected()[4] == 4 })

	got := map[string]*received{}
	msgs := startMessages(d.srv, guilds, 200)
	time.Sleep(500 * time.Millisecond)
	started := time.Now()
	d.join(0, 8, 1) // shard 0 of 4 holds 5 servers, more than 4
	waitFor(t, "8 shards, the old ones closed", func() bool {
		c := d.connected()
		return c[8] == 8 && c[4] == 0
	})
	doubled := time.Now()
	waitFor(t, "the old sessions deleted", func() bool {
		c := rowCounts(t, st)
		return c[8] == 8 && c[4] == 0
	})
	time.Sleep(time.Second)
	msgs.end()
	d.drain(got, time.Second)

	msgs.mu.Lock()
	dups := 0
	for id, s := range msgs.sent {
		r := got[id]
		switch {
		case r == nil:
			t.Errorf("message %s (guild %d, sent %v after the request) never published", id, s.guild>>22, s.at.Sub(started))
			continue
		case r.n > 1:
			dups += r.n - 1
		}
		if want := fmt.Sprintf("%d/8", (s.guild>>22)%8); s.at.After(doubled) && r.shard != want {
			t.Errorf("message %s of guild %d published by %s, want %s", id, s.guild>>22, r.shard, want)
		}
	}
	sent := len(msgs.sent)
	msgs.mu.Unlock()
	stats := d.srv.Stats()
	if stats.Identifies != 12 || stats.IdentifyRateLimited != 0 {
		t.Errorf("identifies %d (refused %d), want 4 + 8", stats.Identifies, stats.IdentifyRateLimited)
	}
	t.Logf("doubled 4 -> 8 in %s; %d messages, %d published twice", doubled.Sub(started).Round(time.Millisecond), sent, dups)
	if c := d.nextChange(); c != (ShardsChanged{Phase: "doubling", From: 4, To: 8}) {
		t.Errorf("first announcement %+v", c)
	}
	if c := d.nextChange(); c != (ShardsChanged{Phase: "doubled", From: 4, To: 8}) {
		t.Errorf("second announcement %+v", c)
	}

	// A restart resumes the 8 new shards.
	stop()
	_, stop = d.run()
	defer stop()
	waitFor(t, "8 shards after the restart", func() bool { return d.connected()[8] == 8 })
	if after := d.srv.Stats(); after.Identifies != stats.Identifies || after.Resumes < stats.Resumes+8 {
		t.Fatalf("after the restart: %d identifies (was %d), %d resumes (was %d)", after.Identifies, stats.Identifies,
			after.Resumes, stats.Resumes)
	}
}

// A restart in the middle of a doubling resumes both counts' shards and
// finishes the doubling, logging in only the successors of shards not yet
// split.
func TestDoublingInterrupted(t *testing.T) {
	testutil.EachStore(t, testDoublingInterrupted)
}

func testDoublingInterrupted(t *testing.T, db testutil.StoreDB) {
	var fg []fakediscord.Guild
	for i := range 8 {
		fg = append(fg, fakediscord.Guild{ID: uint64(i+8) << 22})
	}
	// One login bucket, 300 ms apart: the splits finish one by one.
	d := newDoubling(t, "interrupt-"+db.Kind, fakediscord.Config{Shards: 4, IdentifyInterval: 300 * time.Millisecond, Guilds: fg},
		func(c *Config) { c.IdentifyInterval, c.AutoReshard, c.ReshardWarn = 300*time.Millisecond, true, 2 })
	d.db = db
	st, stop := d.run()
	waitFor(t, "4 shards", func() bool { return d.connected()[4] == 4 })
	d.join(0, 8, 1) // shard 0 of 4 holds 3 servers, more than 2
	waitFor(t, "the first split saved", func() bool { return rowCounts(t, st)[8] >= 2 })
	stop()

	closed := d.db.Open(t)
	rows := rowCounts(t, closed.App(d.srv.ApplicationID()))
	closed.Close()
	if rows[8] == 8 {
		t.Skip("every split finished before the stop")
	}
	before := d.srv.Stats()
	st, stop = d.run()
	defer stop()
	waitFor(t, "8 shards, the old ones closed", func() bool {
		c := d.connected()
		return c[8] == 8 && c[4] == 0
	})
	waitFor(t, "the old sessions deleted", func() bool {
		c := rowCounts(t, st)
		return c[8] == 8 && c[4] == 0
	})
	after := d.srv.Stats()
	unsplit := 4 - rows[8]/2
	if got := after.Identifies - before.Identifies; got != 2*unsplit {
		t.Errorf("%d logins after the restart, want %d (2 for each of %d unsplit shards)", got, 2*unsplit, unsplit)
	}
	if after.IdentifyRateLimited != 0 {
		t.Errorf("%d logins refused for the rate limit", after.IdentifyRateLimited)
	}
}

// When Discord refuses the doubled count, dgw keeps the old shards and
// stops trying; with SHARDS set it never doubles.
func TestDoublingRefusedOrDisabled(t *testing.T) {
	t.Run("refused", func(t *testing.T) {
		d := newDoubling(t, "refused", fakediscord.Config{Shards: 2, MaxConcurrency: 2, IdentifyInterval: 10 * time.Millisecond},
			func(c *Config) { c.AutoReshard, c.ReshardWarn = true, 1 })
		st, _ := d.run()
		waitFor(t, "2 shards", func() bool { return d.connected()[2] == 2 })
		d.srv.FailNextIdentify(4010)
		d.join(0, 4, 2)
		var info ShardInfo
		waitFor(t, "the doubling to stop", func() bool {
			var ok bool
			info, ok = shardInfo(st)
			return ok && info.Stopped != ""
		})
		// The fake refused one successor; the other split may have
		// switched. Either way nothing is tried again.
		ids := d.srv.Stats().Identifies
		c := d.connected()
		time.Sleep(500 * time.Millisecond) // several checks
		if d.srv.Stats().Identifies != ids || c[2] < 1 || c[2]+c[4]/2 != 2 {
			t.Fatalf("after the refusal: sessions %v, identifies %d then %d", c, ids, d.srv.Stats().Identifies)
		}
		if info.Count != 2 {
			t.Fatalf("info %+v", info)
		}
		if c := d.nextChange(); c.Phase != "doubling" {
			t.Errorf("first announcement %+v", c)
		}
		if c := d.nextChange(); c.Phase != "stopped" || c.From != 2 || c.To != 4 || c.Reason == "" {
			t.Errorf("second announcement %+v", c)
		}
	})
	t.Run("SHARDS set", func(t *testing.T) {
		fg := []fakediscord.Guild{{ID: 1 << 22}, {ID: 2 << 22}, {ID: 3 << 22}}
		d := newDoubling(t, "fixed", fakediscord.Config{Shards: 1, IdentifyInterval: 10 * time.Millisecond, Guilds: fg},
			func(c *Config) { c.Shards, c.AutoReshard, c.ReshardWarn = 1, true, 1 })
		st, _ := d.run()
		waitFor(t, "1 shard", func() bool { return d.connected()[1] == 1 })
		var info ShardInfo
		waitFor(t, "the shard info", func() bool {
			var ok bool
			info, ok = shardInfo(st)
			return ok && info.Guilds["0/1"] == 3
		})
		time.Sleep(500 * time.Millisecond)
		if c := d.connected(); c[1] != 1 || len(c) != 1 || d.srv.Stats().Identifies != 1 || info.Disabled == "" {
			t.Fatalf("sessions %v, identifies %d, info %+v", c, d.srv.Stats().Identifies, info)
		}
	})
}

// With AUTO_RESHARD, dgw doubles while a shard holds more than the warning
// level, and stops once none does.
func TestAutoReshard(t *testing.T) {
	var fg []fakediscord.Guild
	for i := range 8 {
		fg = append(fg, fakediscord.Guild{ID: uint64(i) << 22})
	}
	d := newDoubling(t, "auto", fakediscord.Config{Shards: 2, MaxConcurrency: 4, IdentifyInterval: 10 * time.Millisecond, Guilds: fg},
		func(c *Config) { c.AutoReshard, c.ReshardWarn = true, 2 })
	st, _ := d.run()
	// 2 shards of 4 guilds each, then 4 of 2: not more than 2.
	waitFor(t, "4 shards, the old ones closed", func() bool {
		c := d.connected()
		return c[4] == 4 && c[2] == 0
	})
	var info ShardInfo
	waitFor(t, "the shard info", func() bool {
		var ok bool
		info, ok = shardInfo(st)
		return ok && info.Count == 4 && !info.Doubling
	})
	time.Sleep(500 * time.Millisecond)
	if c := d.connected(); c[4] != 4 || len(c) != 1 || d.srv.Stats().Identifies != 2+4 {
		t.Fatalf("sessions %v, identifies %d; want 4 shards after 6 logins", c, d.srv.Stats().Identifies)
	}
	for k, n := range info.Guilds {
		if n != 2 {
			t.Errorf("shard %s: %d guilds, want 2", k, n)
		}
	}
}

// A bot asks for its shard count to double (a reshard request, as "dgw
// shards double" does), with AUTO_RESHARD=false and no shard near
// RESHARD_AT: dgw doubles; with SHARDS set it refuses.
func TestBotReshardRequest(t *testing.T) {
	a := fakediscord.New(fakediscord.Config{Token: "token-8001", ApplicationID: 8001, BotUserID: 8002,
		IdentifyInterval: 10 * time.Millisecond, HeartbeatInterval: time.Second, Shards: 1, MaxConcurrency: 2,
		Guilds: []fakediscord.Guild{{ID: 1 << 22}, {ID: 2 << 22}}})
	defer a.Close()
	e := newBotsEnv(t, func(c *BotsConfig) {
		c.Bot.AutoReshard, c.Bot.ReshardCheck = false, 100*time.Millisecond
	}, a)
	e.run()
	c := e.client(a.Token())
	if r := c.Register("svc", "i1", "GUILDS"); r.Status == control.StatusRejected {
		t.Fatalf("register: %+v", r)
	}
	waitFor(t, "1 shard and its report", func() bool {
		_, ok := shardInfo(e.db.Open(t).App(8001))
		return connected(a) == 1 && ok
	})
	r := c.Do(map[string]any{"type": "reshard", "service": "svc", "instanceId": "i1"})
	if r.Status != control.StatusOK || r.Reshard == nil || *r.Reshard != (control.ReshardResult{From: 1, To: 2}) {
		t.Fatalf("reshard: %+v %+v", r, r.Reshard)
	}
	waitFor(t, "2 shards, the old one closed", func() bool {
		n := map[int]int{}
		for _, s := range a.Sessions() {
			if s.Connected {
				n[s.ShardCount]++
			}
		}
		return n[2] == 2 && n[1] == 0
	})
	if ids := a.Stats().Identifies; ids != 1+2 {
		t.Errorf("identifies %d, want 1 + 2", ids)
	}
}

// The control side of a reshard request: RESHARD_REFUSED when the count
// cannot double, UNAVAILABLE before dgw reported its shards.
func TestBotReshardRefused(t *testing.T) {
	db := testutil.NewStoreDB(t)
	st := db.Open(t).App(1)
	if _, err := botReshard(context.Background(), st); !errors.Is(err, ErrNoShardInfo) {
		t.Fatalf("no report: %v", err)
	}
	b, _ := json.Marshal(ShardInfo{Count: 1, Disabled: "SHARDS is set"})
	_ = st.SaveValue(context.Background(), KeyShardInfo, b)
	var refused *control.ReshardRefused
	if _, err := botReshard(context.Background(), st); !errors.As(err, &refused) || !strings.Contains(refused.Reason, "SHARDS") {
		t.Fatalf("SHARDS set: %v", err)
	}
	if _, ok, _ := st.LoadValue(context.Background(), KeyDoubleRequest); ok {
		t.Fatal("a refused request was saved")
	}
}
