package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/shard"
	"github.com/oriel-beck/dgw/spec/spectest"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

// statusChanges consumes app's shards.changed announcements.
func (e *clusterEnv) statusChanges(app uint64) <-chan amqp.Delivery {
	t := e.t
	ep, err := BotEndpoint(IsolationVhost, rabbit.URL, e.ns, app)
	if err != nil {
		t.Fatal(err)
	}
	conn, err := amqp.Dial(ep.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	ch, _ := conn.Channel()
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := ch.QueueBind(q.Name, "shards.changed", ep.Names.Status(), false, nil); err != nil {
		t.Fatal(err)
	}
	msgs, err := ch.Consume(q.Name, "", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	return msgs
}

func nextChange(t *testing.T, ch <-chan amqp.Delivery) ShardsChanged {
	t.Helper()
	select {
	case m := <-ch:
		spectest.Validate(t, "status.schema.json", m.Body)
		var a struct{ Data ShardsChanged }
		if err := json.Unmarshal(m.Body, &a); err != nil {
			t.Fatal(err)
		}
		return a.Data
	case <-time.After(30 * time.Second):
		t.Fatal("no shards.changed announcement")
	}
	return ShardsChanged{}
}

// The cluster side of the milestone 10 check: when a shard passes
// RESHARD_AT, control doubles the shard count from 2 to 4 under traffic.
// Each worker splits the shards it runs (two logins per old shard, within
// the bot's limits), control assigns the successors where they run, and
// no message is lost. A bot's reshard request doubles again, run by a new
// control process.
func TestClusterDoubling(t *testing.T) {
	var fg []fakediscord.Guild
	var guilds []uint64
	for i := range 8 {
		g := uint64(i+8) << 22 // shard i % 4 of 4, i % 2 of 2
		guilds = append(guilds, g)
		fg = append(fg, fakediscord.Guild{ID: g})
	}
	a := fakediscord.New(fakediscord.Config{Token: "token-7001", ApplicationID: 7001, BotUserID: 7002,
		IdentifyInterval: 10 * time.Millisecond, HeartbeatInterval: time.Second, Shards: 2, MaxConcurrency: 2,
		Guilds: fg})
	defer a.Close()
	e := newClusterEnv(t, a)
	e.cfg.Bot.AutoReshard, e.cfg.Bot.ReshardWarn, e.cfg.Bot.ReshardCheck = true, 4, 200*time.Millisecond
	e.cfg.Bot.Shard = func(c *shard.Config) {
		c.BurstTimeout, c.BufferWindow, c.FingerprintWindow = 1500*time.Millisecond, time.Second, 2*time.Second
		c.CompareWindow, c.ContentHold = time.Second, 200*time.Millisecond
	}
	base, _ := e.rest("r1")
	e.restURL = base + "/api/v10"
	stopC1 := e.control("c1")
	e.worker("w1")
	e.worker("w2")

	c := e.client(a.Token())
	r := c.Register("svc", "i1", "GUILD_MESSAGES")
	if r.Status == control.StatusRejected {
		t.Fatalf("register: %+v", r)
	}
	msgs := consume(t, amqpURL(r.Broker.Username, r.Broker.Password, r.Broker.Vhost), r.Queues[0])
	changes := e.statusChanges(7001)
	waitFor(t, "both shards with GUILD_MESSAGES, one per worker", func() bool {
		h := e.holders(7001)
		n := 0
		for _, s := range a.Sessions() {
			if s.Connected && s.Intents&(1<<9) != 0 {
				n++
			}
		}
		return n == 2 && h["w1"] == 1 && h["w2"] == 1
	})
	base0 := a.Stats().Identifies

	sent := startMessages(a, guilds, 100)
	time.Sleep(500 * time.Millisecond)
	started := time.Now()
	a.AddGuild(fakediscord.Guild{ID: uint64(0+4*100) << 22}) // shard 0 of 2 holds 5, more than 4
	waitFor(t, "4 shards, the old ones closed", func() bool {
		n := map[int]int{}
		for _, s := range a.Sessions() {
			if s.Connected {
				n[s.ShardCount]++
			}
		}
		return n[4] == 4 && n[2] == 0
	})
	doubled := time.Now()
	ctx := context.Background()
	waitFor(t, "4 assignments, 4 saved sessions, no old ones", func() bool {
		as, _ := e.st.Assignments(ctx)
		rows, _ := e.st.App(7001).LoadShards(ctx)
		for _, x := range as {
			if x.Count != 4 {
				return false
			}
		}
		for _, x := range rows {
			if x.ShardCount != 4 {
				return false
			}
		}
		return len(as) == 4 && len(rows) == 4
	})
	time.Sleep(time.Second)
	sent.end()

	got := map[string]*received{}
	for quiet := false; !quiet; {
		select {
		case m := <-msgs:
			if m.Type != "MESSAGE_CREATE" {
				continue
			}
			var b struct{ ID string }
			_ = json.Unmarshal(m.Body, &b)
			if got[b.ID] == nil {
				got[b.ID] = &received{}
			}
			got[b.ID].n++
			got[b.ID].shard, _ = m.Headers["x-dgw-shard"].(string)
		case <-time.After(time.Second):
			quiet = true
		}
	}
	sent.mu.Lock()
	dups := 0
	for id, s := range sent.sent {
		r := got[id]
		switch {
		case r == nil:
			t.Errorf("message %s (guild %d, sent %v after the trigger) never published", id, s.guild>>22, s.at.Sub(started))
			continue
		case r.n > 1:
			dups += r.n - 1
		}
		if want := fmt.Sprintf("%d/4", (s.guild>>22)%4); s.at.After(doubled) && r.shard != want {
			t.Errorf("message %s of guild %d published by %s, want %s", id, s.guild>>22, r.shard, want)
		}
	}
	n := len(sent.sent)
	sent.mu.Unlock()
	stats := a.Stats()
	if stats.Identifies != base0+4 || stats.IdentifyRateLimited != 0 {
		t.Errorf("identifies %d (refused %d), want %d + 4", stats.Identifies, stats.IdentifyRateLimited, base0)
	}
	t.Logf("doubled 2 -> 4 in %s; %d messages, %d published twice", doubled.Sub(started).Round(time.Millisecond), n, dups)
	if ch := nextChange(t, changes); ch != (ShardsChanged{Phase: "doubling", From: 2, To: 4}) {
		t.Errorf("first announcement %+v", ch)
	}
	if ch := nextChange(t, changes); ch != (ShardsChanged{Phase: "doubled", From: 2, To: 4}) {
		t.Errorf("second announcement %+v", ch)
	}
	var info struct{ Shards int }
	raw, _, _ := e.st.App(7001).LoadValue(ctx, "cluster.bot")
	if json.Unmarshal(raw, &info); info.Shards != 4 {
		t.Errorf("bot info %s, want 4 shards", raw)
	}
	// Member requests reach the guild's new shard.
	if rep, _ := e.command(r.BotKey, guilds[3]); rep.Status == control.StatusRejected {
		t.Errorf("member request after the doubling: %+v", rep)
	}

	// A new control process takes the 4 shards from the saved sessions:
	// no login, the assignments stay.
	stopC1()
	e.control("c2")
	waitFor(t, "c2 active", func() bool {
		ls, _ := e.st.Leases(ctx, "control")
		return len(ls) == 1 && ls[0].Holder == "c2" && ls[0].Valid
	})
	time.Sleep(2 * time.Second)
	as, _ := e.st.Assignments(ctx)
	if len(as) != 4 || as[0].Count != 4 {
		t.Errorf("assignments after the control restart: %+v", as)
	}
	if after := a.Stats(); after.Identifies != stats.Identifies {
		t.Errorf("identifies after the control restart: %d, was %d", after.Identifies, stats.Identifies)
	}

	// The bot asks for another doubling (no shard is near RESHARD_AT):
	// the new control runs it.
	rr := c.Do(map[string]any{"type": "reshard", "service": "svc", "instanceId": "i1"})
	if rr.Status != control.StatusOK || rr.Reshard == nil || *rr.Reshard != (control.ReshardResult{From: 4, To: 8}) {
		t.Fatalf("reshard: %+v %+v", rr, rr.Reshard)
	}
	waitFor(t, "8 shards, the old ones closed", func() bool {
		n := map[int]int{}
		for _, s := range a.Sessions() {
			if s.Connected {
				n[s.ShardCount]++
			}
		}
		return n[8] == 8 && n[4] == 0
	})
	if ids := a.Stats().Identifies; ids != stats.Identifies+8 {
		t.Errorf("identifies after the requested doubling: %d, want %d + 8", ids, stats.Identifies)
	}
}
