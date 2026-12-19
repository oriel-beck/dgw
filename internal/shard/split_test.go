package shard

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

// splitConfig is a shard config with the plan's windows scaled down 10x.
func splitConfig(srv *fakediscord.Server, pub Publisher, id, count int, intents uint64) Config {
	return Config{
		ID: id, Count: count, Token: srv.Token(), GatewayURL: srv.GatewayURL(), Intents: intents,
		Names: broker.Names{Namespace: "dgw"}, Publisher: pub,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
		Session:      func(c *session.Config) { c.MinBackoff = 10 * time.Millisecond },
		BurstTimeout: 1500 * time.Millisecond, BufferWindow: time.Second,
		FingerprintWindow: 2 * time.Second, CompareWindow: time.Second, ContentHold: 200 * time.Millisecond,
	}
}

// runShard runs sh until the test ends.
func runShard(t *testing.T, sh *Shard) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = sh.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-sh.Done()
	})
}

// A split under 200 events per second loses nothing, over seeded runs:
// every event sent while shard 0 of 1 becomes shards 0 and 1 of 2 is
// published at least once, and the guilds' events then come from their new
// shard.
func TestSplitLosesNothing(t *testing.T) {
	const runs, rate = 30, 200
	var dups, total atomic.Int64
	for seed := range uint64(runs) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			t.Parallel()
			d, n := splitRun(t, seed, rate)
			dups.Add(int64(d))
			total.Add(int64(n))
		})
	}
	t.Cleanup(func() {
		t.Logf("%d splits, %d events checked, %d published twice", runs, total.Load(), dups.Load())
	})
}

func splitRun(t *testing.T, seed uint64, rate int) (dups, checked int) {
	rng := rand.New(rand.NewPCG(seed, 9))
	var guilds []fakediscord.Guild
	for i := range 1 + rng.IntN(4) {
		guilds = append(guilds, fakediscord.Guild{ID: uint64(i+1) << 22, Unavailable: rng.IntN(5) == 0})
	}
	var logins atomic.Int32
	lat := make([]time.Duration, 3)
	for i := range lat {
		lat[i] = time.Duration(rng.IntN(40)) * time.Millisecond
	}
	srv := fakediscord.New(fakediscord.Config{IdentifyInterval: time.Millisecond, Guilds: guilds,
		Latency: func(string, int) time.Duration { return lat[min(int(logins.Add(1))-1, 2)] }})
	defer srv.Close()
	intents := mustIntents("GUILDS", "GUILD_MESSAGES", "GUILD_MESSAGE_REACTIONS", "DIRECT_MESSAGES",
		"MESSAGE_CONTENT", "GUILD_MESSAGE_TYPING")
	pub := &counting{}
	old := New(splitConfig(srv, pub, 0, 1, intents))
	runShard(t, old)
	waitFor(t, old.Connected)

	tr := &traffic{srv: srv, rng: rand.New(rand.NewPCG(seed, 10))}
	stop := make(chan struct{})
	trDone := make(chan struct{})
	go func() { tr.run(rate, stop); close(trDone) }()
	time.Sleep(time.Duration(200+rng.IntN(500)) * time.Millisecond)

	sp, err := NewSplit(old, splitConfig(srv, pub, 0, 0, 0), splitConfig(srv, pub, 0, 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	runShard(t, sp.Lo())
	runShard(t, sp.Hi())
	var saved []store.ShardState
	if err := sp.Switch(context.Background(), func(_ context.Context, s []store.ShardState) error {
		saved = s
		return nil
	}); err != nil {
		t.Fatalf("seed %d: switch: %v", seed, err)
	}
	switched := time.Now()
	if len(saved) != 2 || saved[0].ShardID != 0 || saved[1].ShardID != 1 || saved[0].ShardCount != 2 ||
		saved[1].ShardCount != 2 || saved[0].SessionID == "" || saved[1].SessionID == "" {
		t.Fatalf("seed %d: saved %+v", seed, saved)
	}
	select {
	case <-sp.Closed():
	case <-time.After(10 * time.Second):
		t.Fatalf("seed %d: the old session was not closed", seed)
	}
	// From here on the old shard skips its events (closing is set before
	// Closed); a fixed delay after the switch would be late under load.
	closed := time.Now()
	select {
	case <-old.Done():
	case <-time.After(10 * time.Second):
		t.Fatalf("seed %d: the old shard did not stop", seed)
	}
	time.Sleep(time.Duration(100+rng.IntN(500)) * time.Millisecond)
	close(stop)
	<-trDone
	// Under load the new shards can publish the last events a while after
	// the traffic stops: wait for every event (up to 5s), not for a quiet
	// moment, then for late duplicates.
	tr.mu.Lock()
	sent := map[string]int{}
	for _, s := range tr.sent {
		sent[s.key]++
	}
	tr.mu.Unlock()
	pub.waitAll(sent, 5*time.Second)
	pub.settle(200 * time.Millisecond)

	got := map[string]int{}
	from := map[string]string{} // last publisher of each event
	for _, m := range pub.snapshot() {
		if m.Publishing.Type == "GUILD_CREATE" {
			t.Errorf("seed %d: a burst GUILD_CREATE was published", seed)
			continue
		}
		k := eventKey(m.Publishing.Type, m.Publishing.Body)
		got[k]++
		from[k], _ = m.Publishing.Headers["x-dgw-shard"].(string)
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	want := map[string]int{}
	for _, s := range tr.sent {
		checked++
		want[s.key]++
		if s.at.After(closed) {
			// After the comparison only the new shards publish, each its
			// own guilds; direct messages come to shard 0.
			want := "0/2"
			if r := broker.RouteEvent(s.name, guildOfKey(s.key), 0, 0); r.Scope == "guild" && (r.ID>>22)%2 == 1 {
				want = "1/2"
			}
			if from[s.key] != want {
				t.Errorf("seed %d: %s published by %s, want %s", seed, s.key, from[s.key], want)
			}
		}
	}
	sentAt := map[string][]time.Duration{}
	for _, x := range tr.sent {
		sentAt[x.key] = append(sentAt[x.key], x.at.Sub(switched).Round(time.Millisecond))
	}
	for k, w := range want {
		if got[k] < w {
			t.Errorf("seed %d: %s published %d times, sent %d (at %v from the switch)", seed, k, got[k], w, sentAt[k])
		}
		if got[k] > w {
			dups += got[k] - w
		}
	}
	return dups, checked
}

// guildOfKey reads guild_id from an eventKey.
func guildOfKey(key string) uint64 {
	const f = `"guild_id":"`
	for i := 0; i+len(f) < len(key); i++ {
		if key[i:i+len(f)] == f {
			j := i + len(f)
			k := j
			for k < len(key) && key[k] != '"' {
				k++
			}
			id, _ := strconv.ParseUint(key[j:k], 10, 64)
			return id
		}
	}
	return 0
}

// Shard 1 of 2 splits into shards 1 and 3 of 4; each guild's events then
// come from its own new shard.
func TestSplitTargets(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{IdentifyInterval: time.Millisecond})
	defer srv.Close()
	pub := &counting{}
	intents := mustIntents("GUILD_MESSAGES")
	old := New(splitConfig(srv, pub, 1, 2, intents))
	runShard(t, old)
	waitFor(t, old.Connected)
	sp, err := NewSplit(old, splitConfig(srv, pub, 0, 0, 0), splitConfig(srv, pub, 0, 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	if sp.Lo().ID() != 1 || sp.Hi().ID() != 3 || sp.Lo().Count() != 4 || sp.Hi().Intents() != intents {
		t.Fatalf("successors %d/%d and %d/%d, intents %d", sp.Lo().ID(), sp.Lo().Count(), sp.Hi().ID(), sp.Hi().Count(), sp.Hi().Intents())
	}
	if err := old.Handover(context.Background(), intents); !errors.Is(err, ErrBusy) {
		t.Fatalf("handover during a split: %v, want ErrBusy", err)
	}
	runShard(t, sp.Lo())
	runShard(t, sp.Hi())
	if err := sp.Switch(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	<-sp.Closed()
	pub.settle(100 * time.Millisecond)
	before := len(pub.snapshot())
	for _, g := range []uint64{1, 3, 5, 7} { // shard 1 of 2; 1 or 3 of 4
		srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: g << 22,
			Data: map[string]any{"id": fmt.Sprint(g), "guild_id": fmt.Sprint(g << 22), "channel_id": "5"}})
	}
	waitFor(t, func() bool { return len(pub.snapshot()) == before+4 })
	for _, m := range pub.snapshot()[before:] {
		var id int
		fmt.Sscan(m.Publishing.MessageId[len(m.Publishing.MessageId)-1:], &id)
		r := m.RoutingKey
		var g uint64
		fmt.Sscanf(r[len("MESSAGE_CREATE.guild."):], "%d.%d", new(int), &g)
		want := fmt.Sprintf("%d/4", (g>>22)%4)
		if m.Publishing.Headers["x-dgw-shard"] != want {
			t.Errorf("guild %d published by %v, want %s", g>>22, m.Publishing.Headers["x-dgw-shard"], want)
		}
	}
}

// A successor Discord refuses leaves the old shard publishing; the other
// successor is closed.
func TestSplitFailureKeepsOld(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{IdentifyInterval: time.Millisecond})
	defer srv.Close()
	pub := &counting{}
	intents := mustIntents("GUILD_MESSAGES")
	old := New(splitConfig(srv, pub, 0, 1, intents))
	runShard(t, old)
	waitFor(t, old.Connected)
	srv.FailNextIdentify(4010)
	sp, err := NewSplit(old, splitConfig(srv, pub, 0, 0, 0), splitConfig(srv, pub, 0, 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	runShard(t, sp.Lo())
	runShard(t, sp.Hi())
	err = sp.Switch(context.Background(), func(context.Context, []store.ShardState) error {
		t.Error("a failed split saved its successors")
		return nil
	})
	var ce *session.CloseError
	if !errors.As(err, &ce) || ce.Code != 4010 {
		t.Fatalf("switch: %v, want close code 4010", err)
	}
	for _, x := range []*Shard{sp.Lo(), sp.Hi()} {
		select {
		case <-x.Done():
		case <-time.After(5 * time.Second):
			t.Fatalf("successor %d still running", x.ID())
		}
	}
	// The old shard publishes everything, as before, and can split again.
	var wg sync.WaitGroup
	before := len(pub.snapshot())
	for i := range 10 {
		srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: uint64(i+1) << 22,
			Data: map[string]any{"id": fmt.Sprint(i), "guild_id": fmt.Sprint(uint64(i+1) << 22)}})
	}
	wg.Wait()
	waitFor(t, func() bool { return len(pub.snapshot()) == before+10 })
	for _, m := range pub.snapshot()[before:] {
		if m.Publishing.Headers["x-dgw-shard"] != "0/1" {
			t.Fatalf("published by %v", m.Publishing.Headers["x-dgw-shard"])
		}
	}
	if !old.Connected() {
		t.Fatal("old shard disconnected")
	}
	if _, err := NewSplit(old, splitConfig(srv, pub, 0, 0, 0), splitConfig(srv, pub, 0, 0, 0)); err != nil {
		t.Fatalf("second split: %v", err)
	}
}

// trimBuffer keeps what a lagging old session has not got yet: an event
// goes once it is older than the window and the old session handled one
// received a window after it, or after 10 windows regardless.
func TestTrimBuffer(t *testing.T) {
	t0 := time.Unix(1000, 0)
	w := time.Second
	var dropped []int
	mk := func(at ...time.Duration) []buffered {
		var b []buffered
		for i, d := range at {
			b = append(b, buffered{ev: session.Event{Seq: int64(i), ReceivedAt: t0.Add(d)}, done: func() { dropped = append(dropped, i) }})
		}
		return b
	}
	seqs := func(b []buffered) (s []int64) {
		for _, x := range b {
			s = append(s, x.ev.Seq)
		}
		return s
	}
	for _, c := range []struct {
		name     string
		now, old time.Duration
		keep     []int64
	}{
		{"old session caught up", 3 * w, 3 * w, []int64{2}},
		{"old session lags", 3 * w, w / 2, []int64{0, 1, 2}},
		{"old session past the first", 3 * w, w + w/4, []int64{1, 2}},
		{"within the window", w / 2, 3 * w, []int64{0, 1, 2}},
		{"stalled old session", 12 * w, 0, []int64{2}},
	} {
		dropped = nil
		got := seqs(trimBuffer(mk(0, w/2, 2*w+w/2), t0.Add(c.now), t0.Add(c.old), w))
		if fmt.Sprint(got) != fmt.Sprint(c.keep) || len(dropped)+len(got) != 3 {
			t.Errorf("%s: kept %v (dropped %v), want %v", c.name, got, dropped, c.keep)
		}
	}
}
