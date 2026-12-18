package control

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/spec"
	"github.com/oriel-beck/dgw/spec/spectest"
)

// fakeFleet records handovers. Intents in refuse make a login fail with
// 4014, like Discord with a privileged intent that is not enabled.
type fakeFleet struct {
	mu       sync.Mutex
	intents  []uint64
	refuse   uint64
	relogins []relog
}

type relog struct {
	shard   int
	intents uint64
}

func (f *fakeFleet) ShardIntents() map[int]uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	m := map[int]uint64{}
	for id, in := range f.intents {
		m[id] = in
	}
	return m
}

func (f *fakeFleet) Handover(_ context.Context, id int, intents uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.relogins = append(f.relogins, relog{id, intents})
	if intents&f.refuse != 0 {
		return &session.CloseError{Code: 4014, Reason: "Disallowed intent(s)."}
	}
	f.intents[id] = intents
	return nil
}

func (f *fakeFleet) calls() []relog {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.relogins)
}

func mask(t *testing.T, names ...string) uint64 {
	t.Helper()
	m, err := spec.ParseNames(names)
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// intentHarness runs control with a fake fleet of shards, all logged in
// with GUILDS.
func intentHarness(t *testing.T, shards int, budget Budget, tweak func(*Config)) (*harness, *fakeFleet) {
	t.Helper()
	f := &fakeFleet{intents: make([]uint64, shards)}
	for i := range f.intents {
		f.intents[i] = mask(t, "GUILDS")
	}
	h := newHarness(t, func(c *Config) {
		c.Intents = mask(t, "GUILDS")
		c.Fleet = f
		c.Budget = func(context.Context) (Budget, error) { return budget, nil }
		c.ChangeDelay, c.ChangeDelayMax, c.ChangeRetry = 300*time.Millisecond, time.Second, 200*time.Millisecond
		c.IdentifyInterval = 5 * time.Second
		if tweak != nil {
			tweak(c)
		}
	})
	return h, f
}

var plenty = Budget{Total: 1000, Remaining: 1000, MaxConcurrency: 1}

// The milestone 6 check: registering intents that are already active
// changes nothing.
func TestActiveIntentsNoChange(t *testing.T) {
	h, f := intentHarness(t, 2, plenty, nil)
	r := h.register("a", "i1", map[string]any{"intents": []string{"GUILDS"}})
	if r.Status != StatusActive || len(r.MissingIntents) != 0 {
		t.Fatalf("reply %+v", r)
	}
	time.Sleep(1500 * time.Millisecond) // past the longest delay
	if c := f.calls(); len(c) != 0 {
		t.Fatalf("re-logins %v", c)
	}
}

// The milestone 6 check: 20 registrations within a second cause one
// change (one login per shard).
func TestRegistrationsBatched(t *testing.T) {
	h, f := intentHarness(t, 2, plenty, func(c *Config) { c.ChangeDelay, c.ChangeDelayMax = time.Second, 3*time.Second })
	names := []string{"GUILD_MESSAGES", "DIRECT_MESSAGES", "GUILD_MESSAGE_REACTIONS", "GUILD_MODERATION"}
	// The services exist already (creating one takes a while); their new
	// instances ask for more intents.
	for i := range names {
		h.register("svc"+string(rune('a'+i)), "seed", map[string]any{"intents": []string{"GUILDS"}})
	}
	start := time.Now()
	for i := 0; i < 20; i++ {
		r := h.register("svc"+string(rune('a'+i%len(names))), "i"+string(rune('a'+i)),
			map[string]any{"intents": []string{"GUILDS", names[i%len(names)]}})
		if r.Status != StatusPending || len(r.MissingIntents) != 1 {
			t.Fatalf("registration %d: %+v", i, r)
		}
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("20 registrations took %s", took)
	}
	waitFor(t, "the change", func() bool { return len(f.calls()) == 2 })
	time.Sleep(time.Second)
	want := mask(t, "GUILDS", "GUILD_MESSAGES", "DIRECT_MESSAGES", "GUILD_MESSAGE_REACTIONS", "GUILD_MODERATION")
	c := f.calls()
	if len(c) != 2 || c[0].intents != want || c[1].intents != want {
		t.Fatalf("re-logins %+v", c)
	}
	if r := h.do(map[string]any{"type": "heartbeat", "service": "svca", "instanceId": "ia"}); r.Status != StatusActive {
		t.Fatalf("after the change: %+v", r)
	}
}

// The milestone 6 check: an unapproved privileged intent is rejected
// without touching Discord, and other services are not affected.
func TestPrivilegedNotAllowed(t *testing.T) {
	h, f := intentHarness(t, 1, plenty, nil)
	h.register("ok", "i1", map[string]any{"intents": []string{"GUILDS"}})
	r := h.register("members", "i1", map[string]any{"intents": []string{"GUILD_MEMBERS"}})
	if r.Code != CodeIntentNotAllowed || !slices.Equal(r.MissingIntents, []string{"GUILD_MEMBERS"}) {
		t.Fatalf("reply %+v", r)
	}
	time.Sleep(1500 * time.Millisecond)
	if c := f.calls(); len(c) != 0 {
		t.Fatalf("re-logins %v", c)
	}
	if r := h.do(map[string]any{"type": "heartbeat", "service": "ok", "instanceId": "i1"}); r.Status != StatusActive {
		t.Fatalf("other service: %+v", r)
	}
}

// When Discord refuses an allowed intent, the first shard goes back, the
// rest are untouched, the intent is blocked and announced.
func TestRefusedIntentBlocked(t *testing.T) {
	h, f := intentHarness(t, 3, plenty, func(c *Config) { c.Allowed = spec.Known() })
	f.refuse = mask(t, "GUILD_MEMBERS")
	status := h.bindStatus()
	r := h.register("members", "i1", map[string]any{"intents": []string{"GUILDS", "GUILD_MEMBERS"}})
	if r.Status != StatusPending {
		t.Fatalf("reply %+v", r)
	}
	ann := h.nextStatus(status)
	if ann.RoutingKey != "intents.blocked" {
		t.Fatalf("announced %s %s", ann.RoutingKey, ann.Body)
	}
	if c := f.calls(); len(c) != 1 || f.ShardIntents()[0] != mask(t, "GUILDS") {
		t.Fatalf("re-logins %+v, intents %v", c, f.ShardIntents())
	}
	hb := h.do(map[string]any{"type": "heartbeat", "service": "members", "instanceId": "i1"})
	if !slices.Equal(hb.BlockedIntents, []string{"GUILD_MEMBERS"}) {
		t.Fatalf("heartbeat %+v", hb)
	}
	if r := h.register("members2", "i1", map[string]any{"intents": []string{"GUILD_MEMBERS"}}); r.Code != CodeIntentNotAllowed {
		t.Fatalf("after blocking: %+v", r)
	}
	time.Sleep(time.Second)
	if c := f.calls(); len(c) != 1 {
		t.Fatalf("tried again: %+v", c)
	}
}

// The milestone 6 check: a change costing more than 5% of the daily
// logins waits for approval, then runs.
func TestApprovalAboveFivePercent(t *testing.T) {
	// 3 shards of 40 logins: 7.5%.
	h, f := intentHarness(t, 3, Budget{Total: 40, Remaining: 40, MaxConcurrency: 1}, nil)
	status := h.bindStatus()
	r := h.register("a", "i1", map[string]any{"intents": []string{"GUILD_MESSAGES"}})
	if r.Status != StatusPending {
		t.Fatalf("reply %+v", r)
	}
	if ann := h.nextStatus(status); ann.RoutingKey != "intents.approval_needed" {
		t.Fatalf("announced %s", ann.RoutingKey)
	}
	if r := h.do(map[string]any{"type": "heartbeat", "service": "a", "instanceId": "i1"}); r.Status != StatusApprovalNeeded {
		t.Fatalf("heartbeat %+v", r)
	}
	p, err := LoadPending(context.Background(), h.st)
	if err != nil || p == nil || p.Cost != 3 || p.EstimatedSec != 15 || !slices.Equal(p.Adds, []string{"GUILD_MESSAGES"}) {
		t.Fatalf("pending %+v %v", p, err)
	}
	time.Sleep(time.Second)
	if c := f.calls(); len(c) != 0 {
		t.Fatalf("changed without approval: %+v", c)
	}
	if err := Approve(context.Background(), h.st, p.Intents, time.Now()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the approved change", func() bool { return len(f.calls()) == 3 })
	if ann := h.nextStatus(status); ann.RoutingKey != "intents.active" {
		t.Fatalf("announced %s", ann.RoutingKey)
	}
	waitFor(t, "the pending change to clear", func() bool {
		p, _ := LoadPending(context.Background(), h.st)
		return p == nil
	})
}

// The reserve is kept: a change that would leave fewer logins than one
// full start waits.
func TestBudgetReserve(t *testing.T) {
	// 2 shards; 20% of 100 is 20; 21 left - 2 = 19 < 20.
	h, f := intentHarness(t, 2, Budget{Total: 100, Remaining: 21, MaxConcurrency: 1}, nil)
	h.register("a", "i1", map[string]any{"intents": []string{"GUILD_MESSAGES"}})
	time.Sleep(2 * time.Second)
	if c := f.calls(); len(c) != 0 {
		t.Fatalf("changed below the reserve: %+v", c)
	}
}

func TestPolicies(t *testing.T) {
	t.Run("locked", func(t *testing.T) {
		h, _ := intentHarness(t, 1, plenty, func(c *Config) { c.Policy = PolicyLocked })
		if r := h.register("a", "i1", map[string]any{"intents": []string{"GUILD_MESSAGES"}}); r.Code != CodeIntentNotAllowed {
			t.Fatalf("reply %+v", r)
		}
		if r := h.register("b", "i1", map[string]any{"intents": []string{"GUILDS"}}); r.Status != StatusActive {
			t.Fatalf("active intents: %+v", r)
		}
	})
	t.Run("approve", func(t *testing.T) {
		h, f := intentHarness(t, 1, plenty, func(c *Config) { c.Policy = PolicyApprove })
		h.register("a", "i1", map[string]any{"intents": []string{"GUILD_MESSAGES"}})
		waitFor(t, "approval_needed", func() bool {
			return h.do(map[string]any{"type": "heartbeat", "service": "a", "instanceId": "i1"}).Status == StatusApprovalNeeded
		})
		if c := f.calls(); len(c) != 0 {
			t.Fatalf("re-logins %+v", c)
		}
	})
}

// bindStatus returns a queue bound to every status announcement.
func (h *harness) bindStatus() <-chan amqp.Delivery {
	h.t.Helper()
	ch, err := h.conn.Channel()
	if err != nil {
		h.t.Fatal(err)
	}
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		h.t.Fatal(err)
	}
	if err := ch.QueueBind(q.Name, "intents.#", h.names.Status(), false, nil); err != nil {
		h.t.Fatal(err)
	}
	d, err := ch.Consume(q.Name, "", true, true, false, false, nil)
	if err != nil {
		h.t.Fatal(err)
	}
	return d
}

func (h *harness) nextStatus(d <-chan amqp.Delivery) amqp.Delivery {
	h.t.Helper()
	select {
	case m := <-d:
		spectest.Validate(h.t, "status.schema.json", m.Body)
		return m
	case <-time.After(10 * time.Second):
		h.t.Fatal("no status announcement")
		return amqp.Delivery{}
	}
}

// appFlags is a settable AppIntents.
type appFlags struct {
	mu   sync.Mutex
	priv uint64
}

func (a *appFlags) get(context.Context) (uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.priv, nil
}

func (a *appFlags) set(m uint64) {
	a.mu.Lock()
	a.priv = m
	a.mu.Unlock()
}

// Enabling a privileged intent in the Developer Portal needs no dgw
// restart: the next registration asking for it re-reads the flags.
func TestPortalEnableNoRestart(t *testing.T) {
	app := &appFlags{}
	h, f := intentHarness(t, 1, plenty, func(c *Config) { c.AppIntents, c.AppCheckMin = app.get, 100*time.Millisecond })
	if r := h.register("m", "i1", map[string]any{"intents": []string{"GUILD_MEMBERS"}}); r.Code != CodeIntentNotAllowed {
		t.Fatalf("before: %+v", r)
	}
	app.set(mask(t, "GUILD_MEMBERS"))
	time.Sleep(150 * time.Millisecond)
	if r := h.register("m", "i1", map[string]any{"intents": []string{"GUILD_MEMBERS"}}); r.Status != StatusPending {
		t.Fatalf("after enabling: %+v", r)
	}
	waitFor(t, "the change", func() bool { return len(f.calls()) == 1 })
}

// An intent Discord refused is added once the Developer Portal enables it,
// without restarting dgw or the bot.
func TestRefusedIntentRetriedWhenEnabled(t *testing.T) {
	app := &appFlags{}
	h, f := intentHarness(t, 1, plenty, func(c *Config) {
		c.Allowed = spec.Known()
		c.AppIntents, c.AppRefresh = app.get, 300*time.Millisecond
	})
	members := mask(t, "GUILD_MEMBERS")
	f.mu.Lock()
	f.refuse = members
	f.mu.Unlock()
	h.register("m", "i1", map[string]any{"intents": []string{"GUILDS", "GUILD_MEMBERS"}})
	waitFor(t, "the block", func() bool {
		return len(h.do(map[string]any{"type": "heartbeat", "service": "m", "instanceId": "i1"}).BlockedIntents) == 1
	})
	f.mu.Lock()
	f.refuse = 0
	f.mu.Unlock()
	app.set(members)
	waitFor(t, "the intent to be added", func() bool {
		r := h.do(map[string]any{"type": "heartbeat", "service": "m", "instanceId": "i1"})
		return r.Status == StatusActive && len(r.BlockedIntents) == 0
	})
	if c := f.calls(); len(c) != 2 {
		t.Fatalf("re-logins %+v", c)
	}
}

// When the flags enable an intent but Discord still refuses it, retries
// back off instead of spending a login every minute.
func TestRefusedDespiteFlagsBacksOff(t *testing.T) {
	members := mask(t, "GUILD_MEMBERS")
	app := &appFlags{priv: members}
	h, f := intentHarness(t, 1, plenty, func(c *Config) {
		c.AppIntents, c.AppRefresh, c.BlockBackoffMax = app.get, 200*time.Millisecond, time.Hour
	})
	f.mu.Lock()
	f.refuse = members
	f.mu.Unlock()
	h.register("m", "i1", map[string]any{"intents": []string{"GUILDS", "GUILD_MEMBERS"}})
	waitFor(t, "two attempts", func() bool { return len(f.calls()) >= 2 })
	first := time.Now()
	// The waits double: 200ms, 400ms, 800ms, ... so 3 s hold at most 4 more.
	time.Sleep(3 * time.Second)
	if n := len(f.calls()); n > 6 {
		t.Fatalf("%d attempts in %s", n, time.Since(first))
	}
}
