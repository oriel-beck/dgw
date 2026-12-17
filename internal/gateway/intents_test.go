package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/spec"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

// rpc sends control requests the way a client does.
type rpc struct {
	t       *testing.T
	ch      *amqp.Channel
	replies <-chan amqp.Delivery
	names   broker.Names
	n       atomic.Int64
}

func newRPC(t *testing.T, ns string) *rpc {
	t.Helper()
	conn, err := amqp.Dial(rabbit.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	ch, _ := conn.Channel()
	replies, err := ch.Consume("amq.rabbitmq.reply-to", "", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := &rpc{t: t, ch: ch, replies: replies, names: broker.Names{Namespace: ns}}
	// Wait for control to consume requests.
	waitFor(t, "control", func() bool {
		c, _ := conn.Channel()
		defer c.Close()
		q, err := c.QueueDeclarePassive(r.names.ControlQueue(), false, false, false, false, nil)
		return err == nil && q.Consumers > 0
	})
	return r
}

func (r *rpc) do(req map[string]any) control.Reply {
	r.t.Helper()
	req["v"] = 1
	body, _ := json.Marshal(req)
	id := fmt.Sprint(r.n.Add(1))
	if err := r.ch.PublishWithContext(context.Background(), r.names.Control(), broker.ControlKey, false, false,
		amqp.Publishing{ReplyTo: "amq.rabbitmq.reply-to", CorrelationId: id, Body: body}); err != nil {
		r.t.Fatal(err)
	}
	for {
		select {
		case d := <-r.replies:
			if d.CorrelationId != id {
				continue
			}
			var rep control.Reply
			_ = json.Unmarshal(d.Body, &rep)
			return rep
		case <-time.After(10 * time.Second):
			r.t.Fatalf("no reply to %s", body)
		}
	}
}

func (r *rpc) register(service, instance string, intents ...string) control.Reply {
	r.t.Helper()
	return r.do(map[string]any{"type": "register", "service": service, "instanceId": instance, "intents": intents})
}

func (r *rpc) heartbeat(service, instance string) control.Reply {
	r.t.Helper()
	return r.do(map[string]any{"type": "heartbeat", "service": service, "instanceId": instance})
}

// fastChanges shortens control's delays for tests.
func fastChanges(extra func(*Config)) func(*Config) {
	return func(c *Config) {
		c.Control = func(cc *control.Config) {
			cc.ChangeDelay, cc.ChangeDelayMax, cc.ChangeRetry = 500*time.Millisecond, 3*time.Second, 300*time.Millisecond
			cc.ExpiryInterval = 20 * time.Millisecond
			cc.AppCheckMin, cc.AppRefresh = 100*time.Millisecond, 300*time.Millisecond
		}
		if extra != nil {
			extra(c)
		}
	}
}

type traffic struct{ connections, identifies, resumes int }

func discordTraffic(srv *fakediscord.Server) traffic {
	st := srv.Stats()
	return traffic{st.Connections, st.Identifies, st.Resumes}
}

// The milestone 6 check: registering intents that are already active
// causes no Discord traffic.
func TestActiveIntentsNoTraffic(t *testing.T) {
	e := startGatewayWith(t, "noop", fakediscord.Config{Shards: 2, MaxConcurrency: 2}, fastChanges(nil), "GUILDS", "GUILD_MESSAGES")
	r := newRPC(t, "noop")
	before := discordTraffic(e.srv)
	if rep := r.register("a", "i1", "GUILD_MESSAGES"); rep.Status != control.StatusActive {
		t.Fatalf("reply %+v", rep)
	}
	if rep := r.register("b", "i1", "GUILDS", "GUILD_MESSAGES"); rep.Status != control.StatusActive {
		t.Fatalf("reply %+v", rep)
	}
	time.Sleep(4 * time.Second) // past the longest change delay
	if after := discordTraffic(e.srv); after != before {
		t.Fatalf("Discord traffic: before %+v, after %+v", before, after)
	}
}

// The milestone 6 check: 20 registrations within a second cause one
// change: one login per shard, with every new intent.
func TestTwentyRegistrationsOneChange(t *testing.T) {
	e := startGatewayWith(t, "burst", fakediscord.Config{Shards: 2, MaxConcurrency: 2}, fastChanges(nil), "GUILDS")
	r := newRPC(t, "burst")
	adds := []string{"GUILD_MESSAGES", "DIRECT_MESSAGES", "GUILD_MESSAGE_REACTIONS", "GUILD_MODERATION"}
	for i := range adds {
		r.register(fmt.Sprintf("s%d", i), "seed", "GUILDS") // services exist already
	}
	before := e.srv.Stats().Identifies
	start := time.Now()
	for i := 0; i < 20; i++ {
		rep := r.register(fmt.Sprintf("s%d", i%len(adds)), fmt.Sprintf("i%d", i), "GUILDS", adds[i%len(adds)])
		if rep.Status != control.StatusPending {
			t.Fatalf("registration %d: %+v", i, rep)
		}
	}
	if took := time.Since(start); took > time.Second {
		t.Fatalf("20 registrations took %s", took)
	}
	want, _ := spec.ParseNames(append([]string{"GUILDS"}, adds...))
	waitFor(t, "the change", func() bool {
		ss := e.srv.Sessions()
		n := 0
		for _, s := range ss {
			if s.Connected && s.Intents == want {
				n++
			}
		}
		return n == 2
	})
	time.Sleep(4 * time.Second) // nothing else follows
	if got := e.srv.Stats().Identifies - before; got != 2 {
		t.Fatalf("%d logins; want 2 (one change on 2 shards)", got)
	}
	if rep := r.heartbeat("s0", "i0"); rep.Status != control.StatusActive {
		t.Fatalf("after the change: %+v", rep)
	}
}

// The milestone 6 check: an unapproved privileged intent is rejected and no
// other service is affected.
func TestUnapprovedPrivilegedRejected(t *testing.T) {
	e := startGatewayWith(t, "priv", fakediscord.Config{NoPrivileged: true}, fastChanges(nil), "GUILDS", "GUILD_MESSAGES")
	r := newRPC(t, "priv")
	ok := r.register("ok", "i1", "GUILD_MESSAGES")
	before := discordTraffic(e.srv)
	rep := r.register("members", "i1", "GUILD_MEMBERS")
	if rep.Code != control.CodeIntentNotAllowed || !slices.Equal(rep.MissingIntents, []string{"GUILD_MEMBERS"}) {
		t.Fatalf("reply %+v", rep)
	}
	e.srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22,
		Data: map[string]any{"id": "1", "guild_id": "4194304"}})
	expectEvent(t, e, ok.Queues[0], "MESSAGE_CREATE")
	time.Sleep(4 * time.Second)
	if after := discordTraffic(e.srv); after != before {
		t.Fatalf("Discord traffic: before %+v, after %+v", before, after)
	}
}

// A privileged intent allowed by the operator but refused by Discord: the
// shard goes back to its intents, the intent is blocked, events flow.
func TestRefusedPrivilegedBlocked(t *testing.T) {
	all := spec.Known()
	e := startGatewayWith(t, "refused", fakediscord.Config{NoPrivileged: true},
		fastChanges(func(c *Config) { c.AllowedIntents = all }), "GUILDS", "GUILD_MESSAGES")
	r := newRPC(t, "refused")
	ok := r.register("ok", "i1", "GUILD_MESSAGES")
	if rep := r.register("members", "i1", "GUILD_MEMBERS"); rep.Status != control.StatusPending {
		t.Fatalf("reply %+v", rep)
	}
	waitFor(t, "the intent to be blocked", func() bool {
		return len(r.heartbeat("members", "i1").BlockedIntents) == 1
	})
	waitFor(t, "the shard to be back", func() bool {
		// Sessions() is sorted by ID, not by age: look for any live one.
		for _, s := range e.srv.Sessions() {
			if s.Connected {
				return true
			}
		}
		return false
	})
	e.srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22,
		Data: map[string]any{"id": "1", "guild_id": "4194304"}})
	expectEvent(t, e, ok.Queues[0], "MESSAGE_CREATE")
}

// The milestone 6 check: a change costing more than 5% of the daily logins
// waits for approval.
func TestChangeWaitsForApproval(t *testing.T) {
	// 3 shards of 40 daily logins: 7.5%.
	e := startGatewayWith(t, "approve", fakediscord.Config{Shards: 3, MaxConcurrency: 3, SessionStartTotal: 40},
		fastChanges(nil), "GUILDS")
	r := newRPC(t, "approve")
	before := e.srv.Stats().Identifies
	r.register("a", "i1", "GUILDS", "GUILD_MESSAGES")
	waitFor(t, "approval_needed", func() bool {
		return r.heartbeat("a", "i1").Status == control.StatusApprovalNeeded
	})
	time.Sleep(4 * time.Second)
	if n := e.srv.Stats().Identifies - before; n != 0 {
		t.Fatalf("%d logins before approval", n)
	}
	p, err := control.LoadPending(context.Background(), e.store)
	if err != nil || p == nil || p.Cost != 3 {
		t.Fatalf("pending %+v %v", p, err)
	}
	if err := control.Approve(context.Background(), e.store, p.Intents, time.Now()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the approved change", func() bool {
		return r.heartbeat("a", "i1").Status == control.StatusActive
	})
	if n := e.srv.Stats().Identifies - before; n != 3 {
		t.Fatalf("%d logins after approval; want 3", n)
	}
}

func expectEvent(t *testing.T, e *env, queue, name string) {
	t.Helper()
	msgs, err := e.ch.Consume(queue, "", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case d := <-msgs:
		if d.Type != name {
			t.Fatalf("got %s", d.Type)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("no %s in %s", name, queue)
	}
}

// Enabling a privileged intent in the Developer Portal while dgw runs:
// the next registration gets it, with no restart of dgw.
func TestPortalEnableWhileRunning(t *testing.T) {
	e := startGatewayWith(t, "portal", fakediscord.Config{NoPrivileged: true}, fastChanges(nil), "GUILDS")
	r := newRPC(t, "portal")
	if rep := r.register("m", "i1", "GUILDS", "GUILD_MEMBERS"); rep.Code != control.CodeIntentNotAllowed {
		t.Fatalf("before: %+v", rep)
	}
	members, _ := spec.ParseNames([]string{"GUILD_MEMBERS"})
	e.srv.SetPrivileged(members)
	time.Sleep(150 * time.Millisecond)
	if rep := r.register("m", "i1", "GUILDS", "GUILD_MEMBERS"); rep.Status != control.StatusPending {
		t.Fatalf("after enabling: %+v", rep)
	}
	waitFor(t, "the change", func() bool { return r.heartbeat("m", "i1").Status == control.StatusActive })
}
