package shard

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/spec"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

type recorder struct {
	mu   sync.Mutex
	msgs []broker.Message
	ch   chan broker.Message
}

func (r *recorder) Publish(_ context.Context, m broker.Message) error {
	r.mu.Lock()
	r.msgs = append(r.msgs, m)
	r.mu.Unlock()
	r.ch <- m
	return nil
}

func (r *recorder) next(t *testing.T) broker.Message {
	t.Helper()
	select {
	case m := <-r.ch:
		return m
	case <-time.After(10 * time.Second):
		t.Fatal("no message published")
	}
	return broker.Message{}
}

func run(t *testing.T, srv *fakediscord.Server, rec *recorder, epoch int64) {
	t.Helper()
	intents, _ := spec.ParseNames([]string{"GUILDS", "GUILD_MESSAGES", "DIRECT_MESSAGES", "MESSAGE_CONTENT"})
	sh := New(Config{
		ID: 0, Count: 1, Token: srv.Token(), GatewayURL: srv.GatewayURL(), Intents: intents,
		Names: broker.Names{Namespace: "dgw"}, Publisher: rec, Epoch: epoch,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
		Session: func(c *session.Config) {
			c.MinBackoff = 10 * time.Millisecond
		},
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = sh.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
}

func TestMessageProperties(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 100 * time.Millisecond})
	defer srv.Close()
	rec := &recorder{ch: make(chan broker.Message, 100)}
	run(t, srv, rec, 500)

	waitFor(t, func() bool { return len(srv.Sessions()) == 1 })
	data := `{"id":"9","guild_id":"81384788765712384","channel_id":"5", "content":"x"}`
	before := time.Now().Truncate(time.Second)
	srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 81384788765712384, Data: json.RawMessage(data)})
	m := rec.next(t)
	sid := srv.Sessions()[0].ID

	p := m.Publishing
	if m.Exchange != "dgw.events" || m.RoutingKey != "MESSAGE_CREATE.guild.2.81384788765712384" {
		t.Fatalf("exchange %s key %s", m.Exchange, m.RoutingKey)
	}
	if string(p.Body) != data || p.Type != "MESSAGE_CREATE" || p.MessageId != sid+":2" ||
		p.ContentType != "application/json" || p.DeliveryMode != 2 || p.Timestamp.Before(before) {
		t.Fatalf("publishing %+v body %s", p, p.Body)
	}
	if p.Headers["x-dgw-v"] != int32(1) || p.Headers["x-dgw-shard"] != "0/1" || p.Headers["x-dgw-pos"] != "500-2" {
		t.Fatalf("headers %v", p.Headers)
	}
	ms, _ := p.Headers["x-dgw-received-ms"].(int64)
	if ms != p.Timestamp.UnixMilli() || ms < before.UnixMilli() || ms > time.Now().UnixMilli() {
		t.Fatalf("x-dgw-received-ms %v, timestamp %v", p.Headers["x-dgw-received-ms"], p.Timestamp)
	}
}

// A new login moves to a higher epoch; a resume keeps it. READY and RESUMED
// are not published.
func TestEpochs(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 100 * time.Millisecond, IdentifyInterval: time.Millisecond})
	defer srv.Close()
	rec := &recorder{ch: make(chan broker.Message, 100)}
	run(t, srv, rec, 7)
	waitFor(t, func() bool { return len(srv.Sessions()) == 1 })

	send := func(id string) broker.Message {
		srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22,
			Data: map[string]any{"id": id, "guild_id": "4194304"}})
		return rec.next(t)
	}
	pos := func(m broker.Message) string { return m.Publishing.Headers["x-dgw-pos"].(string) }

	if p := pos(send("1")); p != "7-2" {
		t.Fatalf("pos %s", p)
	}
	sid := srv.Sessions()[0].ID
	_ = srv.SendReconnect(sid) // resume: same epoch
	waitFor(t, func() bool { return srv.Stats().Resumes == 1 })
	if p := pos(send("2")); p != "7-4" { // RESUMED took seq 3
		t.Fatalf("pos after resume %s", p)
	}
	_ = srv.SendInvalidSession(sid, false) // new login: next epoch
	waitFor(t, func() bool { return srv.Stats().Identifies == 2 })
	if p := pos(send("3")); p != "8-2" {
		t.Fatalf("pos after new login %s", p)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for _, m := range rec.msgs {
		if strings.HasPrefix(m.RoutingKey, "READY") || strings.HasPrefix(m.RoutingKey, "RESUMED") {
			t.Fatalf("published %s", m.RoutingKey)
		}
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
}
