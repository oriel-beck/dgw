package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/testutil"
)

// Requests forwarded to a bot's runtime that it never answered, because it
// exited (here: one it took, one still queued), get one reply each from
// the manager; a late answer from the runtime is not sent twice.
func TestExitAnswersPendingRequests(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	conn, err := amqp.Dial(rabbit.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	replies, err := ch.Consume(q.Name, "", true, true, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	sendCh, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	m := &manager{ctx: context.Background(), log: slog.New(slog.NewTextHandler(io.Discard, nil)),
		cfg: BotsConfig{RetryMin: time.Minute, RetryMax: time.Hour}, rpc: &rpcConn{ch: sendCh}}
	b := &bot{app: 1, requests: make(chan control.Inbound, 4), running: true}

	m.forward(b, inbound{body: []byte(`{}`), replyTo: q.Name, corr: "taken"}, nil, nil)
	taken := <-b.requests // the runtime took it, then stopped
	m.forward(b, inbound{body: []byte(`{}`), replyTo: q.Name, corr: "queued"}, nil, nil)
	m.exited(runtimeExit{b: b, err: errors.New("stopped")})
	taken.Done(control.Reply{Status: control.StatusActive}) // too late

	got := map[string]control.Reply{}
	deadline := time.After(10 * time.Second)
	for len(got) < 2 {
		select {
		case d := <-replies:
			var r control.Reply
			_ = json.Unmarshal(d.Body, &r)
			if _, dup := got[d.CorrelationId]; dup {
				t.Fatalf("two replies to %s", d.CorrelationId)
			}
			got[d.CorrelationId] = r
		case <-deadline:
			t.Fatalf("replies: %v", got)
		}
	}
	for corr, r := range got {
		if r.Code != control.CodeUnavailable || r.RetryAfterMs <= 0 {
			t.Errorf("%s: %+v", corr, r)
		}
	}
	select {
	case d := <-replies:
		t.Fatalf("an extra reply to %s", d.CorrelationId)
	case <-time.After(300 * time.Millisecond):
	}
	if len(b.requests) != 0 {
		t.Fatal("requests left for the next runtime")
	}

	// A planned restart: the taken request is answered, the waiting one
	// stays for the next runtime, which answers it.
	m.forward(b, inbound{body: []byte(`{}`), replyTo: q.Name, corr: "taken2"}, nil, nil)
	<-b.requests
	m.forward(b, inbound{body: []byte(`{}`), replyTo: q.Name, corr: "waiting"}, nil, nil)
	m.settleRequests(b, true, context.Canceled)
	select {
	case d := <-replies:
		if d.CorrelationId != "taken2" {
			t.Fatalf("reply to %s", d.CorrelationId)
		}
	case <-deadline:
		t.Fatal("no reply to the taken request")
	}
	if len(b.requests) != 1 {
		t.Fatalf("%d requests wait for the next runtime; want 1", len(b.requests))
	}
	next := <-b.requests
	next.Done(control.Reply{Status: control.StatusActive})
	select {
	case d := <-replies:
		if d.CorrelationId != "waiting" {
			t.Fatalf("reply to %s", d.CorrelationId)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the next runtime's answer was not sent")
	}
}
