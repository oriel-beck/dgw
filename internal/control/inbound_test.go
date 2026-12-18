package control

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/testutil"
	"github.com/oriel-beck/dgw/spec"
)

// With Requests, control takes requests from the bot manager instead of a
// queue and reports live instances; Remove then deletes the bot's queues
// and exchanges.
func TestInboundRequests(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	ns := fmt.Sprintf("inb%d", nsCounter.Add(1))
	names := broker.Names{Namespace: ns}
	reqs := make(chan Inbound)
	var mu sync.Mutex
	var live []int
	intents, _ := spec.ParseNames([]string{"GUILD_MESSAGES"})
	st := testutil.NewStoreDB(t).Open(t)
	bot := broker.Endpoint{URL: rabbit.URL, Names: names}
	srv, err := New(context.Background(), Config{AMQPURL: "amqp://unused.invalid", Names: names,
		Bot: bot, Store: st,
		Intents: intents, ShardsReady: func() (int, int) { return 1, 1 }, ExpiryInterval: 20 * time.Millisecond,
		InstanceTimeout: 500 * time.Millisecond, Logger: logger(), Requests: reqs,
		Send: func(context.Context, string, string, string, []byte) error { return nil },
		Live: func(n int) { mu.Lock(); live = append(live, n); mu.Unlock() }})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = srv.Run(ctx) }()
	stop := sync.OnceFunc(func() { cancel(); <-done })
	defer stop()

	do := func(in Inbound) Reply {
		t.Helper()
		got := make(chan Reply, 1)
		in.Done = func(r Reply) { got <- r }
		select {
		case reqs <- in:
		case <-time.After(10 * time.Second):
			t.Fatal("control does not take requests")
		}
		select {
		case r := <-got:
			return r
		case <-time.After(10 * time.Second):
			t.Fatal("no reply")
		}
		return Reply{}
	}
	body, _ := json.Marshal(map[string]any{"type": "register", "v": 1, "service": "svc", "instanceId": "a",
		"intents": []string{"GUILD_MESSAGES"}, "bot": map[string]string{"token": "t"}, "joinKey": "k"})
	if r := do(Inbound{Body: body}); r.Status != StatusActive || len(r.Queues) != 1 {
		t.Fatalf("register: %+v", r)
	}
	conn, err := amqp.Dial(rabbit.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	exists := func(declare func(ch *amqp.Channel) error) bool {
		ch, err := conn.Channel()
		if err != nil {
			t.Fatal(err)
		}
		defer ch.Close()
		return declare(ch) == nil
	}
	queue := func(ch *amqp.Channel) error {
		_, err := ch.QueueDeclarePassive(names.PartitionQueue("svc", 0), false, false, false, false, nil)
		return err
	}
	events := func(ch *amqp.Channel) error {
		return ch.ExchangeDeclarePassive(names.Events(), "topic", true, false, false, false, nil)
	}
	if !exists(queue) || !exists(events) {
		t.Fatal("queue or exchange missing")
	}
	// The instance goes silent: live drops to 0.
	waitFor(t, "the instance to expire", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(live) >= 3 && live[len(live)-1] == 0
	})
	mu.Lock()
	if live[0] != 0 || live[1] != 1 {
		t.Errorf("live reports %v, want 0 (start), 1 (registered), 0 (expired)", live)
	}
	mu.Unlock()
	stop()
	if err := Remove(context.Background(), bot, st); err != nil {
		t.Fatal(err)
	}
	if exists(queue) || exists(events) {
		t.Fatal("Remove kept the queue or the events exchange")
	}
	// Repeatable.
	if err := Remove(context.Background(), bot, st); err != nil {
		t.Fatal(err)
	}
}
