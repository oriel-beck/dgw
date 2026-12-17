package broker

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/testutil"
)

var rabbit *testutil.Rabbit

func TestMain(m *testing.M) { testutil.RunWithRabbit(m, &rabbit) }

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// consumer binds a fresh durable queue to the events exchange.
type consumer struct {
	t  *testing.T
	ch *amqp.Channel
}

func newConsumer(t *testing.T, names Names, queue, binding string) *consumer {
	t.Helper()
	conn, err := amqp.Dial(rabbit.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	if err := DeclareExchanges(ch, names); err != nil {
		t.Fatal(err)
	}
	if _, err := ch.QueueDeclare(queue, true, false, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := ch.QueueBind(queue, binding, names.Events(), false, nil); err != nil {
		t.Fatal(err)
	}
	return &consumer{t: t, ch: ch}
}

// collect reads until n distinct message IDs have arrived.
func collect(t *testing.T, msgs <-chan amqp.Delivery, n int) map[string]int {
	t.Helper()
	seen := map[string]int{}
	deadline := time.After(60 * time.Second)
	for len(seen) < n {
		select {
		case d, ok := <-msgs:
			if !ok {
				t.Fatalf("consumer closed after %d messages", len(seen))
			}
			seen[d.MessageId]++
		case <-deadline:
			t.Fatalf("got %d of %d messages", len(seen), n)
		}
	}
	return seen
}

func msg(names Names, i int, confirmed func()) Message {
	return Message{
		Exchange:   names.Events(),
		RoutingKey: "TEST.guild.0.1",
		Publishing: amqp.Publishing{
			MessageId: fmt.Sprint(i), DeliveryMode: amqp.Persistent,
			Body: []byte(fmt.Sprintf(`{"i":%04d}`, i)), // 10 bytes
		},
		Confirmed: confirmed,
	}
}

func consume(t *testing.T, names Names, queue string) <-chan amqp.Delivery {
	t.Helper()
	c := newConsumer(t, names, queue, "#")
	msgs, err := c.ch.Consume(queue, "", true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	return msgs
}

func TestPublishConfirms(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	names := Names{Namespace: "pubconfirm"}
	msgs := consume(t, names, "pubconfirm.q")
	p := NewPublisher(PublisherConfig{URL: rabbit.URL, Names: names, Logger: quiet})

	var mu sync.Mutex
	var order []int
	const n = 2000
	for i := 0; i < n; i++ {
		i := i
		if err := p.Publish(context.Background(), msg(names, i, func() {
			mu.Lock()
			order = append(order, i)
			mu.Unlock()
		})); err != nil {
			t.Fatal(err)
		}
	}
	collect(t, msgs, n)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := p.Close(ctx); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(order) != n {
		t.Fatalf("%d confirms, want %d", len(order), n)
	}
	for i, v := range order {
		if v != i {
			t.Fatalf("confirm %d was for message %d", i, v)
		}
	}
	if err := p.Publish(context.Background(), msg(names, 0, nil)); err != ErrClosed {
		t.Fatalf("Publish after Close: %v", err)
	}
}

// Connections closed by the broker mid-stream lose nothing.
func TestPublishSurvivesConnectionLoss(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	names := Names{Namespace: "publoss"}
	newConsumer(t, names, "publoss.q", "#") // bind only
	p := NewPublisher(PublisherConfig{URL: rabbit.URL, Names: names, Logger: quiet, MinBackoff: 50 * time.Millisecond})
	defer closePublisher(p)

	var confirmed sync.WaitGroup
	const n = 3000
	confirmed.Add(n)
	published := make(chan error, 1)
	go func() {
		for i := 0; i < n; i++ {
			if err := p.Publish(context.Background(), msg(names, i, confirmed.Done)); err != nil {
				published <- err
				return
			}
			time.Sleep(2 * time.Millisecond) // about 6 s in all
		}
		published <- nil
	}()
	for k := 0; k < 3; k++ {
		time.Sleep(500 * time.Millisecond)
		rabbit.CloseConnections(t)
	}
	if err := <-published; err != nil {
		t.Fatal(err)
	}
	// Every confirmed message is stored in the durable queue; read it once
	// the disruptions are over.
	waitGroup(t, &confirmed)
	seen := collect(t, consume(t, names, "publoss.q"), n)
	if len(seen) != n {
		t.Fatalf("got %d distinct messages", len(seen))
	}
}

func waitGroup(t *testing.T, wg *sync.WaitGroup) {
	t.Helper()
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("not every message was confirmed")
	}
}

// A broker restart loses nothing: messages published while it is down are
// held and sent when it is back.
func TestPublishSurvivesBrokerRestart(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	names := Names{Namespace: "pubrestart"}
	newConsumer(t, names, "pubrestart.q", "#") // bind only
	p := NewPublisher(PublisherConfig{URL: rabbit.URL, Names: names, Logger: quiet, MinBackoff: 50 * time.Millisecond, MaxBackoff: 500 * time.Millisecond})
	defer closePublisher(p)

	var confirmed sync.WaitGroup
	const n = 600
	confirmed.Add(n)
	restarted := make(chan struct{})
	go func() {
		defer close(restarted)
		time.Sleep(100 * time.Millisecond)
		rabbit.Restart(t, time.Second)
	}()
	for i := 0; i < n; i++ {
		if err := p.Publish(context.Background(), msg(names, i, confirmed.Done)); err != nil {
			t.Fatal(err)
		}
		time.Sleep(3 * time.Millisecond)
	}
	<-restarted
	waitGroup(t, &confirmed)
	msgs := consume(t, names, "pubrestart.q")
	seen := collect(t, msgs, n)
	if len(seen) != n {
		t.Fatalf("got %d distinct messages", len(seen))
	}
}

// While RabbitMQ is down, Publish blocks once MaxPendingBytes are held.
func TestPublishBlocksWhenFull(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	names := Names{Namespace: "pubfull"}
	p := NewPublisher(PublisherConfig{URL: "amqp://guest:guest@127.0.0.1:1/", Names: names, Logger: quiet, MaxPendingBytes: 100})
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_ = p.Close(ctx)
	}()
	for i := 0; i < 10; i++ { // 10 x 10 bytes fit exactly
		if err := p.Publish(context.Background(), msg(names, i, nil)); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if err := p.Publish(ctx, msg(names, 99, nil)); err != context.DeadlineExceeded {
		t.Fatalf("Publish returned %v, want a deadline error", err)
	}
	if p.PendingBytes() != 100 {
		t.Fatalf("pending %d", p.PendingBytes())
	}
}

func closePublisher(p *Publisher) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = p.Close(ctx)
}
