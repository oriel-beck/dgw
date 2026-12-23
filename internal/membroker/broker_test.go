package membroker

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
)

var names = broker.Names{Namespace: "t"}

// sink is a consumer that records what it gets.
type sink struct {
	mu   sync.Mutex
	got  []Delivery
	cons *Consumer
}

func (k *sink) deliver(d Delivery) { k.mu.Lock(); k.got = append(k.got, d); k.mu.Unlock() }

func (k *sink) take() []Delivery {
	k.mu.Lock()
	defer k.mu.Unlock()
	out := k.got
	k.got = nil
	return out
}

func consume(t *testing.T, s *Space, q string, prefetch int) *sink {
	t.Helper()
	k := &sink{}
	c, err := s.Consume(q, prefetch, k.deliver)
	if err != nil {
		t.Fatal(err)
	}
	k.cons = c
	return k
}

func bodies(ds []Delivery) []string {
	out := []string{}
	for _, d := range ds {
		out = append(out, string(d.Publishing.Body))
	}
	return out
}

func want(t *testing.T, what string, got []string, exp ...string) {
	t.Helper()
	if !slices.Equal(got, exp) {
		t.Fatalf("%s: got %v, want %v", what, got, exp)
	}
}

func space(t *testing.T, b *Broker, args amqp.Table, queues ...string) *Space {
	t.Helper()
	s := b.Space(names.Namespace)
	ch := s.Channel()
	if err := broker.DeclareExchanges(ch, names, broker.BotExchanges(names)...); err != nil {
		t.Fatal(err)
	}
	for _, q := range queues {
		if _, err := ch.QueueDeclare(q, true, false, false, false, args); err != nil {
			t.Fatal(err)
		}
		if err := ch.QueueBind(q, "#", names.Events(), false, nil); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func publish(t *testing.T, s *Space, key, body string, confirmed func()) {
	t.Helper()
	if err := s.Publish(context.Background(), broker.Message{Exchange: names.Events(), RoutingKey: key,
		Publishing: amqp.Publishing{Body: []byte(body)}, Confirmed: confirmed}); err != nil {
		t.Fatal(err)
	}
}

func TestMatches(t *testing.T) {
	for _, c := range []struct {
		pattern, key string
		want         bool
	}{
		{"#", "A.guild.1.2", true}, {"A.#", "A.guild.1.2", true}, {"A.#", "A", true}, {"A.#", "AB.guild.1.2", false},
		{"A.guild.#", "A.guild.1.2", true}, {"A.guild.#", "A.dm.1.2", false}, {"*.*.1.*", "A.guild.1.2", true},
		{"*.*.1.*", "A.guild.11.2", false}, {"*.*.1.*", "A.guild.1", false}, {"*.*.1.*", "A.guild.1.2.3", false},
		{"#.2", "A.guild.1.2", true}, {"#.2", "A.guild.1.3", false}, {"A", "A", true}, {"A", "A.b", false},
	} {
		if got := matches(c.pattern, c.key); got != c.want {
			t.Errorf("matches(%q, %q) = %v", c.pattern, c.key, got)
		}
	}
}

// An event is confirmed once every queue it went to is done with it, and
// at once when no queue wants it.
func TestConfirmedOnAck(t *testing.T) {
	b := New(Config{})
	s := space(t, b, nil, "a", "b")
	n := 0
	publish(t, s, "E.guild.1.1", "x", func() { n++ })
	ka, kb := consume(t, s, "a", 1), consume(t, s, "b", 1)
	ka.cons.Ack(ka.take()[0].Tag)
	if n != 0 {
		t.Fatal("confirmed while queue b still has it")
	}
	if b.Bytes() != 1 {
		t.Fatalf("%d bytes held", b.Bytes())
	}
	d := kb.take()[0]
	kb.cons.Ack(d.Tag, d.Tag)
	kb.cons.Ack(d.Tag)
	if n != 1 || b.Bytes() != 0 {
		t.Fatalf("confirmed %d times, %d bytes held", n, b.Bytes())
	}
	if err := s.Publish(context.Background(), broker.Message{Exchange: "t.nothing", RoutingKey: "E",
		Confirmed: func() { n++ }}); err != nil || n != 2 {
		t.Fatalf("unrouted: err %v, confirmed %d", err, n)
	}
}

func TestPrefetchAndRequeueKeepOrder(t *testing.T) {
	s := space(t, New(Config{}), amqp.Table{"x-single-active-consumer": true}, "q")
	for i := range 6 {
		publish(t, s, "E.guild.1.1", fmt.Sprint(i), nil)
	}
	k1, k2 := consume(t, s, "q", 3), consume(t, s, "q", 3)
	got := k1.take()
	want(t, "first consumer", bodies(got), "0", "1", "2")
	want(t, "second waits", bodies(k2.take()))
	k1.cons.Ack(got[1].Tag)
	want(t, "room for one", bodies(k1.take()), "3")
	k1.cons.Cancel()
	got = k2.take()
	want(t, "the rest in order", bodies(got), "0", "2", "3")
	if !got[0].Redelivered {
		t.Error("0 is not marked redelivered")
	}
	k1.cons.Ack(1, 2, 3) // too late: does nothing
	k2.cons.Ack(got[0].Tag, got[1].Tag, got[2].Tag)
	want(t, "end", bodies(k2.take()), "4", "5")
}

func TestExpiryAndLimits(t *testing.T) {
	b := New(Config{})
	s := space(t, b, amqp.Table{"x-message-ttl": int64(20), "x-expires": int64(60)}, "q")
	n := 0
	publish(t, s, "E", "old", func() { n++ })
	time.Sleep(30 * time.Millisecond)
	k := consume(t, s, "q", 10)
	want(t, "expired", bodies(k.take()))
	if n != 1 {
		t.Fatal("an expired event must be confirmed")
	}
	k.cons.Cancel()
	s.sweep(time.Now().Add(time.Second))
	if _, err := s.Consume("q", 1, k.deliver); err != ErrNoQueue {
		t.Fatalf("unused queue still there: %v", err)
	}

	s = space(t, b, amqp.Table{"x-max-length-bytes": int64(5)}, "small")
	for i := range 8 {
		publish(t, s, "E", fmt.Sprint(i), nil)
	}
	k = consume(t, s, "small", 10)
	want(t, "drop-head", bodies(k.take()), "3", "4", "5", "6", "7")
	if d := s.Stats().Dropped; d != 3 {
		t.Errorf("dropped %d", d)
	}
}

// When memory is full the largest backlog pays, not whoever publishes.
func TestEvictsTheLargestBacklog(t *testing.T) {
	b := New(Config{MaxBytes: 1000})
	mk := func(ns string) *Space {
		s := b.Space(ns)
		ch := s.Channel()
		_ = ch.ExchangeDeclare(names.Events(), "topic", true, false, false, false, nil)
		_, _ = ch.QueueDeclare("q", true, false, false, false, nil)
		_ = ch.QueueBind("q", "#", names.Events(), false, nil)
		return s
	}
	stuck, small := mk("stuck"), mk("small")
	ten := "0123456789"
	for range 10 {
		publish(t, small, "E", ten, nil)
	}
	for range 200 {
		publish(t, stuck, "E", ten, nil)
	}
	if b.Bytes() > 1000 {
		t.Errorf("%d bytes held", b.Bytes())
	}
	if st := small.Stats(); st.Dropped != 0 || st.Ready != 10 {
		t.Errorf("the small bot lost events: %+v", st)
	}
	if st := stuck.Stats(); st.Dropped == 0 || st.Ready < 50 {
		t.Errorf("stuck: %+v", st)
	}
}

// Close waits for events being handled, does not confirm the others, and
// keeps consumers for the next Open.
func TestCloseAndOpen(t *testing.T) {
	b := New(Config{})
	s := space(t, b, nil, "q")
	k := consume(t, s, "q", 1)
	var confirmed []string
	for _, x := range []string{"a", "b"} {
		publish(t, s, "E", x, func() { confirmed = append(confirmed, x) })
	}
	d := k.take()[0]
	time.AfterFunc(30*time.Millisecond, func() { k.cons.Ack(d.Tag) })
	if err := s.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	want(t, "confirmed", confirmed, "a")
	if err := s.Publish(context.Background(), broker.Message{}); err != broker.ErrClosed {
		t.Errorf("publish while closed: %v", err)
	}
	if b.Bytes() != 0 {
		t.Errorf("%d bytes held", b.Bytes())
	}
	s.Open()
	publish(t, s, "E", "c", nil)
	want(t, "after Open", bodies(k.take()), "c")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := s.Close(ctx); err != context.DeadlineExceeded {
		t.Errorf("Close with a stuck consumer: %v", err)
	}
}

func TestDeclareConflicts(t *testing.T) {
	s := space(t, New(Config{}), amqp.Table{"x-message-ttl": int64(20)}, "q")
	_, err := s.Channel().QueueDeclare("q", true, false, false, false, amqp.Table{"x-message-ttl": int64(30)})
	if ae, ok := err.(*amqp.Error); !ok || ae.Code != amqp.PreconditionFailed {
		t.Fatalf("got %v, want PRECONDITION_FAILED like RabbitMQ", err)
	}
	if _, err := s.Channel().QueueDeclare("q", true, false, false, false, amqp.Table{"x-message-ttl": int64(20)}); err != nil {
		t.Fatal(err)
	}
}

// Concurrent publishing, acknowledging and consumers coming and going keep
// a single-active-consumer queue in order and lose nothing.
func TestConcurrentOrder(t *testing.T) {
	const total = 5000
	b := New(Config{})
	s := space(t, b, amqp.Table{"x-single-active-consumer": true}, "q")
	var mu sync.Mutex
	confirmed, last := 0, 0
	seen := map[int]bool{}
	done := make(chan struct{})
	go func() {
		for i := 1; i <= total; i++ {
			publish(t, s, "E.guild.1.1", fmt.Sprint(i), func() {
				mu.Lock()
				if confirmed++; confirmed == total {
					close(done)
				}
				mu.Unlock()
			})
		}
	}()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 3 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				ch := make(chan Delivery, 16)
				c, err := s.Consume("q", 16, func(d Delivery) { ch <- d })
				if err != nil {
					t.Error(err)
					return
				}
				for range 50 + rand.IntN(200) {
					select {
					case d := <-ch:
						var i int
						fmt.Sscan(string(d.Publishing.Body), &i)
						mu.Lock()
						if !seen[i] {
							if i != last+1 {
								t.Errorf("got %d after %d", i, last)
							}
							seen[i], last = true, i
						}
						mu.Unlock()
						c.Ack(d.Tag)
					case <-stop:
						c.Cancel()
						return
					case <-time.After(5 * time.Millisecond):
					}
				}
				c.Cancel()
			}
		}()
	}
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Error("not every event was confirmed")
	}
	close(stop)
	wg.Wait()
	if b.Bytes() != 0 || s.Stats().Unacked != 0 {
		t.Errorf("left over: %d bytes, %+v", b.Bytes(), s.Stats())
	}
}
