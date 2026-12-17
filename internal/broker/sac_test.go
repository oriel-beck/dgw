package broker

import (
	"context"
	"strconv"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/testutil"
)

// Partition handover relies on this RabbitMQ behaviour: with
// x-single-active-consumer, closing the active consumer's channel returns
// its unacknowledged messages to the queue head, and the next consumer gets
// them first, in order. Cancelling the consumer instead of closing the
// channel does not give that guarantee, so clients close the channel.
func TestSingleActiveConsumerHandover(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	for _, qtype := range []string{"classic", "quorum"} {
		t.Run(qtype, func(t *testing.T) {
			conn, err := amqp.Dial(rabbit.URL)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			pubCh, _ := conn.Channel()
			q := "sac-" + qtype
			if _, err := pubCh.QueueDeclare(q, true, false, false, false, amqp.Table{
				"x-single-active-consumer": true, "x-queue-type": qtype}); err != nil {
				t.Fatal(err)
			}
			const n = 100
			for i := 1; i <= n; i++ {
				if err := pubCh.PublishWithContext(context.Background(), "", q, false, false,
					amqp.Publishing{Body: []byte(strconv.Itoa(i))}); err != nil {
					t.Fatal(err)
				}
			}
			consume := func(tag string) (*amqp.Channel, <-chan amqp.Delivery) {
				ch, _ := conn.Channel()
				_ = ch.Qos(10, 0, false)
				d, err := ch.Consume(q, tag, false, false, false, false, nil)
				if err != nil {
					t.Fatal(err)
				}
				return ch, d
			}
			chA, a := consume("a")
			_, b := consume("b")
			next := func(d <-chan amqp.Delivery) amqp.Delivery {
				select {
				case m := <-d:
					return m
				case <-time.After(10 * time.Second):
					t.Fatal("no message")
					return amqp.Delivery{}
				}
			}
			// A handles 1..5 and holds 6..10 unacknowledged.
			for i := 1; i <= 10; i++ {
				m := next(a)
				if i <= 5 {
					_ = m.Ack(false)
				}
			}
			chA.Close()
			for i := 6; i <= n; i++ {
				m := next(b)
				if got := string(m.Body); got != strconv.Itoa(i) {
					t.Fatalf("b got %s, want %d", got, i)
				}
				_ = m.Ack(false)
			}
			_, _ = pubCh.QueueDelete(q, false, false, false)
		})
	}
}
