package control

import (
	"errors"
	"fmt"
	"slices"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
)

// Interactions expire after 2.5 s: Discord wants a first response within 3.
const interactionTTLMs = 2500

// instanceQueueExpiryMs removes an unused broadcast queue after 5 minutes.
const instanceQueueExpiryMs = 5 * 60 * 1000

// topology declares and removes a service's exchange, queues and bindings.
// Every operation is idempotent, so the whole topology is declared again
// after each reconnect.
type topology struct {
	open      func() (broker.Channel, error)
	ch        broker.Channel
	names     broker.Names
	queueType string
}

// amqpChannels opens channels on a RabbitMQ connection.
func amqpChannels(conn *amqp.Connection) func() (broker.Channel, error) {
	return func() (broker.Channel, error) {
		ch, err := conn.Channel()
		if err != nil {
			return nil, err // not a nil *amqp.Channel in an interface
		}
		return ch, nil
	}
}

// errConflict wraps RabbitMQ's PRECONDITION_FAILED: a queue or exchange
// exists with other settings.
var errConflict = errors.New("exists with other settings")

func (t *topology) do(f func(ch broker.Channel) error) error {
	if t.ch == nil || t.ch.IsClosed() {
		ch, err := t.open()
		if err != nil {
			return err
		}
		t.ch = ch
	}
	err := f(t.ch)
	var ae *amqp.Error
	if errors.As(err, &ae) && ae.Code == amqp.PreconditionFailed {
		return fmt.Errorf("%w: %s", errConflict, ae.Reason)
	}
	return err
}

func (t *topology) queueArgs(s *service, ttlMs int64) amqp.Table {
	return amqp.Table{
		"x-queue-type":       t.queueType,
		"x-message-ttl":      ttlMs,
		"x-max-length-bytes": s.MaxBytes,
		"x-overflow":         "drop-head",
	}
}

// ensure declares everything the service has, including bindings in Bound.
func (t *topology) ensure(s *service) error {
	return t.do(func(ch broker.Channel) error {
		ex := t.names.ServiceExchange(s.Name)
		if err := ch.ExchangeDeclare(ex, amqp.ExchangeTopic, true, false, false, false, nil); err != nil {
			return err
		}
		if s.Mode == ModeShared {
			for p := 0; p < s.Partitions; p++ {
				args := t.queueArgs(s, s.TTLMs)
				if s.Ordering == OrderingGuild {
					args["x-single-active-consumer"] = true
				}
				q := t.names.PartitionQueue(s.Name, p)
				if _, err := ch.QueueDeclare(q, true, false, false, false, args); err != nil {
					return err
				}
				for _, k := range broker.SlotKeys(p, s.Partitions) {
					if err := ch.QueueBind(q, k, ex, false, nil); err != nil {
						return err
					}
				}
			}
		} else {
			for id := range s.Instances {
				if err := t.declareInstanceQueue(ch, s, id); err != nil {
					return err
				}
			}
		}
		for _, k := range s.Bound {
			if err := ch.ExchangeBind(ex, k, t.names.Events(), false, nil); err != nil {
				return err
			}
		}
		if s.Interactions {
			return t.bindInteractions(ch, s)
		}
		return nil
	})
}

func (t *topology) declareInstanceQueue(ch broker.Channel, s *service, id string) error {
	args := t.queueArgs(s, s.TTLMs)
	args["x-queue-type"] = "classic"
	args["x-expires"] = int64(instanceQueueExpiryMs)
	q := t.names.InstanceQueue(s.Name, id)
	if _, err := ch.QueueDeclare(q, true, false, false, false, args); err != nil {
		return err
	}
	return ch.QueueBind(q, "#", t.names.ServiceExchange(s.Name), false, nil)
}

func (t *topology) bindInteractions(ch broker.Channel, s *service) error {
	q := t.names.InteractionsQueue(s.Name)
	if _, err := ch.QueueDeclare(q, true, false, false, false, t.queueArgs(s, interactionTTLMs)); err != nil {
		return err
	}
	return ch.QueueBind(q, "INTERACTION_CREATE.#", t.names.Events(), false, nil)
}

// instance declares a broadcast instance's queue.
func (t *topology) instance(s *service, id string) error {
	return t.do(func(ch broker.Channel) error { return t.declareInstanceQueue(ch, s, id) })
}

// removeInstance deletes a broadcast instance's queue.
func (t *topology) removeInstance(s *service, id string) error {
	return t.do(func(ch broker.Channel) error {
		_, err := ch.QueueDelete(t.names.InstanceQueue(s.Name, id), false, false, false)
		return err
	})
}

// bind changes the service's bindings from the events exchange to keys
// and interactions, and records them in s.
func (t *topology) bind(s *service, keys []string, interactions bool) error {
	return t.do(func(ch broker.Channel) error {
		ex := t.names.ServiceExchange(s.Name)
		for _, k := range keys {
			if !slices.Contains(s.Bound, k) {
				if err := ch.ExchangeBind(ex, k, t.names.Events(), false, nil); err != nil {
					return err
				}
			}
		}
		for _, k := range s.Bound {
			if !slices.Contains(keys, k) {
				if err := ch.ExchangeUnbind(ex, k, t.names.Events(), false, nil); err != nil {
					return err
				}
			}
		}
		s.Bound = keys
		if interactions && !s.Interactions {
			if err := t.bindInteractions(ch, s); err != nil {
				return err
			}
		} else if !interactions && s.Interactions {
			// The queue stays; what it holds expires within seconds.
			if err := ch.QueueUnbind(t.names.InteractionsQueue(s.Name), "INTERACTION_CREATE.#", t.names.Events(), nil); err != nil {
				return err
			}
		}
		s.Interactions = interactions
		return nil
	})
}

// remove deletes the service's exchange (and with it every binding) and
// queues.
func (t *topology) remove(s *service) error {
	return t.do(func(ch broker.Channel) error {
		if err := ch.ExchangeDelete(t.names.ServiceExchange(s.Name), false, false); err != nil {
			return err
		}
		queues := []string{t.names.InteractionsQueue(s.Name)}
		for p := 0; p < s.Partitions; p++ {
			queues = append(queues, t.names.PartitionQueue(s.Name, p))
		}
		for id := range s.Instances {
			queues = append(queues, t.names.InstanceQueue(s.Name, id))
		}
		for _, q := range queues {
			if _, err := ch.QueueDelete(q, false, false, false); err != nil {
				return err
			}
		}
		return nil
	})
}
