package control

import (
	"context"
	"fmt"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/store"
)

// Remove deletes every saved service's exchange and queues, and the bot's
// exchanges, in the bot's endpoint: the bot leaves. Run it after the bot's
// control server and shards stopped. It does not touch the store.
// (Unused broadcast queues of instances that already expired go away on
// their own after 5 minutes.)
func Remove(ctx context.Context, bot broker.Endpoint, st store.Store) error {
	saved, err := st.LoadServices(ctx)
	if err != nil {
		return fmt.Errorf("load services: %w", err)
	}
	conn, err := amqp.DialConfig(bot.URL, amqp.Config{Properties: amqp.Table{"connection_name": "dgw (bot leaving)"}})
	if err != nil {
		return err
	}
	defer conn.Close()
	t := &topology{open: amqpChannels(conn), names: bot.Names}
	for _, r := range saved {
		sv, err := unmarshalService(r.Data, time.Now())
		if err != nil {
			continue // unreadable: its queues expire unused
		}
		if err := t.remove(sv); err != nil {
			return fmt.Errorf("delete service %s: %w", sv.Name, err)
		}
	}
	return t.do(func(ch broker.Channel) error {
		for _, ex := range broker.BotExchanges(bot.Names) {
			if err := ch.ExchangeDelete(ex.Name, false, false); err != nil {
				return fmt.Errorf("delete exchange %s: %w", ex.Name, err)
			}
		}
		return nil
	})
}
