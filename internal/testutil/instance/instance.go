// Package instance is a bot instance's control connection for tests: it
// connects to the bootstrap vhost like a real instance, and sends control
// requests carrying the bot token (and the join key where needed),
// checking requests and replies against spec/.
package instance

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/spec/spectest"
)

// Client is one instance's control connection.
type Client struct {
	t       testing.TB
	ch      *amqp.Channel
	replies <-chan amqp.Delivery
	names   broker.Names
	Token   string
	Key     string
	n       atomic.Int64
}

// BootstrapURL is rootURL (the operator's AMQP URL) with the bootstrap
// user and vhost of namespace ns.
func BootstrapURL(rootURL, ns, password string) string {
	u, _ := url.Parse(rootURL)
	vh := ns + "-bootstrap"
	u.User = url.UserPassword(vh, password)
	u.Path, u.RawPath = "/"+vh, "/"+url.PathEscape(vh)
	return u.String()
}

// VhostURL is rootURL with its own login in vhost.
func VhostURL(rootURL, vhost string) string {
	u, _ := url.Parse(rootURL)
	u.Path, u.RawPath = "/"+vhost, "/"+url.PathEscape(vhost)
	return u.String()
}

// LoginURL is rootURL with a bot's login from a register reply.
func LoginURL(rootURL string, b *control.BrokerLogin) string {
	u, _ := url.Parse(VhostURL(rootURL, b.Vhost))
	u.User = url.UserPassword(b.Username, b.Password)
	return u.String()
}

// Dial connects to connURL (the bootstrap URL, or with prefix isolation
// the operator's) and waits until dgw's control queue in namespace ns has
// a consumer, which it checks with watchURL (a login that can see that
// queue: the operator's, in the same vhost).
func Dial(t testing.TB, connURL, watchURL, ns, token, key string) *Client {
	t.Helper()
	var conn *amqp.Connection
	waitFor(t, "the control connection", func() bool {
		var err error
		conn, err = amqp.Dial(connURL)
		return err == nil
	})
	t.Cleanup(func() { conn.Close() })
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	replies, err := ch.Consume("amq.rabbitmq.reply-to", "", true, false, false, false, nil)
	if err != nil {
		t.Fatalf("direct reply-to: %v", err)
	}
	c := &Client{t: t, ch: ch, replies: replies, names: broker.Names{Namespace: ns}, Token: token, Key: key}
	waitFor(t, "dgw's control queue", func() bool {
		ac, err := amqp.Dial(watchURL)
		if err != nil {
			return false
		}
		defer ac.Close()
		x, err := ac.Channel()
		if err != nil {
			return false
		}
		q, err := x.QueueDeclarePassive(c.names.ControlQueue(), false, false, false, false, nil)
		return err == nil && q.Consumers > 0
	})
	return c
}

// Do sends req (v, bot and joinKey are added when missing) and returns
// the reply.
func (c *Client) Do(req map[string]any) control.Reply {
	c.t.Helper()
	req["v"] = 1
	if _, ok := req["bot"]; !ok {
		req["bot"] = map[string]any{"token": c.Token}
	}
	if t := req["type"]; (t == "register" || t == "rotate_credentials") && req["joinKey"] == nil {
		req["joinKey"] = c.Key
	}
	body, _ := json.Marshal(req)
	spectest.Validate(c.t, "control/request.schema.json", body)
	id := fmt.Sprint(c.n.Add(1))
	if err := c.ch.PublishWithContext(context.Background(), c.names.Control(), broker.ControlKey, false, false,
		amqp.Publishing{ReplyTo: "amq.rabbitmq.reply-to", CorrelationId: id, Body: body}); err != nil {
		c.t.Fatal(err)
	}
	timeout := time.After(20 * time.Second)
	for {
		select {
		case d := <-c.replies:
			if d.CorrelationId != id {
				continue
			}
			spectest.Validate(c.t, "control/reply.schema.json", d.Body)
			var rep control.Reply
			_ = json.Unmarshal(d.Body, &rep)
			return rep
		case <-timeout:
			c.t.Fatalf("no reply to %s", req["type"])
		}
	}
}

// Register registers instance of service with intents.
func (c *Client) Register(service, instance string, intents ...string) control.Reply {
	c.t.Helper()
	if intents == nil {
		intents = []string{}
	}
	return c.Do(map[string]any{"type": "register", "service": service, "instanceId": instance, "intents": intents})
}

// Heartbeat keeps instance alive.
func (c *Client) Heartbeat(service, instance string) control.Reply {
	c.t.Helper()
	return c.Do(map[string]any{"type": "heartbeat", "service": service, "instanceId": instance})
}

func waitFor(t testing.TB, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
