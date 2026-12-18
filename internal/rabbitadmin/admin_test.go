package rabbitadmin_test

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/rabbitadmin"
	"github.com/oriel-beck/dgw/internal/testutil"
)

var rabbit *testutil.Rabbit

func TestMain(m *testing.M) { testutil.RunWithRabbit(m, &rabbit) }

func TestAdmin(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	ctx := context.Background()
	c, err := rabbitadmin.New(rabbit.AdminURL)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(c.String(), "guest:") {
		t.Fatalf("String shows the password: %s", c)
	}
	if err := c.Check(ctx); err != nil {
		t.Fatal(err)
	}
	// Twice: every call is repeatable.
	for range 2 {
		if err := c.PutVhost(ctx, "adm-1"); err != nil {
			t.Fatal(err)
		}
		if err := c.PutUser(ctx, "adm-1", "pw1"); err != nil {
			t.Fatal(err)
		}
		if err := c.PutPermissions(ctx, "adm-1", "adm-1", rabbitadmin.Permissions{Configure: "^$", Write: "^$", Read: "^dgw\\.q\\..*"}); err != nil {
			t.Fatal(err)
		}
		if err := c.PutVhostLimit(ctx, "adm-1", "max-queues", 5); err != nil {
			t.Fatal(err)
		}
		if err := c.PutUserLimit(ctx, "adm-1", "max-channels", 7); err != nil {
			t.Fatal(err)
		}
		if err := c.PutPolicy(ctx, "adm-1", "dgw-queues", rabbitadmin.Policy{Pattern: ".*", ApplyTo: "queues",
			Definition: map[string]any{"max-length-bytes": 1 << 30}}); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := c.VhostExists(ctx, "adm-1"); !ok || err != nil {
		t.Fatalf("exists: %v %v", ok, err)
	}
	u, _ := url.Parse(rabbit.URL)
	u.User, u.Path = url.UserPassword("adm-1", "pw1"), "/adm-1"
	conn, err := amqp.Dial(u.String())
	if err != nil {
		t.Fatalf("the new user cannot connect: %v", err)
	}
	ch, _ := conn.Channel()
	// configure ^$: no queue of its own.
	if _, err := ch.QueueDeclare("x", false, true, false, false, nil); err == nil {
		t.Fatal("the user declared a queue")
	}
	if users, err := c.Users(ctx, "adm-"); err != nil || len(users) != 1 {
		t.Fatalf("users %v %v", users, err)
	}
	closed := conn.NotifyClose(make(chan *amqp.Error, 1))
	for range 2 {
		if err := c.DeleteUser(ctx, "adm-1"); err != nil {
			t.Fatal(err)
		}
		if err := c.DeleteVhost(ctx, "adm-1"); err != nil {
			t.Fatal(err)
		}
	}
	<-closed // RabbitMQ closed the deleted user's connection
	if ok, _ := c.VhostExists(ctx, "adm-1"); ok {
		t.Fatal("vhost still there")
	}
	bad, _ := rabbitadmin.New(strings.Replace(rabbit.AdminURL, "guest:guest", "guest:wrong", 1))
	var e *rabbitadmin.Error
	if err := bad.Check(ctx); !errors.As(err, &e) || e.Status != 401 {
		t.Fatalf("wrong password: %v", err)
	}
}
