// Package testutil starts throwaway services for integration tests.
package testutil

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/rabbitmq"
)

// RabbitImage is the RabbitMQ image used by the tests.
const RabbitImage = "rabbitmq:4.4.2-management-alpine"

// Rabbit is a running RabbitMQ container.
type Rabbit struct {
	URL string
	// AdminURL is the management API with the admin account:
	// http://guest:guest@host:port.
	AdminURL string
	c        *rabbitmq.RabbitMQContainer
}

// StartRabbit starts RabbitMQ. Call it from TestMain and Stop the result
// when the tests are done. It returns nil, nil when tests run with -short.
func StartRabbit() (*Rabbit, error) {
	if testing.Short() {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	c, err := rabbitmq.Run(ctx, RabbitImage)
	if err != nil {
		return nil, fmt.Errorf("start RabbitMQ: %w", err)
	}
	url, err := c.AmqpURL(ctx)
	if err != nil {
		_ = testcontainers.TerminateContainer(c)
		return nil, err
	}
	httpURL, err := c.HttpURL(ctx)
	if err != nil {
		_ = testcontainers.TerminateContainer(c)
		return nil, err
	}
	admin := strings.Replace(httpURL, "://", "://"+c.AdminUsername+":"+c.AdminPassword+"@", 1)
	return &Rabbit{URL: url, AdminURL: admin, c: c}, nil
}

// ContainerID is the container's Docker ID.
func (r *Rabbit) ContainerID() string { return r.c.GetContainerID() }

// Stop removes the container.
func (r *Rabbit) Stop() {
	if r != nil {
		_ = testcontainers.TerminateContainer(r.c)
	}
}

// Ctl runs rabbitmqctl with the arguments inside the container.
func (r *Rabbit) Ctl(t testing.TB, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	code, out, err := r.c.Exec(ctx, append([]string{"rabbitmqctl"}, args...))
	var b strings.Builder
	if out != nil {
		_, _ = io.Copy(&b, out)
	}
	if err != nil || code != 0 {
		t.Fatalf("rabbitmqctl %v: exit %d, %v: %s", args, code, err, b.String())
	}
	return b.String()
}

// CloseConnections makes RabbitMQ close every client connection.
func (r *Rabbit) CloseConnections(t testing.TB) {
	r.Ctl(t, "close_all_connections", "test")
}

// Restart stops and starts the RabbitMQ application. Durable queues and
// persistent messages survive; the port stays the same.
func (r *Rabbit) Restart(t testing.TB, down time.Duration) {
	r.Ctl(t, "stop_app")
	time.Sleep(down)
	r.Ctl(t, "start_app")
	r.Ctl(t, "await_startup")
}

// RunWithRabbit is a TestMain helper: it starts RabbitMQ, runs the tests and
// stops it.
func RunWithRabbit(m *testing.M, rabbit **Rabbit, then ...func() int) {
	flag.Parse()
	r, err := StartRabbit()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	*rabbit = r
	code := m.Run()
	for _, f := range then {
		code = max(code, f())
	}
	r.Stop()
	StopServices()
	os.Exit(code)
}

// NeedRabbit skips the test when RabbitMQ is not running (-short).
func NeedRabbit(t testing.TB, r *Rabbit) {
	t.Helper()
	if r == nil {
		t.Skip("needs RabbitMQ (Docker); skipped with -short")
	}
}
