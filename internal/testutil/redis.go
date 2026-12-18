package testutil

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// RedisImage is the Valkey image used by the tests (the cluster cache).
const RedisImage = "valkey/valkey:9.2.2-alpine"

var rd struct {
	once sync.Once
	url  string
	c    testcontainers.Container
	err  error
	n    atomic.Uint64
}

// RedisURL returns the URL of a Valkey container shared by the package's
// tests, starting it on first use. It skips the test with -short.
// StopServices removes it.
func RedisURL(t testing.TB) string {
	t.Helper()
	if testing.Short() {
		t.Skip("needs Valkey (Docker); skipped with -short")
	}
	rd.once.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		c, err := testcontainers.Run(ctx, RedisImage,
			testcontainers.WithExposedPorts("6379/tcp"),
			testcontainers.WithWaitStrategy(wait.ForListeningPort("6379/tcp")))
		if err != nil {
			rd.err = fmt.Errorf("start Valkey: %w", err)
			return
		}
		rd.c = c
		ep, err := c.PortEndpoint(ctx, "6379/tcp", "redis")
		rd.url, rd.err = ep, err
	})
	if rd.err != nil {
		t.Fatal(rd.err)
	}
	return rd.url
}

// RedisApp returns the shared Valkey URL and an application ID no other
// test uses, so tests sharing the container keep apart.
func RedisApp(t testing.TB) (string, uint64) {
	return RedisURL(t), 1_000_000 + rd.n.Add(1)
}
