package main

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/gateway"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/internal/store"
)

// joinEnv sets the required settings for in-process runs.
func joinEnv(t *testing.T) (box *joinkey.Box, dbPath string) {
	_, hash, tokenKey := joinSettings(t)
	dbPath = filepath.Join(t.TempDir(), "dgw.db")
	for k, v := range map[string]string{"JOIN_KEY_HASH": hash, "TOKEN_KEY": tokenKey,
		"AMQP_URL": "amqp://dgw:pw@rabbitmq:5672/", "NAMESPACE": "ji", "SQLITE_PATH": dbPath,
		"BOOTSTRAP_PASSWORD": "", "ISOLATION": ""} {
		t.Setenv(k, v)
	}
	box, err := joinkey.NewBox(tokenKey)
	if err != nil {
		t.Fatal(err)
	}
	return box, dbPath
}

func TestJoinInfo(t *testing.T) {
	box, dbPath := joinEnv(t)

	// Before dgw has generated a password.
	if code, out := cli0("", "join-info"); code != 1 || !strings.Contains(out, "start dgw once") {
		t.Fatalf("no password yet: %d %s", code, out)
	}

	// The generated password, saved sealed in the store.
	st, err := store.OpenSQLite(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SaveValue(context.Background(), gateway.KeyBootstrapPassword,
		box.Seal(gateway.BootstrapPasswordLabel, []byte("generated-pw"))); err != nil {
		t.Fatal(err)
	}
	st.Close()
	code, out := cli0("", "join-info")
	if code != 0 || !strings.Contains(out, "amqp://ji-bootstrap:generated-pw@rabbitmq:5672/ji-bootstrap") ||
		!strings.Contains(out, "password  generated-pw") {
		t.Fatalf("saved password: %d %s", code, out)
	}

	// BOOTSTRAP_PASSWORD wins.
	t.Setenv("BOOTSTRAP_PASSWORD", "set-pw")
	if code, out := cli0("", "join-info"); code != 0 || !strings.Contains(out, "ji-bootstrap:set-pw@") {
		t.Fatalf("BOOTSTRAP_PASSWORD: %d %s", code, out)
	}

	// Another TOKEN_KEY can't open the saved one.
	t.Setenv("BOOTSTRAP_PASSWORD", "")
	other, _ := joinkey.NewTokenKey()
	t.Setenv("TOKEN_KEY", other)
	if code, out := cli0("", "join-info"); code != 1 || !strings.Contains(out, "TOKEN_KEY") {
		t.Fatalf("wrong TOKEN_KEY: %d %s", code, out)
	}

	t.Setenv("ISOLATION", "prefix")
	if code, out := cli0("", "join-info"); code != 0 || !strings.Contains(out, "dgw:***@rabbitmq") || strings.Contains(out, ":pw@") {
		t.Fatalf("prefix: %d %s", code, out)
	}
}

// dgw all refuses to start without the join settings, with an old
// DISCORD_TOKEN, or when per-bot vhosts can't be made.
func TestAllRefusesToStart(t *testing.T) {
	joinEnv(t)
	t.Setenv("JOIN_KEY_HASH", "")
	t.Setenv("DISCORD_TOKEN", "abc")
	code, out := cli0("", "all")
	if code != 2 || !strings.Contains(out, "JOIN_KEY_HASH is required") || !strings.Contains(out, "DISCORD_TOKEN is no longer read") {
		t.Fatalf("%d %s", code, out)
	}

	joinEnv(t)
	t.Setenv("DISCORD_TOKEN", "")
	t.Setenv("RABBITMQ_ADMIN_URL", "http://guest:guest@127.0.0.1:1")
	t.Setenv("REST_LISTEN", "127.0.0.1:0")
	code, out = cli0("", "all")
	if code != 1 || !strings.Contains(out, "ISOLATION=prefix") {
		t.Fatalf("management API unreachable: %d %s", code, out)
	}

	joinEnv(t)
	t.Setenv("DISCORD_TOKEN", "")
	t.Setenv("CACHE", "redis")
	t.Setenv("REDIS_URL", "redis://:hunter2@127.0.0.1:1")
	start := time.Now()
	code, out = cli0("", "all")
	if code != 1 || !strings.Contains(out, "Redis server is unreachable") || strings.Contains(out, "hunter2") ||
		time.Since(start) > 15*time.Second {
		t.Fatalf("Redis unreachable: %d after %v: %s", code, time.Since(start), out)
	}
}
