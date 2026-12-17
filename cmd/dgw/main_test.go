package main

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/testutil"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

var rabbit *testutil.Rabbit

func TestMain(m *testing.M) { testutil.RunWithRabbit(m, &rabbit) }

func TestUsage(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run(nil, &out, &errOut); code != 2 || !strings.Contains(errOut.String(), "usage") {
		t.Fatalf("code %d, stderr %s", code, errOut.String())
	}
	if code := run([]string{"version"}, &out, &errOut); code != 0 || !strings.HasPrefix(out.String(), "dgw ") {
		t.Fatalf("code %d, stdout %s", code, out.String())
	}
}

// syncBuffer is a bytes.Buffer safe for the process's output goroutine.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}
func (s *syncBuffer) String() string { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

// The real binary publishes events, stops cleanly on SIGTERM and never
// prints the token.
func TestBinary(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	bin := filepath.Join(t.TempDir(), "dgw")
	if out, err := exec.Command("go", "build", "-race", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	const token = "super-secret-token-value"
	srv := fakediscord.New(fakediscord.Config{Token: token})
	defer srv.Close()

	conn, err := amqp.Dial(rabbit.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, _ := conn.Channel()
	names := broker.Names{Namespace: "bin"}
	if err := broker.DeclareExchanges(ch, names); err != nil {
		t.Fatal(err)
	}
	q, _ := ch.QueueDeclare("", false, true, true, false, nil)
	_ = ch.QueueBind(q.Name, "#", names.Events(), false, nil)
	msgs, _ := ch.Consume(q.Name, "", true, true, false, false, nil)

	var out syncBuffer
	cmd := exec.Command(bin, "all")
	cmd.Env = append(os.Environ(),
		"DISCORD_TOKEN="+token, "AMQP_URL="+rabbit.URL, "NAMESPACE=bin",
		"DISCORD_API_URL="+srv.URL()+"/api/v10", "INTENTS=GUILD_MESSAGES", "LOG_LEVEL=debug")
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Process.Kill()

	deadline := time.Now().Add(20 * time.Second)
	for len(srv.Sessions()) == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("no session; output:\n%s", out.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22,
		Data: map[string]any{"id": "1", "guild_id": "4194304"}})
	select {
	case d := <-msgs:
		if d.RoutingKey != "MESSAGE_CREATE.guild.1.4194304" {
			t.Fatalf("key %s", d.RoutingKey)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("no event; output:\n%s", out.String())
	}

	_ = cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("exit: %v\n%s", err, out.String())
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("did not stop on SIGTERM\n%s", out.String())
	}
	// A clean stop keeps the session resumable (closed with 4200).
	if s := srv.Sessions()[0]; !s.Resumable || srv.Stats().BadCloses != 0 {
		t.Fatalf("session after SIGTERM: %+v", s)
	}
	if strings.Contains(out.String(), token) {
		t.Fatalf("token printed:\n%s", out.String())
	}
}
