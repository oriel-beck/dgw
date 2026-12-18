package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/testutil"
)

var rabbit *testutil.Rabbit

func TestMain(m *testing.M) { testutil.RunWithRabbit(m, &rabbit) }

func startBus(t *testing.T, ns, id string, h Handler) *Bus {
	t.Helper()
	testutil.NeedRabbit(t, rabbit)
	if h == nil {
		h = func(context.Context, string, json.RawMessage) (any, error) { return nil, nil }
	}
	b := NewBus(BusConfig{URL: rabbit.URL, Namespace: ns, ID: id, Handler: h})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); b.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	select {
	case <-b.Ready():
	case <-time.After(10 * time.Second):
		t.Fatal("bus not connected")
	}
	return b
}

func TestBus(t *testing.T) {
	notes := make(chan string, 1)
	w := startBus(t, "bus", "worker-1", func(_ context.Context, typ string, body json.RawMessage) (any, error) {
		switch typ {
		case "echo":
			var v map[string]int
			_ = json.Unmarshal(body, &v)
			v["n"]++
			return v, nil
		case "refuse":
			return nil, &session.CloseError{Code: 4014, Reason: "Disallowed intent(s)"}
		case "note":
			notes <- string(body)
			return nil, nil
		}
		return nil, errors.New("unknown " + typ)
	})
	c := startBus(t, "bus", "control-1", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var out map[string]int
	if err := c.Call(ctx, "worker-1", "echo", map[string]int{"n": 41}, &out); err != nil || out["n"] != 42 {
		t.Fatalf("echo: %v %v", out, err)
	}
	err := c.Call(ctx, "worker-1", "refuse", nil, nil)
	var ce *session.CloseError
	var re *RemoteError
	if !errors.As(err, &ce) || ce.Code != 4014 || !errors.As(err, &re) {
		t.Fatalf("refuse: %v", err)
	}
	if err := c.Call(ctx, "worker-1", "nope", nil, nil); err == nil || err.Error() != "unknown nope" {
		t.Fatalf("unknown: %v", err)
	}
	if err := c.Notify(ctx, "worker-1", "note", "hi"); err != nil {
		t.Fatal(err)
	}
	select {
	case n := <-notes:
		if n != `"hi"` {
			t.Fatalf("note %s", n)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("notification lost")
	}

	// Nobody serves the control key yet: the call fails at once.
	start := time.Now()
	if err := w.Call(ctx, ControlKey, "echo", map[string]int{}, nil); !errors.Is(err, ErrNoServer) || time.Since(start) > 3*time.Second {
		t.Fatalf("unserved: %v after %v", err, time.Since(start))
	}
	// One process at a time serves it.
	other := startBus(t, "bus", "control-2", nil)
	if err := c.Serve(ctx, ControlKey); err != nil {
		t.Fatal(err)
	}
	if err := other.Serve(ctx, ControlKey); err == nil {
		t.Fatal("two processes serve the control key")
	}
	// c answers with no handler of its own: nil.
	if err := w.Call(ctx, ControlKey, "anything", nil, nil); err != nil {
		t.Fatalf("served: %v", err)
	}
	c.StopServing(ControlKey)
	if err := other.Serve(ctx, ControlKey); err != nil {
		t.Fatalf("after StopServing: %v", err)
	}
	if err := w.Call(ctx, ControlKey, "anything", nil, nil); err != nil {
		t.Fatalf("served by the other: %v", err)
	}

	// A call that is never answered ends with its context.
	short, cancelShort := context.WithTimeout(ctx, 300*time.Millisecond)
	defer cancelShort()
	slow := startBus(t, "bus", "slow", func(ctx context.Context, _ string, _ json.RawMessage) (any, error) {
		<-ctx.Done()
		return nil, nil
	})
	_ = slow
	if err := c.Call(short, "slow", "x", nil, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("slow: %v", err)
	}
}
