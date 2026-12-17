package main

import (
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/shard"
	"github.com/oriel-beck/dgw/spec"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

// The milestone 7 check: a crash (kill -9) at each handover step recovers.
// The restarted gateway resumes whichever session was saved, finishes the
// intent change, and no event sent during the whole run is lost.
func TestCrashDuringHandover(t *testing.T) {
	steps := []shard.HandoverStep{shard.StepOpened, shard.StepReady, shard.StepSwitched, shard.StepSaved, shard.StepClosed}
	for _, step := range steps {
		t.Run(string(step), func(t *testing.T) {
			t.Parallel()
			crashDuringHandover(t, step)
		})
	}
}

func crashDuringHandover(t *testing.T, step shard.HandoverStep) {
	h := newHarness(t, "crash-"+string(step))
	// GUILDS is always there: the guild cache is on.
	oldIntents, _ := spec.ParseNames([]string{"GUILDS", "GUILD_MESSAGES", "MESSAGE_CONTENT"})
	newIntents, _ := spec.ParseNames([]string{"GUILDS", "GUILD_MESSAGES", "MESSAGE_CONTENT", "DIRECT_MESSAGES"})

	// A session with the old intents, saved by a clean stop.
	cmd := h.start()
	h.dispatch(1, 50)
	h.waitAll(50)
	if err := h.stop(cmd, syscall.SIGTERM); err != nil {
		t.Fatalf("exit: %v", err)
	}

	// Traffic for the rest of the run, about 200 events per second.
	stop := make(chan struct{})
	sent := make(chan int)
	go func() {
		i := 51
		for {
			select {
			case <-stop:
				sent <- i - 1
				return
			case <-time.After(5 * time.Millisecond):
				h.dispatch(i, i)
				i++
			}
		}
	}()

	// Now the baseline wants DIRECT_MESSAGES too: the saved session is
	// resumed and control hands it over, until the crash.
	h.env = append(h.env, "INTENTS=GUILD_MESSAGES,MESSAGE_CONTENT,DIRECT_MESSAGES")
	cmd = h.launch("DGW_TEST_CRASH_AT=" + string(step))
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(90 * time.Second):
		t.Fatal("no crash")
	}
	if !strings.Contains(h.out.String(), "crashing at handover step "+string(step)) {
		t.Fatal("exited without reaching the step")
	}

	// Restart: whatever was saved is resumed and the change completes.
	cmd = h.launch()
	h.waitFor("a connected session with the new intents", func() bool {
		for _, s := range h.srv.Sessions() {
			if s.Connected && s.Intents == newIntents {
				return true
			}
		}
		return false
	})
	h.waitFor("the old session to be closed", func() bool {
		for _, s := range h.srv.Sessions() {
			if s.Connected && s.Intents == oldIntents {
				return false
			}
		}
		return true
	})
	stop <- struct{}{}
	n := <-sent
	h.waitAll(n)
	// The new intent works: a direct message arrives.
	h.srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", Scope: spec.ScopeDM,
		Data: map[string]any{"id": "dm", "channel_id": "6", "content": "hi"}})
	h.waitFor("the direct message", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return len(h.seen["dm"]) > 0
	})
	if err := h.stop(cmd, syscall.SIGTERM); err != nil {
		t.Fatalf("exit: %v", err)
	}
	h.mu.Lock()
	repeats := 0
	for _, mids := range h.seen {
		repeats += len(mids) - 1
	}
	h.mu.Unlock()
	st := h.srv.Stats()
	t.Logf("crash at %s: %d events, %d repeats, %d logins, %d resumes", step, n, repeats, st.Identifies, st.Resumes)
}
