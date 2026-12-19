package main

import (
	"errors"
	"os/exec"
	"strings"
	"syscall"
	"testing"

	"github.com/oriel-beck/dgw/internal/joinkey"
)

// TestDoctor joins a bot with the real binary, then runs dgw doctor against
// the fake Discord under good and broken conditions.
func TestDoctor(t *testing.T) {
	h := newHarness(t, "doctor")
	if err := h.stop(h.start(), syscall.SIGTERM); err != nil {
		t.Fatalf("exit: %v", err)
	}

	doctor := func(env ...string) (int, string) {
		t.Helper()
		cmd := exec.Command(h.bin, "doctor")
		cmd.Env = append(append([]string(nil), h.env...), env...)
		out, err := cmd.CombinedOutput()
		var ee *exec.ExitError
		switch {
		case err == nil:
			return 0, string(out)
		case errors.As(err, &ee):
			return ee.ExitCode(), string(out)
		}
		t.Fatal(err)
		return 0, ""
	}
	expect := func(what string, code int, env []string, want ...string) {
		t.Helper()
		got, out := doctor(env...)
		t.Logf("%s (exit %d):\n%s", what, got, out)
		if got != code {
			t.Fatalf("%s: exit %d, want %d\n%s", what, got, code, out)
		}
		for _, w := range want {
			if !strings.Contains(out, w) {
				t.Fatalf("%s: output lacks %q\n%s", what, w, out)
			}
		}
		if strings.Contains(out, token) {
			t.Fatalf("%s: the token was printed\n%s", what, out)
		}
	}

	expect("healthy", 0, nil, "Discord accepts it", "the privileged intents it requests are enabled",
		"999 of 1000 logins", "All checks passed")

	other, err := joinkey.NewTokenKey()
	if err != nil {
		t.Fatal(err)
	}
	expect("wrong TOKEN_KEY", 1, []string{"TOKEN_KEY=" + other}, "does not open with TOKEN_KEY", "fix: start dgw")

	expect("RabbitMQ down", 1, []string{"AMQP_URL=amqp://guest:guest@127.0.0.1:1/"}, "cannot connect to", "fix: check AMQP_URL")

	expect("prefix isolation", 0, []string{"ISOLATION=prefix"}, "every bot shares one vhost", "No failures, 1 warning")

	h.srv.SetRemaining(50)
	expect("few logins", 0, nil, "50 of 1000 logins left today", "No failures, 1 warning")
	h.srv.SetRemaining(0)
	expect("no logins", 1, nil, "0 of 1000 logins left today", "no session can start until the reset")
	h.srv.SetRemaining(1000)

	h.srv.SetAppPrivileged(0)
	expect("privileged intent not enabled", 1, nil, "requests MESSAGE_CONTENT", "Privileged Gateway Intents", "4014")
	h.srv.SetAppPrivileged(^uint64(0))

	h.srv.SetTokenValid(false)
	expect("token reset in the portal", 1, nil, "Discord rejected the token", "join with the new token")
	h.srv.SetTokenValid(true)

	expect("back to healthy", 0, nil, "All checks passed")
}
