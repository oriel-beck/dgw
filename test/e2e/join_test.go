package e2e

import (
	"os"
	"os/exec"
	"regexp"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/test/fakediscord"
)

// A TypeScript instance joins a bot dgw does not run yet: it registers
// through the bootstrap vhost with the token and the join key, gets the
// bot key and consumes with the bot's own login. A second instance starts
// with only the bot key. Rotating renews the login and the key, and events
// keep arriving. A wrong join key fails at once with JOIN_KEY_INVALID.
func TestClientJoinsAndRotates(t *testing.T) {
	e := startBots(t, fakediscord.Config{}, false, "GUILD_MESSAGES")
	if n := len(e.srv.Sessions()); n != 0 {
		t.Fatalf("%d sessions before any instance joined", n)
	}

	bad := exec.Command("node", fixture)
	bad.Env = append(append(os.Environ(), e.clientEnv()...), "JOIN_KEY=wrong-key-wrong-key-wrong-key-wrong",
		"SERVICE=bad", "INTENTS=GUILD_MESSAGES", "SINK_URL="+e.sink.srv.URL)
	start := time.Now()
	out, err := bad.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "JOIN_KEY_INVALID") {
		t.Fatalf("wrong join key: %v\n%s", err, out)
	}
	if d := time.Since(start); d > 20*time.Second {
		t.Fatalf("a wrong join key took %v to fail; it must not be retried", d)
	}

	in := e.start("j1", "joined", "GUILD_MESSAGES", "PRINT_BOT_KEY=1")
	key := strings.TrimPrefix(nextLine(t, in, "botkey "), "botkey ")
	if !regexp.MustCompile(`^dgwk_[A-Za-z0-9_-]{43}$`).MatchString(key) {
		t.Fatalf("bot key %q", key)
	}
	waitFor(t, "the bot's shard", func() bool {
		ss := e.srv.Sessions()
		return len(ss) == 1 && ss[0].Connected
	})
	e.waitIDs("joined", []string{e.guildMessage(1, 0)})

	// A second instance with only the bot key: no token, no join key.
	e.botKey = key
	e.start("j2", "keyonly", "GUILD_MESSAGES")
	e.waitIDs("keyonly", []string{e.guildMessage(2, 1)})

	// Rotate: the first instance moves to the new login and key and still
	// gets events.
	_ = in.cmd.Process.Signal(syscall.SIGUSR2)
	line := nextLine(t, in, "rotate")
	f := strings.Fields(line)
	if gatewayMode && len(f) == 2 {
		f = []string{f[0], "no-login-r1", f[1]} // only the key is renewed
	}
	if len(f) != 3 || f[0] != "rotated" || !strings.HasSuffix(f[1], "-r1") || f[2] == key {
		t.Fatalf("rotation: %q", line)
	}
	e.waitIDs("joined", []string{e.guildMessage(3, 2)})
}

// nextLine waits for an instance's next stdout line starting with prefix.
func nextLine(t *testing.T, in *instance, prefix string) string {
	t.Helper()
	deadline := time.After(20 * time.Second)
	for {
		select {
		case line := <-in.lines:
			if strings.HasPrefix(line, prefix) {
				return line
			}
		case <-deadline:
			t.Fatalf("no %q line from %s; stderr:\n%s", prefix, in.label, in.out.String())
		}
	}
}
