package e2e

import (
	"os"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/test/fakediscord"
)

// A TypeScript instance joins a bot dgw does not run yet: it registers
// through the bootstrap vhost with the token and the join key, consumes
// with the bot's own login, rotates that login and keeps receiving. A
// wrong join key fails at once with JOIN_KEY_INVALID.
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

	in := e.start("j1", "joined", "GUILD_MESSAGES")
	waitFor(t, "the bot's shard", func() bool {
		ss := e.srv.Sessions()
		return len(ss) == 1 && ss[0].Connected
	})
	e.waitIDs("joined", []string{e.guildMessage(1, 0)})

	// Rotate: the instance moves to the new login and still gets events.
	_ = in.cmd.Process.Signal(syscall.SIGUSR2)
	select {
	case line := <-in.lines:
		if !strings.HasPrefix(line, "rotated ") || !strings.HasSuffix(line, "-r1") {
			t.Fatalf("rotation: %q", line)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("no rotation; stderr:\n%s", in.out.String())
	}
	e.waitIDs("joined", []string{e.guildMessage(2, 1)})
}
