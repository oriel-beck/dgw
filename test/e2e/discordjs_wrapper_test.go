package e2e

import (
	"bufio"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/gateway"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

// TestDiscordJSWrapper attaches a real discord.js Client via @dgw/discord.js,
// verifies READY cache population, handles Events.MessageCreate, and sends a
// reply through dgw's REST proxy.
func TestDiscordJSWrapper(t *testing.T) {
	needNode(t)
	dir, err := filepath.Abs("../../wrappers/discordjs")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "dist", "index.js")); err != nil {
		t.Skip("build wrappers/discordjs first (npm run build)")
	}

	const guildID = uint64(1 << 22)
	const channelID = guildID + 1
	e := startBots(t, fakediscord.Config{
		Guilds: []fakediscord.Guild{{
			ID: guildID,
			Data: map[string]any{
				"name": "wrapper-guild",
				"channels": []any{
					map[string]any{"id": strconv.FormatUint(channelID, 10), "name": "general", "type": 0, "position": 0, "permission_overwrites": []any{}},
				},
				"roles": []any{
					map[string]any{"id": strconv.FormatUint(guildID, 10), "name": "@everyone", "permissions": "0", "position": 0,
						"color": 0, "hoist": false, "managed": false, "mentionable": false},
				},
			},
		}},
	}, true, "GUILDS", "GUILD_MESSAGES", "MESSAGE_CONTENT")

	auth := "Bot " + e.reg.RestSecret
	base := strings.TrimSuffix(e.reg.RestURL, "/api/v10") + gateway.StatePrefix
	waitFor(t, "guild cache", func() bool {
		code, _ := getAuthed(base+"/guilds/"+strconv.FormatUint(guildID, 10), auth)
		return code == http.StatusOK
	})

	cmd := exec.Command("node", "test/echo.mjs")
	cmd.Dir = dir
	cmd.Env = append(append(os.Environ(), e.clientEnv()...), "SERVICE=djs-echo")
	stdout, _ := cmd.StdoutPipe()
	var stderr lockedBuffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("discordjs stderr:\n%s", stderr.String())
		}
	})

	lines := make(chan string, 16)
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			lines <- sc.Text()
		}
		close(lines)
	}()

	waitLine := func(prefix string) string {
		t.Helper()
		select {
		case l, ok := <-lines:
			if !ok {
				t.Fatalf("echo.mjs exited before %q; stderr:\n%s", prefix, stderr.String())
			}
			if !strings.HasPrefix(l, prefix) {
				t.Fatalf("got %q, want prefix %q", l, prefix)
			}
			return l
		case <-time.After(20 * time.Second):
			t.Fatalf("timed out waiting for %q; stderr:\n%s", prefix, stderr.String())
			return ""
		}
	}

	ready := waitLine("ready ")
	if !strings.Contains(ready, "guilds=1") || !strings.Contains(ready, "user=1001") {
		t.Fatalf("unexpected ready: %q", ready)
	}

	e.srv.Dispatch(fakediscord.Event{
		Name:    "MESSAGE_CREATE",
		GuildID: guildID,
		Data: map[string]any{
			"id":         "5001",
			"channel_id": strconv.FormatUint(channelID, 10),
			"guild_id":   strconv.FormatUint(guildID, 10),
			"content":    "!ping",
			"timestamp":  "2026-12-20T00:00:00.000Z",
			"author":     map[string]any{"id": "9001", "username": "alice", "discriminator": "0"},
		},
	})

	replied := waitLine("replied ")
	if !strings.Contains(replied, "5001") {
		t.Fatalf("unexpected reply line: %q", replied)
	}
	if st := e.srv.RESTStats(); st.Requests == 0 {
		t.Fatalf("expected REST request at fake Discord, got %+v", st)
	}
}
