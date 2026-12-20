package e2e

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/oriel-beck/dgw/internal/gateway"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

// TestDiscordJSLoadsReady is the framework start-up path with discord.js:
// discord.js's own packet handlers load GET /dgw/v1/ready, and its caches
// hold every guild with its channels and roles. The client never logs in.
// It needs test/discordjs's dependencies (npm ci there).
func TestDiscordJSLoadsReady(t *testing.T) {
	needNode(t)
	dir, err := filepath.Abs("../discordjs")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(dir, "node_modules", "discord.js")); err != nil {
		t.Skip("run npm ci in test/discordjs first")
	}

	const n = 10
	var guilds []fakediscord.Guild
	for i := uint64(1); i <= n; i++ {
		id := i << 22
		guilds = append(guilds, fakediscord.Guild{ID: id, Data: map[string]any{
			"name": fmt.Sprintf("guild %d", i),
			"channels": []any{
				map[string]any{"id": strconv.FormatUint(id+1, 10), "name": "general", "type": 0, "position": 0, "permission_overwrites": []any{}},
				map[string]any{"id": strconv.FormatUint(id+2, 10), "name": "random", "type": 0, "position": 1, "permission_overwrites": []any{}},
			},
			"roles": []any{
				map[string]any{"id": strconv.FormatUint(id, 10), "name": "@everyone", "permissions": "0", "position": 0,
					"color": 0, "hoist": false, "managed": false, "mentionable": false},
			},
		}})
	}
	e := startBots(t, fakediscord.Config{Guilds: guilds}, true, "GUILD_MESSAGES")
	auth := "Bot " + e.reg.RestSecret
	base := strings.TrimSuffix(e.reg.RestURL, "/api/v10") + gateway.StatePrefix
	last := strconv.FormatUint(n<<22, 10)
	waitFor(t, "the guild cache", func() bool {
		code, _ := getAuthed(base+"/guilds/"+last, auth)
		return code == http.StatusOK
	})

	cmd := exec.Command("node", "ready.mjs")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "READY_URL="+base+"/ready?shards=1&shard=0", "READY_AUTH="+auth)
	var stderr strings.Builder
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("ready.mjs: %v\n%s", err, stderr.String())
	}

	var got struct {
		User        string `json:"user"`
		Application string `json:"application"`
		Guilds      int    `json:"guilds"`
		Available   int    `json:"available"`
		Channels    int    `json:"channels"`
		Roles       int    `json:"roles"`
		PerGuild    map[string]struct {
			Available bool `json:"available"`
			Channels  int  `json:"channels"`
			Roles     int  `json:"roles"`
		} `json:"perGuild"`
	}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("ready.mjs output %q: %v", out, err)
	}
	if got.User != "1001" || got.Application != "1000" {
		t.Fatalf("user %s, application %s", got.User, got.Application)
	}
	if got.Guilds != n || got.Available != n || got.Channels != 2*n || got.Roles != n {
		t.Fatalf("caches: %d guilds (%d available), %d channels, %d roles; want %d, %d, %d, %d",
			got.Guilds, got.Available, got.Channels, got.Roles, n, n, 2*n, n)
	}
	for id, g := range got.PerGuild {
		if !g.Available || g.Channels != 2 || g.Roles != 1 {
			t.Fatalf("guild %s: %+v", id, g)
		}
	}
}

// getAuthed is a GET with an Authorization header; the status is 0 when
// the request fails.
func getAuthed(url, auth string) (int, string) {
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return 0, err.Error()
	}
	req.Header.Set("Authorization", auth)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}
