package gateway

import (
	"bufio"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/oriel-beck/dgw/internal/cache"
	"github.com/oriel-beck/dgw/spec"
	"github.com/oriel-beck/dgw/spec/spectest"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

func stateGet(t *testing.T, url, auth string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest("GET", url, nil)
	req.Header.Set("Authorization", auth)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var b strings.Builder
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(nil, 1<<20)
	for sc.Scan() {
		b.WriteString(sc.Text() + "\n")
	}
	// Every response matches spec/http.openapi.json.
	const schemas = "http.openapi.json#/components/schemas/"
	path := req.URL.Path
	switch {
	case resp.StatusCode != 200:
		spectest.Validate(t, schemas+"Error", []byte(b.String()))
	case strings.HasSuffix(path, "/self"):
		spectest.Validate(t, schemas+"Self", []byte(b.String()))
	case strings.HasSuffix(path, "/guilds"):
		for _, line := range strings.Split(strings.TrimSpace(b.String()), "\n") {
			if line != "" {
				spectest.Validate(t, schemas+"Guild", []byte(line))
			}
		}
	case strings.HasSuffix(path, "/ready"):
		for _, line := range strings.Split(strings.TrimSpace(b.String()), "\n") {
			var kind struct {
				T string `json:"t"`
			}
			if err := json.Unmarshal([]byte(line), &kind); err != nil {
				t.Fatalf("ready line %q: %v", line, err)
			}
			ref := "ReadyDispatch"
			if kind.T == "GUILD_CREATE" {
				ref = "GuildCreateDispatch"
			}
			spectest.Validate(t, schemas+ref, []byte(line))
		}
	default:
		spectest.Validate(t, schemas+"Guild", []byte(b.String()))
	}
	return resp.StatusCode, b.String()
}

func stateBase(t *testing.T, ns string) string {
	t.Helper()
	rep := newRPC(t, ns).register("svc", "i1", "GUILD_MESSAGES")
	return strings.TrimSuffix(rep.RestURL, "/api/v10") + StatePrefix
}

// The cache serves the guilds' state, kept up to date, and GUILDS is
// requested even if no one asked for it.
func TestStateEndpoints(t *testing.T) {
	var guilds []fakediscord.Guild
	for i := uint64(1); i <= 10; i++ {
		guilds = append(guilds, fakediscord.Guild{ID: i << 22, Data: map[string]any{"name": "g",
			"channels": []any{map[string]any{"id": "100", "name": "general"}}}})
	}
	e := startGatewayWith(t, "state", fakediscord.Config{Guilds: guilds},
		func(c *Config) { c.restSecret = "sec" }, "GUILD_MESSAGES")
	base := stateBase(t, "state")
	auth := "Bot sec"

	for _, s := range e.srv.Sessions() {
		if s.Intents&1 == 0 {
			t.Fatalf("GUILDS not requested: %s", spec.Names(s.Intents))
		}
	}
	waitFor(t, "cache", func() bool {
		code, _ := stateGet(t, base+"/guilds/41943040", auth)
		return code == 200
	})
	if code, body := stateGet(t, base+"/self", auth); code != 200 || !strings.Contains(body, `"user"`) || !strings.Contains(body, `"application"`) {
		t.Fatalf("self: %d %s", code, body)
	}
	if code, _ := stateGet(t, base+"/self", "Bot "+e.srv.Token()); code != 401 {
		t.Fatalf("bot token accepted: %d", code)
	}
	if code, body := stateGet(t, base+"/guilds/1", auth); code != 404 || !strings.Contains(body, "UNKNOWN_GUILD") {
		t.Fatalf("unknown: %d %s", code, body)
	}

	e.srv.SetChannel(4<<22, map[string]any{"id": "100", "name": "renamed"})
	waitFor(t, "update", func() bool {
		_, body := stateGet(t, base+"/guilds/16777216", auth)
		return strings.Contains(body, "renamed")
	})
	var g cache.Guild
	_, body := stateGet(t, base+"/guilds/16777216", auth)
	if err := json.Unmarshal([]byte(body), &g); err != nil {
		t.Fatal(err)
	}
	if len(g.Channels) != 1 || g.ID != "16777216" {
		t.Fatalf("guild %+v", g)
	}

	// Partitions split the guilds by slot.
	seen := map[string]bool{}
	for p := 0; p < 3; p++ {
		code, body := stateGet(t, base+"/guilds?partitions=3&partition="+string(rune('0'+p)), auth)
		if code != 200 {
			t.Fatalf("partition %d: %d %s", p, code, body)
		}
		for _, line := range strings.Split(strings.TrimSpace(body), "\n") {
			if line == "" {
				continue
			}
			var g cache.Guild
			if err := json.Unmarshal([]byte(line), &g); err != nil {
				t.Fatalf("line %q: %v", line, err)
			}
			var id uint64
			for _, c := range g.ID {
				id = id*10 + uint64(c-'0')
			}
			if int((id>>22)%64)%3 != p || seen[g.ID] {
				t.Fatalf("guild %s in partition %d", g.ID, p)
			}
			seen[g.ID] = true
		}
	}
	if len(seen) != 10 {
		t.Fatalf("listed %d guilds, want 10", len(seen))
	}
	if code, _ := stateGet(t, base+"/guilds?partitions=3&partition=3", auth); code != 400 {
		t.Fatalf("bad partition: %d", code)
	}
}

// With CACHE=off, GUILDS is not forced and the guild endpoints say so.
func TestCacheOff(t *testing.T) {
	e := startGatewayWith(t, "cacheoff", fakediscord.Config{Guilds: []fakediscord.Guild{{ID: 1 << 22}}},
		func(c *Config) { c.restSecret = "sec"; c.NoCache = true }, "GUILD_MESSAGES")
	base := stateBase(t, "cacheoff")
	for _, s := range e.srv.Sessions() {
		if s.Intents&1 != 0 {
			t.Fatalf("GUILDS requested: %s", spec.Names(s.Intents))
		}
	}
	if code, body := stateGet(t, base+"/guilds/4194304", "Bot sec"); code != 404 || !strings.Contains(body, "CACHE_OFF") {
		t.Fatalf("guild: %d %s", code, body)
	}
	if code, body := stateGet(t, base+"/ready", "Bot sec"); code != 404 || !strings.Contains(body, "CACHE_OFF") {
		t.Fatalf("ready: %d %s", code, body)
	}
	waitFor(t, "self", func() bool { code, _ := stateGet(t, base+"/self", "Bot sec"); return code == 200 })
}
