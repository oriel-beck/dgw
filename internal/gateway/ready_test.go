package gateway

import (
	"encoding/json"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/oriel-beck/dgw/test/fakediscord"
)

type readyLine struct {
	T    string          `json:"t"`
	D    json.RawMessage `json:"d"`
	AsOf string          `json:"asOf"`
}

type readyD struct {
	V           int             `json:"v"`
	User        json.RawMessage `json:"user"`
	Application json.RawMessage `json:"application"`
	Shard       []int           `json:"shard"`
	Guilds      []struct {
		ID          string `json:"id"`
		Unavailable bool   `json:"unavailable"`
	} `json:"guilds"`
	SessionID *string `json:"session_id"`
}

// parseReady splits a GET /dgw/v1/ready body into its READY and its
// GUILD_CREATE lines, by guild ID.
func parseReady(t *testing.T, body string) (readyD, map[string]readyLine) {
	t.Helper()
	var ready readyD
	creates := map[string]readyLine{}
	for i, line := range strings.Split(strings.TrimSpace(body), "\n") {
		var l readyLine
		if err := json.Unmarshal([]byte(line), &l); err != nil {
			t.Fatalf("line %d %q: %v", i, line, err)
		}
		switch {
		case i == 0 && l.T != "READY":
			t.Fatalf("the first line is %s, want READY", l.T)
		case i == 0:
			if err := json.Unmarshal(l.D, &ready); err != nil {
				t.Fatal(err)
			}
		case l.T == "GUILD_CREATE":
			var g struct {
				ID string `json:"id"`
			}
			if err := json.Unmarshal(l.D, &g); err != nil || g.ID == "" {
				t.Fatalf("GUILD_CREATE without id: %s", line)
			}
			if _, dup := creates[g.ID]; dup {
				t.Fatalf("guild %s sent twice", g.ID)
			}
			creates[g.ID] = l
		default:
			t.Fatalf("line %d is %s", i, l.T)
		}
	}
	return ready, creates
}

// GET /dgw/v1/ready gives a framework one shard's READY and a GUILD_CREATE
// for each of its guilds, and READY lists exactly those guilds.
func TestReadyEndpoint(t *testing.T) {
	var guilds []fakediscord.Guild
	for i := uint64(1); i <= 10; i++ {
		guilds = append(guilds, fakediscord.Guild{ID: i << 22, Data: map[string]any{"name": "g",
			"channels": []any{map[string]any{"id": "100", "name": "general"}}}})
	}
	startGatewayWith(t, "ready", fakediscord.Config{Guilds: guilds},
		func(c *Config) { c.restSecret = "sec" }, "GUILD_MESSAGES")
	base := stateBase(t, "ready")
	waitFor(t, "cache", func() bool {
		code, _ := stateGet(t, base+"/guilds/41943040", "Bot sec")
		return code == 200
	})

	// Shard p of three holds the guilds with (id>>22) % 3 == p.
	for p := 0; p < 3; p++ {
		code, body := stateGet(t, base+"/ready?shards=3&shard="+strconv.Itoa(p), "Bot sec")
		ready, creates := parseReady(t, mustOK(t, code, body))
		if ready.V != 10 || len(ready.User) == 0 || len(ready.Application) == 0 {
			t.Fatalf("shard %d: READY %+v", p, ready)
		}
		if ready.SessionID != nil {
			t.Fatalf("shard %d: READY carries session_id", p)
		}
		if len(ready.Shard) != 2 || ready.Shard[0] != p || ready.Shard[1] != 3 {
			t.Fatalf("shard %d: READY shard %v", p, ready.Shard)
		}
		var want []string
		for i := uint64(1); i <= 10; i++ {
			if int(i%3) == p {
				want = append(want, strconv.FormatUint(i<<22, 10))
			}
		}
		var listed []string
		for _, g := range ready.Guilds {
			if !g.Unavailable {
				t.Fatalf("shard %d: guild %s listed available", p, g.ID)
			}
			listed = append(listed, g.ID)
		}
		sort.Strings(listed)
		sort.Strings(want)
		if strings.Join(listed, ",") != strings.Join(want, ",") {
			t.Fatalf("shard %d: READY lists %v, want %v", p, listed, want)
		}
		if len(creates) != len(want) {
			t.Fatalf("shard %d: %d GUILD_CREATE lines for %d guilds", p, len(creates), len(want))
		}
		for _, id := range want {
			l, ok := creates[id]
			if !ok {
				t.Fatalf("shard %d: no GUILD_CREATE for %s", p, id)
			}
			if l.AsOf == "" {
				t.Fatalf("guild %s: no asOf", id)
			}
			var d struct {
				Channels []struct {
					Name string `json:"name"`
				} `json:"channels"`
			}
			if err := json.Unmarshal(l.D, &d); err != nil || len(d.Channels) != 1 || d.Channels[0].Name != "general" {
				t.Fatalf("guild %s: channels %s (%v)", id, l.D, err)
			}
		}
	}

	// Without parameters: shard 0 of 1, so every guild.
	code, body := stateGet(t, base+"/ready", "Bot sec")
	if _, creates := parseReady(t, mustOK(t, code, body)); len(creates) != 10 {
		t.Fatalf("one shard: %d guilds, want 10", len(creates))
	}
	for _, q := range []string{"shards=0", "shards=70000", "shards=3&shard=3", "shards=x"} {
		if code, body := stateGet(t, base+"/ready?"+q, "Bot sec"); code != http.StatusBadRequest {
			t.Fatalf("%s: %d %s", q, code, body)
		}
	}
	if code, body := stateGet(t, base+"/ready", "Bot nope"); code != http.StatusUnauthorized {
		t.Fatalf("wrong secret: %d %s", code, body)
	}
}

// mustOK fails the test unless the response was 200, and returns its body.
func mustOK(t *testing.T, code int, body string) string {
	t.Helper()
	if code != http.StatusOK {
		t.Fatalf("status %d: %s", code, body)
	}
	return body
}
