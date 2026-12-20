package e2e

import (
	"encoding/json"
	"fmt"
	"maps"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/cache"
	"github.com/oriel-beck/dgw/internal/gateway"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

// guildView is a guild reduced to names.
type guildView struct {
	Name     string            `json:"name"`
	Channels map[string]string `json:"channels"`
	Roles    map[string]string `json:"roles"`
	Threads  map[string]string `json:"threads"`
}

func viewOf(g fakediscord.GuildState) guildView {
	names := func(m map[string]map[string]any) map[string]string {
		out := map[string]string{}
		for id, o := range m {
			out[id], _ = o["name"].(string)
		}
		return out
	}
	name, _ := g.Guild["name"].(string)
	return guildView{Name: name, Channels: names(g.Channels), Roles: names(g.Roles), Threads: names(g.Threads)}
}

// servedView is a guild as GET /dgw/v1/guilds serves it, reduced to names.
func servedView(g cache.Guild) guildView {
	type named struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	}
	names := func(es []cache.Entry) map[string]string {
		out := map[string]string{}
		for _, e := range es {
			var o named
			_ = json.Unmarshal(e.Data, &o)
			out[o.ID] = o.Name
		}
		return out
	}
	var base named
	_ = json.Unmarshal(g.Guild.Data, &base)
	return guildView{Name: base.Name, Channels: names(g.Channels), Roles: names(g.Roles), Threads: names(g.Threads)}
}

func sameView(a, b guildView) bool {
	return a.Name == b.Name && maps.Equal(a.Channels, b.Channels) && maps.Equal(a.Roles, b.Roles) && maps.Equal(a.Threads, b.Threads)
}

// churn changes channels, roles, threads and guild names until stop is
// closed, one change at a time (the fake's state and its events stay in
// the same order). IDs are unique across guilds, as on Discord.
func churn(srv *fakediscord.Server, guilds []uint64, stop <-chan struct{}, changes *int) {
	rng := rand.New(rand.NewPCG(1, 2))
	for {
		select {
		case <-stop:
			return
		default:
		}
		g := guilds[rng.IntN(len(guilds))]
		// Channels g+1000.., roles g+2000.., threads g+3000.. (numeric, like
		// snowflakes).
		base := g + 1000
		n := uint64(rng.IntN(20))
		id := strconv.FormatUint(base+n, 10)
		roleID, threadID := strconv.FormatUint(g+2000+n, 10), strconv.FormatUint(g+3000+n, 10)
		name := fmt.Sprintf("n%d", rng.IntN(1_000_000))
		switch rng.IntN(9) {
		case 0, 1, 2:
			srv.SetChannel(g, map[string]any{"id": id, "name": name, "type": 0})
		case 3:
			if id != strconv.FormatUint(base, 10) { // the threads' parent stays
				srv.DeleteChannel(g, id)
			}
		case 4:
			srv.SetRole(g, map[string]any{"id": roleID, "name": name})
		case 5:
			srv.DeleteRole(g, roleID)
		case 6:
			srv.SetThread(g, map[string]any{"id": threadID, "name": name, "parent_id": strconv.FormatUint(base, 10), "type": 11})
		case 7:
			srv.DeleteThread(g, threadID)
		case 8:
			srv.UpdateGuild(g, map[string]any{"name": name})
		}
		*changes++
		time.Sleep(time.Millisecond)
	}
}

// The milestone 9 check, on the server side: while channels, roles,
// threads and names change, the guild state dgw serves per partition (what
// a late-joining instance fetches) ends equal to the fake server's.
func TestServedStateFollowsChurn(t *testing.T) {
	var guilds []uint64
	var fg []fakediscord.Guild
	for i := uint64(1); i <= 12; i++ {
		g := i << 22
		guilds = append(guilds, g)
		parent := strconv.FormatUint(g+1000, 10)
		fg = append(fg, fakediscord.Guild{ID: g, Data: map[string]any{
			"channels": []any{map[string]any{"id": parent, "name": "general", "type": 0}},
			"threads":  []any{map[string]any{"id": strconv.FormatUint(g+3000, 10), "name": "first", "parent_id": parent, "type": 11}},
		}})
	}
	e := startDGWWith(t, fakediscord.Config{Guilds: fg}, "GUILD_MESSAGES")
	auth := "Bot " + e.reg.RestSecret
	base := strings.TrimSuffix(e.reg.RestURL, "/api/v10") + gateway.StatePrefix

	stop := make(chan struct{})
	var wg sync.WaitGroup
	changes := 0
	wg.Add(1)
	go func() { defer wg.Done(); churn(e.srv, guilds, stop, &changes) }()
	time.Sleep(3 * time.Second)
	close(stop)
	wg.Wait()
	t.Logf("%d changes", changes)

	want := map[string]guildView{}
	for _, g := range guilds {
		st, _ := e.srv.Guild(g)
		want[strconv.FormatUint(g, 10)] = viewOf(st)
	}
	check := func() string {
		got := map[string]guildView{}
		for p := range 2 {
			code, body := getAuthed(fmt.Sprintf("%s/guilds?partition=%d&partitions=2", base, p), auth)
			if code != 200 {
				return fmt.Sprintf("partition %d: %d %s", p, code, body)
			}
			for line := range strings.SplitSeq(strings.TrimSpace(body), "\n") {
				if line == "" {
					continue
				}
				var g cache.Guild
				if err := json.Unmarshal([]byte(line), &g); err != nil {
					t.Fatalf("line %q: %v", line, err)
				}
				gid, _ := strconv.ParseUint(g.ID, 10, 64)
				if broker.Slot(gid)%2 != p {
					return fmt.Sprintf("guild %s served in partition %d", g.ID, p)
				}
				got[g.ID] = servedView(g)
			}
		}
		for id, w := range want {
			g, ok := got[id]
			if !ok {
				return "dgw does not serve guild " + id
			}
			if !sameView(g, w) {
				return fmt.Sprintf("guild %s: %+v, want %+v", id, g, w)
			}
		}
		return ""
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		msg := check()
		if msg == "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		time.Sleep(200 * time.Millisecond)
	}
}
