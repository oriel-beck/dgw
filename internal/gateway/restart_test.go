package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/cache"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/internal/testutil"
	"github.com/oriel-beck/dgw/spec"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

// names reduces objects to id -> name.
func objectNames[T any](objs []T, get func(T) json.RawMessage) map[string]string {
	out := map[string]string{}
	for _, o := range objs {
		var d struct{ ID, Name string }
		_ = json.Unmarshal(get(o), &d)
		out[d.ID] = d.Name
	}
	return out
}

// sameAsFake compares dgw's cached guild with the fake server's.
func sameAsFake(srv *fakediscord.Server, g cache.Guild) string {
	id, _ := strconv.ParseUint(g.ID, 10, 64)
	want, ok := srv.Guild(id)
	if !ok {
		return "guild " + g.ID + " is not on the server"
	}
	fake := func(m map[string]map[string]any) map[string]string {
		out := map[string]string{}
		for k, v := range m {
			out[k], _ = v["name"].(string)
		}
		return out
	}
	entry := func(e cache.Entry) json.RawMessage { return e.Data }
	var base struct{ Name string }
	_ = json.Unmarshal(g.Guild.Data, &base)
	switch {
	case base.Name != want.Guild["name"]:
		return fmt.Sprintf("guild %s name %q, want %q", g.ID, base.Name, want.Guild["name"])
	case !maps.Equal(objectNames(g.Channels, entry), fake(want.Channels)):
		return fmt.Sprintf("guild %s channels %v, want %v", g.ID, objectNames(g.Channels, entry), fake(want.Channels))
	case !maps.Equal(objectNames(g.Roles, entry), fake(want.Roles)):
		return fmt.Sprintf("guild %s roles %v, want %v", g.ID, objectNames(g.Roles, entry), fake(want.Roles))
	case !maps.Equal(objectNames(g.Threads, entry), fake(want.Threads)):
		return fmt.Sprintf("guild %s threads %v, want %v", g.ID, objectNames(g.Threads, entry), fake(want.Threads))
	}
	return ""
}

// change makes n changes to channels, roles, threads and guild names.
func change(srv *fakediscord.Server, guilds []uint64, round, n int) {
	for i := range n {
		g := guilds[i%len(guilds)]
		k := uint64(round*n + i)
		name := fmt.Sprintf("r%d-%d", round, i)
		switch i % 6 {
		case 0:
			srv.SetChannel(g, map[string]any{"id": strconv.FormatUint(g+100+k%7, 10), "name": name})
		case 1:
			srv.DeleteChannel(g, strconv.FormatUint(g+100+(k+3)%7, 10))
		case 2:
			srv.SetRole(g, map[string]any{"id": strconv.FormatUint(g+200+k%5, 10), "name": name})
		case 3:
			srv.DeleteRole(g, strconv.FormatUint(g+200+(k+2)%5, 10))
		case 4:
			srv.SetThread(g, map[string]any{"id": strconv.FormatUint(g+300+k%4, 10), "name": name,
				"parent_id": strconv.FormatUint(g+1, 10)})
		case 5:
			srv.UpdateGuild(g, map[string]any{"name": name})
		}
	}
}

// A restart that resumes gets no GUILD_CREATE burst: the cache saved in
// SQLite, plus the events replayed by the resume (here: changes made while
// dgw was down), must still match the server.
func TestCacheSurvivesResume(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	var guilds []uint64
	var fg []fakediscord.Guild
	for i := uint64(1); i <= 6; i++ {
		g := i << 22
		guilds = append(guilds, g)
		fg = append(fg, fakediscord.Guild{ID: g, Data: map[string]any{"name": "start",
			"channels": []any{map[string]any{"id": strconv.FormatUint(g+1, 10), "name": "parent"}}}})
	}
	srv := fakediscord.New(fakediscord.Config{HeartbeatInterval: 200 * time.Millisecond, Guilds: fg})
	defer srv.Close()
	path := filepath.Join(t.TempDir(), "dgw.db")
	mask, _ := spec.ParseNames([]string{"GUILD_MESSAGES"})

	run := func() (stop func()) {
		st, err := store.OpenSQLite(path)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- Run(ctx, Config{
				Token: srv.Token(), APIURL: srv.URL() + "/api/v10", AMQPURL: rabbit.URL, Namespace: "resume",
				Intents: mask, IdentifyInterval: 10 * time.Millisecond, Logger: logger(), Store: st,
				RESTSecret: "sec", Session: func(c *session.Config) { c.MinBackoff = 20 * time.Millisecond },
			})
		}()
		return func() {
			cancel()
			if err := <-done; err != nil {
				t.Errorf("run: %v", err)
			}
			st.Close()
		}
	}
	connected := func() bool {
		for _, s := range srv.Sessions() {
			if s.Connected {
				return true
			}
		}
		return false
	}
	check := func(what string) {
		t.Helper()
		base := stateBase(t, "resume")
		var msg string
		waitFor(t, what, func() bool {
			msg = ""
			for _, g := range guilds {
				code, body := stateGet(t, base+"/guilds/"+strconv.FormatUint(g, 10), "Bot sec")
				var cg cache.Guild
				if code != 200 || json.Unmarshal([]byte(body), &cg) != nil {
					msg = fmt.Sprintf("guild %d: %d %s", g, code, body)
					return false
				}
				if msg = sameAsFake(srv, cg); msg != "" {
					return false
				}
			}
			return true
		})
		if msg != "" {
			t.Fatal(msg)
		}
	}

	stop := run()
	waitFor(t, "the session", connected)
	change(srv, guilds, 1, 60)
	check("the cache before the restart")
	stop()

	// While dgw is down: Discord keeps the session's events for the resume.
	change(srv, guilds, 2, 60)
	before := srv.Stats()
	stop = run()
	defer stop()
	waitFor(t, "the resume", func() bool { return srv.Stats().Resumes > before.Resumes && connected() })
	if after := srv.Stats(); after.Identifies != before.Identifies {
		t.Fatalf("logged in again (%d identifies) instead of resuming", after.Identifies-before.Identifies)
	}
	check("the cache after the resume")
	// And it keeps following.
	change(srv, guilds, 3, 30)
	check("the cache after more changes")
}
