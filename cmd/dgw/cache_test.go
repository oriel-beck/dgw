package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/internal/testutil"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

// freeAddr returns a loopback address with a free port.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

type cachedGuild struct {
	Guild    struct{ Data struct{ Name string } } `json:"guild"`
	Channels []struct {
		Data struct{ ID, Name string }
	} `json:"channels"`
	Roles []struct {
		Data struct{ ID, Name string }
	} `json:"roles"`
}

// cacheMismatch compares dgw's cached guild with the fake server's.
func cacheMismatch(srv *fakediscord.Server, base, secret string, g uint64) string {
	req, _ := http.NewRequest("GET", fmt.Sprintf("%s/dgw/v1/guilds/%d", base, g), nil)
	req.Header.Set("Authorization", "Bot "+secret)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err.Error()
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	var cg cachedGuild
	if resp.StatusCode != 200 || json.Unmarshal(body, &cg) != nil {
		return fmt.Sprintf("guild %d: %d %s", g, resp.StatusCode, body)
	}
	want, _ := srv.Guild(g)
	got := map[string]string{"guild": cg.Guild.Data.Name}
	exp := map[string]string{"guild": fmt.Sprint(want.Guild["name"])}
	for _, c := range cg.Channels {
		got["c"+c.Data.ID] = c.Data.Name
	}
	for _, r := range cg.Roles {
		got["r"+r.Data.ID] = r.Data.Name
	}
	for id, c := range want.Channels {
		exp["c"+id] = fmt.Sprint(c["name"])
	}
	for id, r := range want.Roles {
		exp["r"+id] = fmt.Sprint(r["name"])
	}
	if !maps.Equal(got, exp) {
		return fmt.Sprintf("guild %d: %v, want %v", g, got, exp)
	}
	return ""
}

// kill -9 while guilds change, twice: each restart resumes (no
// GUILD_CREATE burst) and the cache still ends equal to the server's. The
// cache is saved before the resume point it covers, so nothing between
// the two is lost. Both with CACHE=memory (saved to SQLite) and
// CACHE=redis (saved to Valkey, nothing in SQLite).
func TestCacheSurvivesKill9(t *testing.T) {
	t.Run("memory", func(t *testing.T) { testCacheSurvivesKill9(t, "cachekill") })
	t.Run("redis", func(t *testing.T) {
		testCacheSurvivesKill9(t, "cachekillr", "CACHE=redis", "REDIS_URL="+testutil.RedisURL(t))
	})
}

func testCacheSurvivesKill9(t *testing.T, ns string, env ...string) {
	var guilds []uint64
	var fg []fakediscord.Guild
	for i := uint64(1); i <= 4; i++ {
		guilds = append(guilds, i<<22)
		fg = append(fg, fakediscord.Guild{ID: i << 22})
	}
	h := newHarnessWith(t, ns, fakediscord.Config{Guilds: fg})
	addr := freeAddr(t)
	h.env = append(h.env, "REST_LISTEN="+addr)
	h.env = append(h.env, env...)
	base := "http://" + addr
	cmd := h.start()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	changes := 0
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			g := guilds[i%len(guilds)]
			k := strconv.FormatUint(g+100+uint64(i%9), 10)
			switch i % 4 {
			case 0, 1:
				h.srv.SetChannel(g, map[string]any{"id": k, "name": fmt.Sprint("c", i)})
			case 2:
				h.srv.DeleteChannel(g, strconv.FormatUint(g+100+uint64((i+4)%9), 10))
			case 3:
				h.srv.SetRole(g, map[string]any{"id": k, "name": fmt.Sprint("r", i)})
			}
			changes++
			time.Sleep(2 * time.Millisecond)
		}
	}()
	for range 2 {
		time.Sleep(700 * time.Millisecond)
		_ = h.stop(cmd, syscall.SIGKILL)
		cmd = h.start() // fails unless it resumed
	}
	time.Sleep(300 * time.Millisecond)
	close(stop)
	wg.Wait()

	var msg string
	h.waitFor("the cache to match the server", func() bool {
		for _, g := range guilds {
			if msg = cacheMismatch(h.srv, base, h.reg.RestSecret, g); msg != "" {
				return false
			}
		}
		return true
	})
	if st := h.srv.Stats(); st.Identifies != 1 || st.Resumes != 2 {
		t.Fatalf("identifies %d, resumes %d", st.Identifies, st.Resumes)
	}
	t.Logf("%d changes, two kill -9 restarts, cache equal to the server", changes)
	_ = h.stop(cmd, syscall.SIGTERM)
	if len(env) > 0 {
		st := h.openStore()
		rows, err := st.App(appID).LoadCache(context.Background())
		if err != nil || len(rows) != 0 {
			t.Fatalf("CACHE=redis left %d cache rows in SQLite (%v)", len(rows), err)
		}
	}
}

// openStore opens the instance's SQLite file (dgw must be stopped).
func (h *harness) openStore() store.Store {
	h.t.Helper()
	var path string
	for _, kv := range h.env {
		if v, ok := strings.CutPrefix(kv, "SQLITE_PATH="); ok {
			path = v
		}
	}
	st, err := store.OpenSQLite(path)
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { st.Close() })
	return st
}
