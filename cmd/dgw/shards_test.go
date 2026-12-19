package main

import (
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/gateway"
	"github.com/oriel-beck/dgw/internal/store"
)

func TestShardsCommand(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dgw.db")
	t.Setenv("SQLITE_PATH", path)
	root, err := store.OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	ctx := context.Background()
	st := root.App(1000)
	_ = st.SaveShards(ctx, []store.ShardState{{ShardID: 0, ShardCount: 2, SessionID: "s"}})
	if code, out := cli0("", "shards", "status"); code != 1 || !strings.Contains(out, "not reported") {
		t.Fatalf("no info: %d %s", code, out)
	}
	save := func(key string, v any) {
		b, _ := json.Marshal(v)
		if err := st.SaveValue(ctx, key, b); err != nil {
			t.Fatal(err)
		}
	}
	info := gateway.ShardInfo{Count: 2, Guilds: map[string]int{"0/2": 1900, "1/2": 1700}, Warn: 1800, Updated: time.Now()}
	save(gateway.KeyShardInfo, info)
	save("login_budget", map[string]int{"total": 1000, "remaining": 990, "maxConcurrency": 1})
	code, out := cli0("", "shards", "status")
	if code != 0 || !strings.Contains(out, "Shards: 2") || !strings.Contains(out, "0/2     1900 servers") ||
		!strings.Contains(out, "Busiest: 0/2 with 1900 servers") || !strings.Contains(out, "only warns (AUTO_RESHARD=false)") {
		t.Fatalf("status: %d %s", code, out)
	}
	info.Auto, info.Doubling = true, true
	save(gateway.KeyShardInfo, info)
	if code, out := cli0("", "shards", "status"); code != 0 || !strings.Contains(out, "Above 1800 (RESHARD_AT), dgw doubles") ||
		!strings.Contains(out, "Doubling from 2 to 4 shards now") {
		t.Fatalf("status while doubling: %d %s", code, out)
	}
	// SHARDS set: doubling is off.
	info.Disabled = "SHARDS is set"
	save(gateway.KeyShardInfo, info)
	if code, out := cli0("", "shards", "status"); code != 0 || !strings.Contains(out, "Doubling is off: SHARDS is set") {
		t.Fatalf("disabled: %d %s", code, out)
	}
	// The command is gone.
	if code, _ := cli0("", "shards", "double"); code != 2 {
		t.Fatalf("shards double: exit %d, want 2 (usage)", code)
	}
}
