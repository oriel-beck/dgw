package main

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/store"
)

func TestIntentsCommand(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dgw.db")
	t.Setenv("SQLITE_PATH", path)
	root, err := store.OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	ctx := context.Background()
	if code, out := cli0("", "intents", "status"); code != 1 || !strings.Contains(out, "no bot has run") {
		t.Fatalf("empty file: %d %s", code, out)
	}
	st := root.App(1000)
	_ = st.SaveShards(ctx, []store.ShardState{{ShardID: 0, ShardCount: 1, SessionID: "s", Intents: 1}})

	cli := cli0
	if code, out := cli("", "intents", "status"); code != 0 || !strings.Contains(out, "0/1  GUILDS") ||
		!strings.Contains(out, "No intent change") {
		t.Fatalf("%d %s", code, out)
	}
	if code, _ := cli("", "intents", "approve"); code != 1 {
		t.Fatal("approved nothing")
	}

	p := control.Pending{Intents: 1 | 1<<9, Names: []string{"GUILDS", "GUILD_MESSAGES"}, Adds: []string{"GUILD_MESSAGES"},
		Shards: []int{0}, Cost: 60, EstimatedSec: 300, Total: 1000, Remaining: 900,
		Reason: "costs 60 logins", Created: time.Now()}
	b, _ := json.Marshal(p)
	_ = st.SaveValue(ctx, "intents.pending", b)
	code, out := cli("n\n", "intents", "approve")
	if code != 1 || !strings.Contains(out, "Add:      GUILD_MESSAGES") || !strings.Contains(out, "60 logins") ||
		!strings.Contains(out, "5m0s") || !strings.Contains(out, "Not approved") {
		t.Fatalf("%d %s", code, out)
	}
	if _, ok, _ := st.LoadValue(ctx, "intents.approval"); ok {
		t.Fatal("saved an approval after no")
	}
	if code, out := cli("y\n", "intents", "approve"); code != 0 || !strings.Contains(out, "Approved") {
		t.Fatalf("%d %s", code, out)
	}
	raw, ok, _ := st.LoadValue(ctx, "intents.approval")
	var a control.Approval
	_ = json.Unmarshal(raw, &a)
	if !ok || a.Intents != p.Intents || a.Approved.Before(p.Created) {
		t.Fatalf("approval %s", raw)
	}

	// With two bots in the file, --app picks one.
	_ = root.App(2000).SaveShards(ctx, []store.ShardState{{ShardID: 0, ShardCount: 1, SessionID: "t", Intents: 1 << 9}})
	if code, out := cli("", "intents", "status"); code != 1 || !strings.Contains(out, "1000, 2000") {
		t.Fatalf("two bots: %d %s", code, out)
	}
	if code, out := cli("", "intents", "status", "--app", "2000"); code != 0 || !strings.Contains(out, "0/1  GUILD_MESSAGES") {
		t.Fatalf("--app: %d %s", code, out)
	}
}

func cli0(input string, args ...string) (int, string) {
	stdin = strings.NewReader(input)
	var out, errOut bytes.Buffer
	code := run(args, &out, &errOut)
	return code, out.String() + errOut.String()
}
