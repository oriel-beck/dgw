package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/spec"
)

// runIntents is "dgw intents status|approve". It works on the state file
// (SQLITE_PATH), so it needs no token; the running dgw picks up an
// approval within a second.
func runIntents(args []string, in io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 || (args[0] != "status" && args[0] != "approve") {
		fmt.Fprint(stderr, usage)
		return 2
	}
	yes := len(args) > 1 && (args[1] == "--yes" || args[1] == "-y")
	path := strings.TrimSpace(os.Getenv("SQLITE_PATH"))
	if path == "" {
		path = "dgw.db"
	}
	if _, err := os.Stat(path); err != nil {
		fmt.Fprintf(stderr, "dgw: no state file at %s (set SQLITE_PATH): %v\n", path, err)
		return 1
	}
	st, err := store.OpenSQLite(path)
	if err != nil {
		fmt.Fprintf(stderr, "dgw: %v\n", err)
		return 1
	}
	defer st.Close()
	ctx := context.Background()

	shards, err := st.LoadShards(ctx)
	if err != nil {
		fmt.Fprintf(stderr, "dgw: %v\n", err)
		return 1
	}
	fmt.Fprintln(stdout, "Shards (as last saved):")
	if len(shards) == 0 {
		fmt.Fprintln(stdout, "  none yet")
	}
	for _, s := range shards {
		fmt.Fprintf(stdout, "  %d/%d  %s\n", s.ShardID, s.ShardCount, names(s.Intents))
	}
	p, err := control.LoadPending(ctx, st)
	if err != nil {
		fmt.Fprintf(stderr, "dgw: %v\n", err)
		return 1
	}
	if p == nil {
		fmt.Fprintln(stdout, "\nNo intent change is waiting for approval.")
		if args[0] == "approve" {
			return 1
		}
		return 0
	}
	fmt.Fprintf(stdout, "\nWaiting for approval since %s (%s):\n", p.Created.Local().Format(time.DateTime), p.Reason)
	fmt.Fprintf(stdout, "  Add:      %s\n", strings.Join(p.Adds, ", "))
	fmt.Fprintf(stdout, "  Intents:  %s\n", strings.Join(p.Names, ", "))
	fmt.Fprintf(stdout, "  Cost:     %d logins (one per shard), %d of %d left today\n", p.Cost, p.Remaining, p.Total)
	fmt.Fprintf(stdout, "  Duration: about %s\n", (time.Duration(p.EstimatedSec) * time.Second).String())
	fmt.Fprintln(stdout, "  Each shard opens a session with the new intents and hands over without a gap.")
	if args[0] == "status" {
		return 0
	}
	if !yes {
		fmt.Fprint(stdout, "\nApprove? [y/N] ")
		line, _ := bufio.NewReader(in).ReadString('\n')
		if a := strings.ToLower(strings.TrimSpace(line)); a != "y" && a != "yes" {
			fmt.Fprintln(stdout, "Not approved.")
			return 1
		}
	}
	if err := control.Approve(ctx, st, p.Intents, time.Now()); err != nil {
		fmt.Fprintf(stderr, "dgw: %v\n", err)
		return 1
	}
	fmt.Fprintln(stdout, "Approved. dgw starts the change within a second.")
	return 0
}

func names(mask uint64) string {
	n := spec.Names(mask)
	if unknown := mask &^ spec.Known(); unknown != 0 {
		n = append(n, fmt.Sprint(unknown))
	}
	if len(n) == 0 {
		return "(none)"
	}
	return strings.Join(n, ", ")
}
