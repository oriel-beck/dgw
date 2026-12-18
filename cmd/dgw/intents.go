package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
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
	st, appID, yes, done, code := openBot(args[1:], stderr)
	if done == nil {
		return code
	}
	defer done()
	ctx := context.Background()
	fmt.Fprintf(stdout, "Application %d\n", appID)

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

// openBot parses [--yes] [--app ID], opens the state file (SQLITE_PATH)
// and picks the bot. If done is nil, the command exits with code.
func openBot(args []string, stderr io.Writer) (st store.Store, appID uint64, yes bool, done func(), code int) {
	appArg := ""
	for i := 0; i < len(args); i++ {
		switch {
		case args[i] == "--yes" || args[i] == "-y":
			yes = true
		case args[i] == "--app" && i+1 < len(args):
			i++
			appArg = args[i]
		default:
			fmt.Fprint(stderr, usage)
			return nil, 0, false, nil, 2
		}
	}
	path := strings.TrimSpace(os.Getenv("SQLITE_PATH"))
	if path == "" {
		path = "dgw.db"
	}
	if _, err := os.Stat(path); err != nil {
		fmt.Fprintf(stderr, "dgw: no state file at %s (set SQLITE_PATH): %v\n", path, err)
		return nil, 0, false, nil, 1
	}
	root, err := store.OpenSQLite(path)
	if err != nil {
		fmt.Fprintf(stderr, "dgw: %v\n", err)
		return nil, 0, false, nil, 1
	}
	appID, err = pickApp(context.Background(), root, appArg)
	if err != nil {
		root.Close()
		fmt.Fprintf(stderr, "dgw: %v\n", err)
		return nil, 0, false, nil, 1
	}
	return root.App(appID), appID, yes, func() { root.Close() }, 0
}

// pickApp returns the application to act on: --app, or the only one with
// saved state.
func pickApp(ctx context.Context, st store.Store, arg string) (uint64, error) {
	if arg != "" {
		id, err := strconv.ParseUint(arg, 10, 64)
		if err != nil || id == 0 {
			return 0, fmt.Errorf("--app %q: want an application ID", arg)
		}
		return id, nil
	}
	apps, err := st.Apps(ctx)
	if err != nil {
		return 0, err
	}
	switch len(apps) {
	case 0:
		return 0, errors.New("no bot has run with this state file yet")
	case 1:
		return apps[0], nil
	}
	ids := make([]string, len(apps))
	for i, a := range apps {
		ids[i] = strconv.FormatUint(a, 10)
	}
	return 0, fmt.Errorf("several bots in this state file (%s): pass --app <application ID>", strings.Join(ids, ", "))
}
