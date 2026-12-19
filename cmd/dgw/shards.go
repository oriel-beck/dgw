package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/oriel-beck/dgw/internal/gateway"
)

// runShards is "dgw shards status|double". Like "dgw intents" it works on
// the saved state. The running dgw doubles the shard count by itself
// (RESHARD_AT); "double" asks it to now, as a bot's reshard request does.
// It starts at the next check (within a minute).
func runShards(args []string, in io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 || (args[0] != "status" && args[0] != "double") {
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

	var info gateway.ShardInfo
	raw, ok, err := st.LoadValue(ctx, gateway.KeyShardInfo)
	if err != nil {
		fmt.Fprintf(stderr, "dgw: %v\n", err)
		return 1
	}
	if !ok || json.Unmarshal(raw, &info) != nil || info.Count == 0 {
		fmt.Fprintln(stdout, "dgw has not reported its shards yet; start it and try again in a minute.")
		return 1
	}
	fmt.Fprintf(stdout, "Shards: %d (reported %s ago)\n", info.Count, time.Since(info.Updated).Round(time.Second))
	keys := make([]string, 0, len(info.Guilds))
	for k := range info.Guilds {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return shardID(keys[i]) < shardID(keys[j]) })
	busiest, most := "", 0
	for _, k := range keys {
		n := info.Guilds[k]
		fmt.Fprintf(stdout, "  %-7s %d servers\n", k, n)
		if n > most {
			busiest, most = k, n
		}
	}
	then := "dgw doubles the shard count"
	if !info.Auto {
		then = "dgw only warns (AUTO_RESHARD=false)"
	}
	fmt.Fprintf(stdout, "Busiest: %s with %d servers. Above %d (RESHARD_AT), %s. Discord allows 2,500.\n",
		busiest, most, info.Warn, then)
	switch {
	case info.Stopped != "":
		fmt.Fprintf(stdout, "Doubling stopped: %s\n", info.Stopped)
	case info.Doubling:
		fmt.Fprintf(stdout, "Doubling from %d to %d shards now.\n", info.Count, 2*info.Count)
	}
	if info.Disabled != "" {
		fmt.Fprintf(stdout, "Doubling is off: %s\n", info.Disabled)
	}
	var req gateway.DoubleRequest
	if raw, ok, _ := st.LoadValue(ctx, gateway.KeyDoubleRequest); ok && json.Unmarshal(raw, &req) == nil && req.From == info.Count && !info.Doubling {
		by := "an operator"
		if req.By == "bot" {
			by = "the bot"
		}
		fmt.Fprintf(stdout, "Doubling to %d shards was requested by %s at %s; dgw starts it at its next check.\n",
			2*req.From, by, req.Requested.Local().Format(time.DateTime))
	}
	if args[0] == "status" {
		return 0
	}

	switch {
	case info.Disabled != "":
		return 1
	case info.Stopped != "":
		fmt.Fprintln(stdout, "Restart dgw before asking again.")
		return 1
	case info.Doubling:
		return 0
	}
	cost := 2 * info.Count
	fmt.Fprintf(stdout, "\nDouble from %d to %d shards:\n", info.Count, cost)
	fmt.Fprintf(stdout, "  Cost:     %d logins (two per shard)", cost)
	maxConcurrency := 1
	var budget struct {
		Total          int `json:"total"`
		Remaining      int `json:"remaining"`
		MaxConcurrency int `json:"maxConcurrency"`
	}
	if raw, ok, _ := st.LoadValue(ctx, "login_budget"); ok && json.Unmarshal(raw, &budget) == nil && budget.Total > 0 {
		fmt.Fprintf(stdout, ", %d of %d left at the last login", budget.Remaining, budget.Total)
		maxConcurrency = max(budget.MaxConcurrency, 1)
	}
	fmt.Fprintln(stdout)
	rounds := (cost + maxConcurrency - 1) / maxConcurrency
	fmt.Fprintf(stdout, "  Duration: about %s, plus each new shard's GUILD_CREATE burst\n", time.Duration(rounds)*5*time.Second)
	fmt.Fprintf(stdout, "  Each shard p hands its servers to shards p and p+%d without a gap; queues do not change.\n", info.Count)
	if !yes {
		fmt.Fprint(stdout, "\nDouble? [y/N] ")
		line, _ := bufio.NewReader(in).ReadString('\n')
		if a := strings.ToLower(strings.TrimSpace(line)); a != "y" && a != "yes" {
			fmt.Fprintln(stdout, "Not doubled.")
			return 1
		}
	}
	if _, err := gateway.RequestDouble(ctx, st, "operator"); err != nil {
		var refused *gateway.ReshardRefusedError
		if errors.As(err, &refused) {
			fmt.Fprintln(stdout, refused.Reason)
		} else {
			fmt.Fprintf(stderr, "dgw: %v\n", err)
		}
		return 1
	}
	fmt.Fprintln(stdout, "Requested. dgw starts the doubling within a minute; follow it with 'dgw shards status'.")
	return 0
}

// shardID reads the ID from "id/count".
func shardID(k string) int {
	id, _ := strconv.Atoi(strings.SplitN(k, "/", 2)[0])
	return id
}
