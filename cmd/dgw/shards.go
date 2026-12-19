package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/oriel-beck/dgw/internal/gateway"
)

// runShards is "dgw shards status". Like "dgw intents" it reads the saved
// state; the running dgw doubles the shard count by itself (RESHARD_AT).
func runShards(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] != "status" {
		fmt.Fprint(stderr, usage)
		return 2
	}
	st, appID, _, done, code := openBot(args[1:], stderr)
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
	return 0
}

// shardID reads the ID from "id/count".
func shardID(k string) int {
	id, _ := strconv.Atoi(strings.SplitN(k, "/", 2)[0])
	return id
}
