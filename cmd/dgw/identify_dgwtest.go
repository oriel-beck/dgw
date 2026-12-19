//go:build dgwtest

package main

import (
	"fmt"
	"os"
	"time"

	"github.com/oriel-beck/dgw/internal/gateway"
)

// Test builds only: DGW_TEST_IDENTIFY_INTERVAL=<duration> replaces the 5s
// between logins per bucket, so load tests start thousands of shards on
// the fake server quickly.
func init() {
	v := os.Getenv("DGW_TEST_IDENTIFY_INTERVAL")
	if v == "" {
		return
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		fmt.Fprintf(os.Stderr, "dgwtest: bad DGW_TEST_IDENTIFY_INTERVAL %q\n", v)
		os.Exit(2)
	}
	testHooks = append(testHooks, func(c *gateway.Config) { c.IdentifyInterval = d })
}
