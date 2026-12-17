//go:build dgwtest

package main

import (
	"fmt"
	"os"
	"syscall"

	"github.com/oriel-beck/dgw/internal/gateway"
	"github.com/oriel-beck/dgw/internal/shard"
)

// Test builds only: DGW_TEST_CRASH_AT=<handover step> kills the process
// with SIGKILL when a shard reaches that step, to test crash recovery.
func init() {
	step := os.Getenv("DGW_TEST_CRASH_AT")
	if step == "" {
		return
	}
	testHooks = append(testHooks, func(c *gateway.Config) {
		c.Shard = func(sc *shard.Config) {
			sc.OnHandover = func(s shard.HandoverStep) {
				if string(s) == step {
					fmt.Fprintf(os.Stderr, "dgwtest: crashing at handover step %s\n", s)
					_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
					select {} // never continue past the step
				}
			}
		}
	})
}
