//go:build dgwtest

package main

import (
	"fmt"
	"net/http"
	_ "net/http/pprof" // registers /debug/pprof on the default mux
	"os"
)

// Test builds only: DGW_TEST_PPROF=<address> serves net/http/pprof there,
// for profiling under the load tests.
func init() {
	addr := os.Getenv("DGW_TEST_PPROF")
	if addr == "" {
		return
	}
	go func() {
		if err := http.ListenAndServe(addr, nil); err != nil {
			fmt.Fprintf(os.Stderr, "dgwtest: pprof: %v\n", err)
		}
	}()
}
