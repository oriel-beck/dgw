// Package load measures dgw under generated Discord traffic. Its tests
// need the load build tag and Docker:
//
//	go test -tags load -run TestLoad -v ./test/load -args -load.shards 200 -load.rate 20000
//
// See load_test.go for the flags and docs/sizing.md for results.
package load
