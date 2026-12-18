package main

import (
	"bufio"
	"fmt"
	"io"
	"strings"

	"github.com/oriel-beck/dgw/internal/joinkey"
)

// runKeygen makes a join key and prints it once with its hash, plus a new
// TOKEN_KEY. With --own it hashes a key read from stdin instead (at least
// joinkey.MinKeyLength characters).
func runKeygen(args []string, in io.Reader, stdout, stderr io.Writer) int {
	own := false
	for _, a := range args {
		switch a {
		case "--own":
			own = true
		default:
			fmt.Fprint(stderr, usage)
			return 2
		}
	}
	var key string
	if own {
		fmt.Fprintln(stderr, "Type the join key and press Enter:")
		line, err := bufio.NewReader(in).ReadString('\n')
		if err != nil && line == "" {
			fmt.Fprintln(stderr, "dgw: no key read")
			return 1
		}
		key = strings.TrimRight(line, "\r\n")
	} else {
		var err error
		if key, err = joinkey.Generate(); err != nil {
			fmt.Fprintf(stderr, "dgw: %v\n", err)
			return 1
		}
	}
	hash, err := joinkey.Hash(key)
	if err != nil {
		fmt.Fprintf(stderr, "dgw: %v\n", err)
		return 1
	}
	tokenKey, err := joinkey.NewTokenKey()
	if err != nil {
		fmt.Fprintf(stderr, "dgw: %v\n", err)
		return 1
	}
	if !own {
		fmt.Fprintf(stdout, "Join key (shown once; give it to the bots' operators, keep it out of dgw's settings):\n\n  %s\n\n", key)
	}
	fmt.Fprintf(stdout, "Put these in dgw's settings (quote them: the hash holds $ signs):\n\n")
	fmt.Fprintf(stdout, "JOIN_KEY_HASH='%s'\n", hash)
	fmt.Fprintf(stdout, "TOKEN_KEY='%s'\n\n", tokenKey)
	fmt.Fprintln(stdout, "TOKEN_KEY encrypts the saved bot tokens: keep a copy, they cannot be read without it.")
	fmt.Fprintln(stdout, "To change the join key, add the new hash before the old one: JOIN_KEY_HASH='<new>,<old>'.")
	return 0
}
