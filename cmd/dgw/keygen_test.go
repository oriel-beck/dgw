package main

import (
	"regexp"
	"strings"
	"testing"

	"github.com/oriel-beck/dgw/internal/joinkey"
)

func TestKeygen(t *testing.T) {
	code, out := cli0("", "keygen")
	if code != 0 {
		t.Fatalf("%d %s", code, out)
	}
	key := regexp.MustCompile(`(?m)^  (\S{43})$`).FindStringSubmatch(out)
	hash := regexp.MustCompile(`JOIN_KEY_HASH='([^']+)'`).FindStringSubmatch(out)
	tk := regexp.MustCompile(`TOKEN_KEY='([^']+)'`).FindStringSubmatch(out)
	if key == nil || hash == nil || tk == nil {
		t.Fatalf("output:\n%s", out)
	}
	v, err := joinkey.Parse(hash[1])
	if err != nil || !v.Verify(key[1]) {
		t.Fatalf("the printed hash does not match the key: %v", err)
	}
	if _, err := joinkey.NewBox(tk[1]); err != nil {
		t.Fatal(err)
	}

	own := strings.Repeat("my own join key ", 3)
	code, out = cli0(own+"\n", "keygen", "--own")
	hash = regexp.MustCompile(`JOIN_KEY_HASH='([^']+)'`).FindStringSubmatch(out)
	if code != 0 || hash == nil || strings.Contains(out, own) {
		t.Fatalf("--own: %d %s", code, out)
	}
	if v, err := joinkey.Parse(hash[1]); err != nil || !v.Verify(own) {
		t.Fatalf("--own hash: %v", err)
	}
	if code, out := cli0("too short\n", "keygen", "--own"); code != 1 || !strings.Contains(out, "at least 32 characters") {
		t.Fatalf("short key: %d %s", code, out)
	}
}
