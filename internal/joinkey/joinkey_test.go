package joinkey

import (
	"bytes"
	"strings"
	"testing"

	"golang.org/x/crypto/argon2"
)

func TestHashAndVerify(t *testing.T) {
	key, err := Generate()
	if err != nil || len(key) != 43 {
		t.Fatalf("key %q %v", key, err)
	}
	h, err := Hash(key)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(h, "$argon2id$v=19$m=65536,t=3,p=4$") || strings.Contains(h, key) {
		t.Fatalf("hash %s", h)
	}
	other, _ := Generate()
	oh, _ := Hash(other)
	v, err := Parse(" " + oh + " ," + h)
	if err != nil || v.Len() != 2 {
		t.Fatal(err)
	}
	if !v.Verify(key) || !v.Verify(other) {
		t.Fatal("a listed key was refused")
	}
	if v.Verify(key[:42] + "x") {
		t.Fatal("a wrong key was accepted")
	}
}

// A key that matched is remembered; other keys still fail.
func TestVerifyRemembersTheKey(t *testing.T) {
	key, _ := Generate()
	other, _ := Generate()
	h, err := Hash(key)
	if err != nil {
		t.Fatal(err)
	}
	v, err := Parse(h)
	if err != nil {
		t.Fatal(err)
	}
	if v.Verify(other) || v.known.Load() != nil {
		t.Fatal("a wrong key matched or was remembered")
	}
	if !v.Verify(key) || v.known.Load() == nil {
		t.Fatal("the key did not match or was not remembered")
	}
	v.hashes = nil // from here only the remembered key can match
	if !v.Verify(key) || v.Verify(other) {
		t.Fatal("wrong answer from the remembered key")
	}
}

func TestShortKeys(t *testing.T) {
	if _, err := Hash(strings.Repeat("a", 31)); err == nil {
		t.Fatal("hashed a 31-character key")
	}
	if _, err := Hash(strings.Repeat("ä", 32)); err != nil {
		t.Fatalf("32 characters: %v", err)
	}
	// A short key never matches, even one whose hash was made elsewhere.
	short := strings.Repeat("s", 8)
	h := hashUnchecked(short)
	v, err := Parse(h)
	if err != nil {
		t.Fatal(err)
	}
	if v.Verify(short) {
		t.Fatal("a short key matched its hash")
	}
}

func TestParseRefuses(t *testing.T) {
	good, _ := Hash(strings.Repeat("k", 32))
	parts := strings.Split(good, "$")
	for name, s := range map[string]string{
		"empty":       " , ",
		"not argon2":  "$2a$10$abcdefghijklmnopqrstuv",
		"argon2i":     strings.Replace(good, "argon2id", "argon2i", 1),
		"version":     strings.Replace(good, "v=19", "v=16", 1),
		"weak memory": strings.Replace(good, "m=65536", "m=1024", 1),
		"short salt":  strings.Join([]string{"", parts[1], parts[2], parts[3], "c2FsdA", parts[5]}, "$"),
		"bad base64":  strings.Join([]string{"", parts[1], parts[2], parts[3], parts[4], "!!"}, "$"),
		"plain key":   strings.Repeat("k", 40),
	} {
		if _, err := Parse(s); err == nil {
			t.Errorf("%s: accepted %q", name, s)
		}
	}
}

func TestBox(t *testing.T) {
	key, err := NewTokenKey()
	if err != nil {
		t.Fatal(err)
	}
	b, err := NewBox(key)
	if err != nil {
		t.Fatal(err)
	}
	sealed := b.Seal("token:1", []byte("secret"))
	if bytes.Contains(sealed, []byte("secret")) {
		t.Fatal("plain text in the sealed value")
	}
	if got, err := b.Open("token:1", sealed); err != nil || string(got) != "secret" {
		t.Fatalf("%q %v", got, err)
	}
	if _, err := b.Open("token:2", sealed); err == nil {
		t.Fatal("opened under another label")
	}
	other, _ := NewTokenKey()
	ob, _ := NewBox(other)
	if _, err := ob.Open("token:1", sealed); err == nil {
		t.Fatal("opened with another key")
	}
	hexKey := strings.Repeat("ab", 32)
	if _, err := NewBox(hexKey); err != nil {
		t.Fatalf("hex key: %v", err)
	}
	for _, bad := range []string{"", "short", strings.Repeat("a", 20)} {
		if _, err := NewBox(bad); err == nil {
			t.Errorf("accepted TOKEN_KEY %q", bad)
		}
	}
}

// hashUnchecked hashes a key without the length check.
func hashUnchecked(key string) string {
	salt := bytes.Repeat([]byte{1}, saltLen)
	sum := argon2.IDKey([]byte(key), salt, 1, minMemoryKiB, 1, hashLen)
	return "$argon2id$v=19$m=19456,t=1,p=1$" + b64.EncodeToString(salt) + "$" + b64.EncodeToString(sum)
}

// MAC depends on the label, the data and TOKEN_KEY, and is stable for a
// key.
func TestBoxMAC(t *testing.T) {
	k1, _ := NewTokenKey()
	k2, _ := NewTokenKey()
	a, _ := NewBox(k1)
	a2, _ := NewBox(k1)
	b, _ := NewBox(k2)
	m := a.MAC("l", []byte("data"))
	if len(m) != 32 || !bytes.Equal(m, a2.MAC("l", []byte("data"))) {
		t.Fatal("MAC is not stable for one TOKEN_KEY")
	}
	for name, o := range map[string][]byte{
		"label": a.MAC("m", []byte("data")), "data": a.MAC("l", []byte("datb")),
		"key": b.MAC("l", []byte("data")), "split": a.MAC("ld", []byte("ata")),
	} {
		if bytes.Equal(m, o) {
			t.Errorf("another %s gives the same MAC", name)
		}
	}
}
