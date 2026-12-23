// Package joinkey creates and checks join keys: the shared secret an
// instance sends to make a bot join. dgw keeps only Argon2id hashes of
// them (JOIN_KEY_HASH), in the PHC string format
// $argon2id$v=19$m=<KiB>,t=<passes>,p=<lanes>$<salt>$<hash> (unpadded
// standard base64).
package joinkey

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"

	"golang.org/x/crypto/argon2"
)

// MinKeyLength is the shortest key accepted, in characters.
const MinKeyLength = 32

// Parameters of new hashes: RFC 9106's second recommended option
// (64 MiB, 3 passes, 4 lanes). Hashes with weaker parameters than the
// minimums below are refused.
const (
	memoryKiB = 64 * 1024
	passes    = 3
	lanes     = 4
	saltLen   = 16
	hashLen   = 32

	minMemoryKiB = 19 * 1024 // OWASP's minimum for Argon2id
	minSaltLen   = 16
	minHashLen   = 16
)

// Generate returns a new random key: 32 bytes, unpadded base64url (43
// characters).
func Generate() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// Hash returns the PHC string of key. Keys under MinKeyLength characters
// are refused.
func Hash(key string) (string, error) {
	if err := CheckLength(key); err != nil {
		return "", err
	}
	salt := make([]byte, saltLen)
	if _, err := rand.Read(salt); err != nil {
		return "", err
	}
	sum := argon2.IDKey([]byte(key), salt, passes, memoryKiB, lanes, hashLen)
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=%d,p=%d$%s$%s", argon2.Version, memoryKiB, passes, lanes,
		b64.EncodeToString(salt), b64.EncodeToString(sum)), nil
}

// CheckLength refuses a key under MinKeyLength characters.
func CheckLength(key string) error {
	if n := len([]rune(key)); n < MinKeyLength {
		return fmt.Errorf("a join key needs at least %d characters (this one has %d); `dgw keygen` makes one", MinKeyLength, n)
	}
	return nil
}

var b64 = base64.RawStdEncoding

// hash is one parsed PHC string.
type hash struct {
	memory, passes uint32
	lanes          uint8
	salt, sum      []byte
}

// Verifier checks keys against a list of hashes (JOIN_KEY_HASH is a
// comma-separated list, so a new key can be added before the old one is
// removed).
type Verifier struct {
	hashes []hash
	// known is the SHA-256 of the last key that matched, so a service
	// that makes thousands of bots join pays for Argon2id once. Join keys
	// are random and never leave memory in the clear here.
	known atomic.Pointer[[32]byte]
}

// Parse reads a comma-separated list of hashes. It refuses an empty list,
// a string that is not an Argon2id PHC string, and parameters weaker than
// 19 MiB of memory or a 16-byte salt.
func Parse(list string) (*Verifier, error) {
	v := &Verifier{}
	for _, s := range splitList(list) {
		h, err := parse(s)
		if err != nil {
			return nil, fmt.Errorf("JOIN_KEY_HASH entry %d: %w", len(v.hashes)+1, err)
		}
		v.hashes = append(v.hashes, h)
	}
	if len(v.hashes) == 0 {
		return nil, errors.New("JOIN_KEY_HASH is empty: run `dgw keygen` and set the hash it prints")
	}
	return v, nil
}

// splitList splits at commas that start a new hash: PHC strings hold
// commas of their own (m=...,t=...,p=...).
func splitList(list string) []string {
	var out []string
	for _, part := range strings.Split(list, ",") {
		part = strings.TrimSpace(part)
		switch {
		case part == "":
		case strings.HasPrefix(part, "$") || len(out) == 0:
			out = append(out, part)
		default:
			out[len(out)-1] += "," + part
		}
	}
	return out
}

func parse(s string) (hash, error) {
	var h hash
	parts := strings.Split(s, "$")
	if len(parts) != 6 || parts[0] != "" || parts[1] != "argon2id" {
		return h, errors.New("not an Argon2id hash ($argon2id$v=19$m=...,t=...,p=...$salt$hash); `dgw keygen` makes one")
	}
	if parts[2] != "v="+strconv.Itoa(argon2.Version) {
		return h, fmt.Errorf("unsupported Argon2 version %q", parts[2])
	}
	for _, kv := range strings.Split(parts[3], ",") {
		k, val, ok := strings.Cut(kv, "=")
		n, err := strconv.ParseUint(val, 10, 32)
		if !ok || err != nil {
			return h, fmt.Errorf("bad parameter %q", kv)
		}
		switch k {
		case "m":
			h.memory = uint32(n)
		case "t":
			h.passes = uint32(n)
		case "p":
			if n == 0 || n > 255 {
				return h, fmt.Errorf("bad parameter %q", kv)
			}
			h.lanes = uint8(n)
		default:
			return h, fmt.Errorf("unknown parameter %q", kv)
		}
	}
	var err error
	if h.salt, err = b64.DecodeString(parts[4]); err != nil {
		return h, fmt.Errorf("bad salt: %w", err)
	}
	if h.sum, err = b64.DecodeString(parts[5]); err != nil {
		return h, fmt.Errorf("bad hash: %w", err)
	}
	switch {
	case h.memory < minMemoryKiB:
		return h, fmt.Errorf("memory m=%d KiB is under the minimum %d", h.memory, minMemoryKiB)
	case h.passes < 1 || h.lanes < 1:
		return h, errors.New("t and p must be at least 1")
	case len(h.salt) < minSaltLen:
		return h, fmt.Errorf("the salt has %d bytes; at least %d are needed", len(h.salt), minSaltLen)
	case len(h.sum) < minHashLen:
		return h, fmt.Errorf("the hash has %d bytes; at least %d are needed", len(h.sum), minHashLen)
	}
	return h, nil
}

// Verify reports whether key matches one of the hashes. A key under
// MinKeyLength characters never matches.
func (v *Verifier) Verify(key string) bool {
	if CheckLength(key) != nil {
		return false
	}
	id := sha256.Sum256([]byte(key))
	if k := v.known.Load(); k != nil && subtle.ConstantTimeCompare(k[:], id[:]) == 1 {
		return true
	}
	ok := false
	for _, h := range v.hashes {
		sum := argon2.IDKey([]byte(key), h.salt, h.passes, h.memory, h.lanes, uint32(len(h.sum)))
		if subtle.ConstantTimeCompare(sum, h.sum) == 1 {
			ok = true
		}
	}
	if ok {
		v.known.Store(&id)
	}
	return ok
}

// Len is the number of hashes.
func (v *Verifier) Len() int { return len(v.hashes) }

// HashMinimum hashes key with the weakest parameters Parse accepts (19
// MiB, one pass, one lane). For tests, where the full cost slows every
// join; use Hash otherwise.
func HashMinimum(key string) (string, error) {
	if err := CheckLength(key); err != nil {
		return "", err
	}
	salt := make([]byte, saltLen)
	if _, err := rand.Read(salt); err != nil {
		return "", err
	}
	sum := argon2.IDKey([]byte(key), salt, 1, minMemoryKiB, 1, hashLen)
	return fmt.Sprintf("$argon2id$v=%d$m=%d,t=1,p=1$%s$%s", argon2.Version, minMemoryKiB,
		b64.EncodeToString(salt), b64.EncodeToString(sum)), nil
}
