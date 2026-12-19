package joinkey

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

// Box encrypts secrets saved in the store (bot tokens, RabbitMQ
// passwords) with TOKEN_KEY: AES-256-GCM with a random nonce. Each
// ciphertext is bound to a label (e.g. "token:<app>"), so one cannot be
// swapped for another.
type Box struct {
	aead cipher.AEAD
	mac  []byte // HMAC key derived from TOKEN_KEY, for MAC
}

// NewTokenKey returns a new random TOKEN_KEY: 32 bytes, unpadded
// base64url.
func NewTokenKey() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// NewBox reads TOKEN_KEY: 32 bytes as base64 (standard or URL, padded or
// not) or 64 hex digits.
func NewBox(key string) (*Box, error) {
	key = strings.TrimSpace(key)
	var raw []byte
	if len(key) == 64 {
		raw, _ = hex.DecodeString(key)
	}
	if raw == nil {
		for _, enc := range []*base64.Encoding{base64.RawURLEncoding, base64.URLEncoding, base64.RawStdEncoding, base64.StdEncoding} {
			if b, err := enc.DecodeString(key); err == nil {
				raw = b
				break
			}
		}
	}
	if len(raw) != 32 {
		if key == "" {
			return nil, errors.New("TOKEN_KEY is not set: run `dgw keygen` and set the TOKEN_KEY it prints")
		}
		return nil, fmt.Errorf("TOKEN_KEY must be 32 bytes as base64 or hex (got %d bytes); `dgw keygen` makes one", len(raw))
	}
	block, err := aes.NewCipher(raw)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	h := hmac.New(sha256.New, raw)
	h.Write([]byte("dgw mac key v1"))
	return &Box{aead: aead, mac: h.Sum(nil)}, nil
}

// MAC authenticates data, bound to label, with a key derived from
// TOKEN_KEY: dgw processes sharing TOKEN_KEY can prove a request came from
// one of them.
func (b *Box) MAC(label string, data []byte) []byte {
	h := hmac.New(sha256.New, b.mac)
	h.Write([]byte(label))
	h.Write([]byte{0})
	h.Write(data)
	return h.Sum(nil)
}

// Seal encrypts plain, bound to label.
func (b *Box) Seal(label string, plain []byte) []byte {
	nonce := make([]byte, b.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		panic(err) // crypto/rand does not fail on supported systems
	}
	return b.aead.Seal(nonce, nonce, plain, []byte(label))
}

// Open decrypts what Seal returned for the same label.
func (b *Box) Open(label string, sealed []byte) ([]byte, error) {
	n := b.aead.NonceSize()
	if len(sealed) < n {
		return nil, errors.New("sealed value too short")
	}
	plain, err := b.aead.Open(nil, sealed[:n], sealed[n:], []byte(label))
	if err != nil {
		return nil, errors.New("cannot decrypt a saved secret: TOKEN_KEY differs from the one it was saved with")
	}
	return plain, nil
}
