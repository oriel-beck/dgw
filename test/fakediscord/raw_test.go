package fakediscord

import (
	"bytes"
	"io"
	"testing"

	"github.com/klauspost/compress/zstd"
)

func TestRawZstd(t *testing.T) {
	var z rawZstd
	var stream, want []byte
	for _, n := range []int{1, 500, 128 << 10, 300 << 10} {
		p := bytes.Repeat([]byte{byte(n), 'x', 'y'}, n)[:n]
		stream, want = z.append(stream, p), append(want, p...)
	}
	dec, err := zstd.NewReader(bytes.NewReader(stream), zstd.WithDecoderConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer dec.Close()
	got := make([]byte, len(want))
	if _, err := io.ReadFull(dec, got); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("decoded wrong: %v", err)
	}
}
