package session

import (
	"bytes"
	"encoding/json"
	"testing"
	"unicode/utf8"
)

func TestParseEnvelope(t *testing.T) {
	cases := []struct {
		in   string
		want envelope
	}{
		{`{"op":0,"s":42,"t":"MESSAGE_CREATE","d":{"id":"1","nested":{"a":[1,"}"]}}}`,
			envelope{Op: 0, Seq: 42, HasSeq: true, T: "MESSAGE_CREATE", D: []byte(`{"id":"1","nested":{"a":[1,"}"]}}`)}},
		{`{"t":null,"s":null,"op":11,"d":null}`, envelope{Op: 11, D: []byte("null")}},
		{` { "op" : 10 , "d" : { "heartbeat_interval" : 41250 } } `,
			envelope{Op: 10, D: []byte(`{ "heartbeat_interval" : 41250 }`)}},
		{`{"op":9,"d":false}`, envelope{Op: 9, D: []byte("false")}},
		{`{"op":0,"s":1,"t":"WEIRD\u005fNAME","d":"str\"ing"}`,
			envelope{Op: 0, Seq: 1, HasSeq: true, T: "WEIRD_NAME", D: []byte(`"str\"ing"`)}},
	}
	for _, c := range cases {
		got, err := parseEnvelope([]byte(c.in))
		if err != nil {
			t.Fatalf("%s: %v", c.in, err)
		}
		if got.Op != c.want.Op || got.Seq != c.want.Seq || got.HasSeq != c.want.HasSeq ||
			got.T != c.want.T || !bytes.Equal(got.D, c.want.D) {
			t.Errorf("%s:\n got %+v (d=%s)\nwant %+v (d=%s)", c.in, got, got.D, c.want, c.want.D)
		}
	}
	for _, bad := range []string{``, `[]`, `{"op":}`, `{"op":1`, `{"op":"x"}`, `{"d":"unterminated}`, `{"d":{"a":1}`} {
		if _, err := parseEnvelope([]byte(bad)); err == nil {
			t.Errorf("%q: expected an error", bad)
		}
	}
}

func TestRoutingIDs(t *testing.T) {
	g, c, id := routingIDs([]byte(`{"id":"3","author":{"id":"9","guild_id":"8"},"guild_id":"81384788765712384","channel_id":"5"}`))
	if g != 81384788765712384 || c != 5 || id != 3 {
		t.Fatalf("got %d %d %d", g, c, id)
	}
	g, c, id = routingIDs([]byte(`{"guild_id":null,"channel_id":12}`))
	if g != 0 || c != 0 || id != 0 {
		t.Fatalf("got %d %d %d", g, c, id)
	}
	if g, _, _ := routingIDs([]byte(`[1,2]`)); g != 0 {
		t.Fatal("arrays have no IDs")
	}
}

// FuzzParseEnvelope checks the scanner against encoding/json on any input
// that encoding/json accepts as a payload.
func FuzzParseEnvelope(f *testing.F) {
	f.Add([]byte(`{"op":0,"s":42,"t":"MESSAGE_CREATE","d":{"id":"1"}}`))
	f.Add([]byte(`{"op":11,"d":null}`))
	f.Add([]byte(`{"op":0,"s":1,"t":"A\"B","d":[{"x":"]}"},"\\"]}`))
	f.Add([]byte(`{"d":{"guild_id":"123","channel_id":"4"},"op":0,"t":"X","s":7}`))
	f.Fuzz(func(t *testing.T, b []byte) {
		var ref struct {
			Op int             `json:"op"`
			S  *int64          `json:"s"`
			T  *string         `json:"t"`
			D  json.RawMessage `json:"d"`
		}
		var keys map[string]json.RawMessage
		if tb := bytes.TrimSpace(b); len(tb) == 0 || tb[0] != '{' {
			return // payloads are objects
		}
		if !utf8.Valid(b) {
			return // encoding/json replaces invalid UTF-8; event names are ASCII
		}
		if json.Unmarshal(b, &keys) != nil || json.Unmarshal(b, &ref) != nil {
			return
		}
		// Duplicate keys and case-insensitive matching are encoding/json
		// quirks Discord never relies on; skip inputs where they matter.
		if len(keys) != countKeys(b) {
			return
		}
		for k := range keys {
			if k != "op" && k != "s" && k != "t" && k != "d" && bytes.EqualFold([]byte(k), []byte("op")) ||
				bytes.EqualFold([]byte(k), []byte("s")) && k != "s" ||
				bytes.EqualFold([]byte(k), []byte("t")) && k != "t" ||
				bytes.EqualFold([]byte(k), []byte("d")) && k != "d" {
				return
			}
		}
		if _, ok := keys["op"]; ok {
			if bytes.ContainsAny(keys["op"], ".eE") {
				return
			}
		}
		got, err := parseEnvelope(b)
		if err != nil {
			t.Fatalf("parseEnvelope(%q): %v", b, err)
		}
		if got.Op != ref.Op {
			t.Fatalf("op %d, want %d", got.Op, ref.Op)
		}
		if (ref.S != nil) != got.HasSeq || ref.S != nil && *ref.S != got.Seq {
			t.Fatalf("seq %v/%d, want %v", got.HasSeq, got.Seq, ref.S)
		}
		if ref.T != nil && *ref.T != got.T {
			t.Fatalf("t %q, want %q", got.T, *ref.T)
		}
		if d, ok := keys["d"]; ok && !bytes.Equal(bytes.TrimSpace(d), got.D) {
			t.Fatalf("d %q, want %q", got.D, d)
		}
	})
}

func countKeys(b []byte) int {
	n := 0
	_ = eachMember(b, func(_, _ []byte) error { n++; return nil })
	return n
}
