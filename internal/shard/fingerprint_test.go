package shard

import (
	"testing"
	"time"
)

func TestFingerprint(t *testing.T) {
	same := [][2]string{
		// Content depends on MESSAGE_CONTENT; only id and edit time count.
		{`{"id":"1","content":"hi","edited_timestamp":null}`, `{"id":"1","content":"","edited_timestamp":null}`},
		{`{"id":"1","content":"hi"}`, `{"edited_timestamp":null,"id":"1"}`},
	}
	for _, c := range same {
		if fingerprint("MESSAGE_CREATE", []byte(c[0])) != fingerprint("MESSAGE_CREATE", []byte(c[1])) {
			t.Errorf("%s and %s differ", c[0], c[1])
		}
	}
	if fingerprint("INTERACTION_CREATE", []byte(`{"id":"9","token":"a"}`)) != fingerprint("INTERACTION_CREATE", []byte(`{"id":"9"}`)) {
		t.Error("interactions differ by more than the id")
	}
	// Other events: key order and spacing don't matter; values and names do.
	a := fingerprint("MESSAGE_REACTION_ADD", []byte(`{"message_id":"1","user_id":"2","emoji":{"name":"x","id":null}}`))
	b := fingerprint("MESSAGE_REACTION_ADD", []byte(`{ "user_id":"2", "emoji":{"id":null,"name":"x"}, "message_id":"1" }`))
	if a != b {
		t.Error("key order changed the fingerprint")
	}
	differ := []string{
		fingerprint("MESSAGE_REACTION_REMOVE", []byte(`{"message_id":"1","user_id":"2","emoji":{"name":"x","id":null}}`)),
		fingerprint("MESSAGE_REACTION_ADD", []byte(`{"message_id":"1","user_id":"3","emoji":{"name":"x","id":null}}`)),
		fingerprint("MESSAGE_UPDATE", []byte(`{"id":"1","edited_timestamp":"2026-01-01T00:00:00Z"}`)),
		fingerprint("MESSAGE_UPDATE", []byte(`{"id":"1","edited_timestamp":"2026-01-01T00:00:01Z"}`)),
		fingerprint("MESSAGE_CREATE", []byte(`{"id":"1"}`)),
		// Big numbers keep their exact text.
		fingerprint("X", []byte(`{"n":12345678901234567890}`)),
		fingerprint("X", []byte(`{"n":12345678901234567891}`)),
	}
	seen := map[string]bool{a: true}
	for i, fp := range differ {
		if seen[fp] {
			t.Errorf("fingerprint %d repeats", i)
		}
		seen[fp] = true
	}
}

func TestFPSetWindow(t *testing.T) {
	t0 := time.Unix(1000, 0)
	s := newFPSet(20 * time.Second)
	s.add("a", t0)
	s.add("b", t0)
	s.add("a", t0.Add(10*time.Second))
	if s.counts["a"] != 2 || s.counts["b"] != 1 {
		t.Fatalf("counts %v", s.counts)
	}
	s.add("c", t0.Add(25*time.Second))
	if s.counts["a"] != 1 || s.counts["b"] != 0 || len(s.order) != 2 {
		t.Fatalf("after 25s: %v", s.counts)
	}
	if _, ok := s.counts["b"]; ok {
		t.Fatal("expired fingerprint kept")
	}
}

func TestAnchor(t *testing.T) {
	old := []fpEntry{{fp: "h:r"}, {fp: "m:MESSAGE_CREATE:1:null"}, {fp: "h:r"}, {fp: "m:MESSAGE_CREATE:2:null"}}
	buf := func(fps ...string) []buffered {
		var b []buffered
		for _, fp := range fps {
			b = append(b, buffered{fp: fp})
		}
		return b
	}
	cases := []struct {
		buf  []buffered
		want int
	}{
		// A reaction can't anchor: it may be an older identical one.
		{buf("h:r", "m:MESSAGE_CREATE:2:null"), 3},
		{buf("m:MESSAGE_CREATE:1:null", "h:r"), 1},
		// A message the old session doesn't have yet is skipped.
		{buf("m:MESSAGE_CREATE:9:null", "m:MESSAGE_CREATE:2:null"), 3},
		{buf("h:r"), 4},
		{nil, 4},
	}
	for i, c := range cases {
		if got := anchor(old, c.buf); got != c.want {
			t.Errorf("case %d: %d, want %d", i, got, c.want)
		}
	}
}
