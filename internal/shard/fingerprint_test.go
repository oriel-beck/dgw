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

func TestFPSetCountsRepeats(t *testing.T) {
	now := time.Unix(1000, 0)
	s := newFPSet(20 * time.Second)
	// Add, remove and re-add a reaction: the add appears twice.
	s.add("add", now)
	s.add("remove", now)
	s.add("add", now)
	if !s.take("add") || !s.take("remove") || !s.take("add") || s.take("add") {
		t.Fatal("repeats not counted")
	}
}

func TestFPSetWindow(t *testing.T) {
	t0 := time.Unix(1000, 0)
	s := newFPSet(20 * time.Second)
	s.add("a", t0)
	s.add("a", t0.Add(10*time.Second))
	if !s.take("a") { // takes the oldest
		t.Fatal("take")
	}
	// The taken one expires; the newer one must survive.
	s.add("b", t0.Add(21*time.Second))
	if !s.take("a") {
		t.Fatal("the newer occurrence expired with the taken one")
	}
	s.add("c", t0.Add(40*time.Second))
	if s.take("b") != true || s.take("a") {
		t.Fatal("window")
	}
	s.add("d", t0.Add(70*time.Second))
	if s.take("c") || len(s.order) != 1 || len(s.taken) != 0 {
		t.Fatalf("not forgotten: %+v", s)
	}
}
