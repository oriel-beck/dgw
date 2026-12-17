package shard

import "sync"

// tracker computes a session's confirmed sequence: the highest sequence
// with every event before it confirmed by RabbitMQ or deliberately skipped.
//
// Events are added in the order they arrive. An event is done when it is
// confirmed or skipped; the confirmed sequence moves forward over the done
// events at the front. After a resume Discord replays events, so the same
// sequence can be added twice; the confirmed sequence never goes back.
type tracker struct {
	mu        sync.Mutex
	confirmed int64
	pending   []*trackedSeq // arrival order
	head      int
}

type trackedSeq struct {
	seq  int64
	done bool
}

func newTracker(confirmed int64) *tracker { return &tracker{confirmed: confirmed} }

// add records an event and returns the function that marks it done.
func (t *tracker) add(seq int64) (done func()) {
	e := &trackedSeq{seq: seq}
	t.mu.Lock()
	t.pending = append(t.pending, e)
	t.mu.Unlock()
	return func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		e.done = true
		t.advance()
	}
}

// skip records an event that is done at once (not published).
func (t *tracker) skip(seq int64) { t.add(seq)() }

func (t *tracker) advance() {
	for t.head < len(t.pending) && t.pending[t.head].done {
		if s := t.pending[t.head].seq; s > t.confirmed {
			t.confirmed = s
		}
		t.pending[t.head] = nil
		t.head++
	}
	if t.head == len(t.pending) {
		t.pending, t.head = t.pending[:0], 0
	} else if t.head > 1024 && t.head*2 > len(t.pending) {
		t.pending = append(t.pending[:0], t.pending[t.head:]...)
		t.head = 0
	}
}

// Confirmed returns the confirmed sequence.
func (t *tracker) Confirmed() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.confirmed
}

// Pending returns the number of events not yet done.
func (t *tracker) Pending() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := 0
	for _, e := range t.pending[t.head:] {
		if !e.done {
			n++
		}
	}
	return n
}
