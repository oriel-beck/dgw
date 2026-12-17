package shard

import (
	"math/rand/v2"
	"testing"
)

func TestTracker(t *testing.T) {
	tr := newTracker(4)
	d5 := tr.add(5)
	tr.skip(6) // e.g. RESUMED
	d7 := tr.add(7)
	if tr.Confirmed() != 4 || tr.Pending() != 2 {
		t.Fatalf("confirmed %d pending %d", tr.Confirmed(), tr.Pending())
	}
	d7() // out of order: 5 still blocks
	if tr.Confirmed() != 4 {
		t.Fatalf("confirmed %d", tr.Confirmed())
	}
	d5()
	if tr.Confirmed() != 7 || tr.Pending() != 0 {
		t.Fatalf("confirmed %d pending %d", tr.Confirmed(), tr.Pending())
	}

	// A replay after a resume from 7 repeats 8 and 9; the first copies are
	// still unconfirmed.
	d8 := tr.add(8)
	d9 := tr.add(9)
	r8 := tr.add(8)
	r9 := tr.add(9)
	r8()
	r9()
	if tr.Confirmed() != 7 {
		t.Fatalf("replays confirmed past unconfirmed originals: %d", tr.Confirmed())
	}
	d8()
	d9()
	if tr.Confirmed() != 9 {
		t.Fatalf("confirmed %d", tr.Confirmed())
	}
	// A late duplicate of an old sequence never moves it back.
	tr.add(3)()
	if tr.Confirmed() != 9 {
		t.Fatalf("confirmed went back to %d", tr.Confirmed())
	}
}

// Confirming in random order always ends at the highest sequence, and the
// confirmed sequence never passes an unconfirmed event.
func TestTrackerRandomOrder(t *testing.T) {
	for run := 0; run < 50; run++ {
		r := rand.New(rand.NewPCG(uint64(run), 1))
		tr := newTracker(0)
		const n = 500
		dones := make([]func(), n)
		for i := range dones {
			dones[i] = tr.add(int64(i + 1))
		}
		confirmed := make([]bool, n+1)
		for _, i := range r.Perm(n) {
			dones[i]()
			confirmed[i+1] = true
			c := tr.Confirmed()
			for s := int64(1); s <= c; s++ {
				if !confirmed[s] {
					t.Fatalf("run %d: confirmed %d but %d is not", run, c, s)
				}
			}
		}
		if tr.Confirmed() != n {
			t.Fatalf("run %d: confirmed %d", run, tr.Confirmed())
		}
	}
}
