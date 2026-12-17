package session

import "sync"

// queue is an unbounded FIFO of events between the read loop and the
// handler, counting the bytes it holds. The read loop never blocks on it, so
// a slow handler cannot delay heartbeat ACKs.
type queue struct {
	mu     sync.Mutex
	cond   *sync.Cond
	items  []Event
	head   int
	bytes  int
	closed bool
}

func newQueue() *queue {
	q := &queue{}
	q.cond = sync.NewCond(&q.mu)
	return q
}

func (q *queue) push(ev Event) (queuedBytes int) {
	q.mu.Lock()
	q.items = append(q.items, ev)
	q.bytes += len(ev.Raw)
	n := q.bytes
	q.mu.Unlock()
	q.cond.Broadcast()
	return n
}

// pop waits for the next event. ok is false once the queue is closed and
// empty.
func (q *queue) pop() (ev Event, ok bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.head == len(q.items) && !q.closed {
		q.cond.Wait()
	}
	if q.head == len(q.items) {
		return Event{}, false
	}
	ev = q.items[q.head]
	q.items[q.head] = Event{}
	q.head++
	q.bytes -= len(ev.Raw)
	if q.head == len(q.items) {
		q.items, q.head = q.items[:0], 0
	} else if q.head > 1024 && q.head*2 > len(q.items) {
		q.items = append(q.items[:0], q.items[q.head:]...)
		q.head = 0
	}
	q.cond.Broadcast()
	return ev, true
}

func (q *queue) size() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.bytes
}

// waitBelow blocks until the queue holds at most n bytes or stop is closed.
func (q *queue) waitBelow(n int, stop <-chan struct{}) {
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-stop:
			// Take the lock so the wake-up can't fall between the
			// waiter's check of stop and its Wait.
			q.mu.Lock()
			q.mu.Unlock() //nolint:staticcheck // empty critical section is the point
			q.cond.Broadcast()
		case <-done:
		}
	}()
	q.mu.Lock()
	defer q.mu.Unlock()
	for q.bytes > n {
		select {
		case <-stop:
			return
		default:
		}
		q.cond.Wait()
	}
}

func (q *queue) close() {
	q.mu.Lock()
	q.closed = true
	q.mu.Unlock()
	q.cond.Broadcast()
}
