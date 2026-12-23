package link

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/oriel-beck/dgw/internal/membroker"
)

const (
	defaultPrefetch = 32
	maxPrefetch     = 1000
	// maxControl bounds the replies and announcements waiting for a client
	// that does not read.
	maxControl   = 20000
	writeTimeout = 30 * time.Second
)

// conn is one instance's connection.
type conn struct {
	s       *Server
	ws      *websocket.Conn
	id      string
	from    string
	private bool
	ctx     context.Context
	cancel  context.CancelFunc
	wake    chan struct{}
	done    chan struct{}
	endOnce sync.Once

	// omu guards what waits to be written. Deliveries arrive with the
	// broker's lock held, so nothing else is locked inside omu.
	omu    sync.Mutex
	urgent [][]byte // replies, announcements: before events
	events []outEvent

	mu        sync.Mutex // guards the rest; never held while omu is
	closed    bool
	grants    map[string]*grant // by namespace
	consumers map[string]*consumer
}

type grant struct {
	key    [32]byte
	status func() // stops the announcements
}

type consumer struct {
	queue string
	json  []byte // the queue name as JSON
	c     *membroker.Consumer
}

type outEvent struct {
	cons *consumer
	d    membroker.Delivery
}

// frame is what clients send.
type frame struct {
	Op       string          `json:"op"`
	ID       string          `json:"id"`
	D        json.RawMessage `json:"d"`
	Queue    string          `json:"q"`
	Prefetch int             `json:"prefetch"`
	Tags     []uint64        `json:"tags"`
}

func (c *conn) serve() {
	defer c.cleanup()
	c.control([]byte(`{"op":"hello","v":` + strconv.Itoa(Version) + `,"pingSeconds":` +
		strconv.Itoa(max(1, int(c.s.cfg.PingInterval/time.Second))) + `}`))
	go c.writer()
	noGrant := time.AfterFunc(c.s.cfg.GrantTimeout, func() {
		c.mu.Lock()
		n := len(c.grants)
		c.mu.Unlock()
		if n == 0 {
			c.end(websocket.StatusPolicyViolation, "no bot registered in time")
		}
	})
	defer noGrant.Stop()
	for {
		// Clients answer pings, so silence means the connection is dead.
		ctx, cancel := context.WithTimeout(c.ctx, 3*c.s.cfg.PingInterval)
		typ, b, err := c.ws.Read(ctx)
		cancel()
		if err != nil {
			if c.ctx.Err() == nil {
				c.s.log.Info("instance disconnected", "conn", c.id, "from", c.from, "err", err)
			}
			return
		}
		var f frame
		if typ != websocket.MessageText || json.Unmarshal(b, &f) != nil {
			c.fail("", "want one JSON object per text message")
			c.end(websocket.StatusUnsupportedData, "not JSON")
			return
		}
		switch f.Op {
		case "ack":
			c.mu.Lock()
			cons := c.consumers[f.Queue]
			c.mu.Unlock()
			if cons != nil {
				cons.c.Ack(f.Tags...)
			}
		case "pong":
		case "request":
			if f.ID == "" || len(f.D) == 0 {
				c.fail("", "request needs id and d")
				continue
			}
			c.s.cfg.Request(Request{Body: f.D, Conn: c.id, ID: f.ID, From: c.from, Private: c.private})
		case "consume":
			c.consume(f.Queue, f.Prefetch)
		case "cancel":
			c.stop(f.Queue)
		default:
			c.fail(f.Queue, "unknown op "+strconv.Quote(f.Op)) // newer clients may know more
		}
	}
}

func (c *conn) fail(queue, msg string) { c.failCode(CodeBadRequest, queue, msg) }

func (c *conn) failCode(code, queue, msg string) {
	b, _ := json.Marshal(struct {
		Op      string `json:"op"`
		Code    string `json:"code"`
		Queue   string `json:"q,omitempty"`
		Message string `json:"message"`
	}{"error", code, queue, msg})
	c.control(b)
}

func (c *conn) consume(queue string, prefetch int) {
	if prefetch <= 0 {
		prefetch = defaultPrefetch
	}
	prefetch = min(prefetch, maxPrefetch)
	// A queue's name starts with its bot's namespace, which has no dots.
	ns, _, _ := strings.Cut(queue, ".")
	qj, _ := json.Marshal(queue)
	cons := &consumer{queue: queue, json: qj}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.consumers[queue] != nil {
		return
	}
	space := c.s.cfg.Broker.Lookup(ns)
	if c.grants[ns] == nil || space == nil {
		c.failCode(CodeQueueNotYours, queue, "register the queue's bot on this connection first")
		return
	}
	bc, err := space.Consume(queue, prefetch, func(d membroker.Delivery) { c.event(outEvent{cons, d}) })
	if err != nil {
		c.failCode(CodeQueueNotYours, queue, "no such queue")
		return
	}
	cons.c = bc
	c.consumers[queue] = cons
}

// stop cancels a consumer. Events it holds unacknowledged go back to the
// queue; those not written yet are not sent.
func (c *conn) stop(queue string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stopLocked(c.consumers[queue])
}

func (c *conn) stopLocked(cons *consumer) {
	if cons == nil {
		return
	}
	delete(c.consumers, cons.queue)
	cons.c.Cancel()
	c.omu.Lock()
	kept := c.events[:0]
	for _, e := range c.events {
		if e.cons != cons {
			kept = append(kept, e)
		}
	}
	clear(c.events[len(kept):])
	c.events = kept
	c.omu.Unlock()
}

func (c *conn) grant(ns string, app uint64, key [32]byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if g := c.grants[ns]; g != nil {
		g.key = key
		return
	}
	prefix := []byte(`{"op":"status","app":"` + strconv.FormatUint(app, 10) + `","d":`)
	c.grants[ns] = &grant{key: key, status: c.s.cfg.Broker.Space(ns).OnStatus(func(st membroker.Status) {
		b := append(make([]byte, 0, len(prefix)+len(st.Body)+len(st.Type)+16), prefix...)
		b = append(append(b, st.Body...), `,"t":`...)
		c.control(append(appendString(b, st.Type), '}'))
	})}
}

func (c *conn) revoke(keys [][32]byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for ns, g := range c.grants {
		for _, k := range keys {
			if g.key == k {
				c.revokeLocked(ns)
				break
			}
		}
	}
}

func (c *conn) revokeLocked(ns string) {
	c.grants[ns].status()
	delete(c.grants, ns)
	for q, cons := range c.consumers {
		if strings.HasPrefix(q, ns+".") {
			c.stopLocked(cons)
		}
	}
}

func (c *conn) control(b []byte) {
	c.omu.Lock()
	c.urgent = append(c.urgent, b)
	n := len(c.urgent)
	c.omu.Unlock()
	if n > maxControl {
		c.end(websocket.StatusPolicyViolation, "too slow")
	}
	c.poke()
}

func (c *conn) event(e outEvent) {
	c.omu.Lock()
	c.events = append(c.events, e)
	c.omu.Unlock()
	c.poke()
}

func (c *conn) poke() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// writer sends replies first, then events in order. How many events wait
// is bounded by the consumers' prefetch.
func (c *conn) writer() {
	ping := time.NewTicker(c.s.cfg.PingInterval)
	defer ping.Stop()
	var buf []byte
	var urgent [][]byte
	var events []outEvent
	write := func(b []byte) bool {
		ctx, cancel := context.WithTimeout(c.ctx, writeTimeout)
		defer cancel()
		if err := c.ws.Write(ctx, websocket.MessageText, b); err != nil {
			c.end(websocket.StatusGoingAway, "write failed")
			return false
		}
		return true
	}
	for {
		c.omu.Lock()
		urgent, c.urgent = c.urgent, urgent[:0]
		// A few events at a time, so replies never wait long.
		n := min(len(c.events), 64)
		events = append(events[:0], c.events[:n]...)
		if n == len(c.events) {
			clear(c.events)
			c.events = c.events[:0]
			if cap(c.events) > 4096 {
				c.events = nil
			}
		} else {
			clear(c.events[:n])
			c.events = c.events[n:]
		}
		c.omu.Unlock()
		for i, b := range urgent {
			if !write(b) {
				return
			}
			urgent[i] = nil
		}
		for i, e := range events {
			buf = appendEvent(buf[:0], e)
			if !write(buf) {
				return
			}
			events[i] = outEvent{}
		}
		if cap(buf) > 1<<20 {
			buf = nil
		}
		if len(urgent)+len(events) > 0 {
			continue
		}
		select {
		case <-c.wake:
		case <-ping.C:
			if !write([]byte(`{"op":"ping"}`)) {
				return
			}
		case <-c.ctx.Done():
			return
		}
	}
}

// appendEvent builds an event frame; d is Discord's bytes unchanged.
func appendEvent(b []byte, e outEvent) []byte {
	p := e.d.Publishing
	b = append(append(b, `{"op":"event","q":`...), e.cons.json...)
	b = strconv.AppendUint(append(b, `,"tag":`...), e.d.Tag, 10)
	b = appendString(append(b, `,"id":`...), p.MessageId)
	b = appendString(append(b, `,"t":`...), p.Type)
	b = appendString(append(b, `,"key":`...), e.d.RoutingKey)
	if s, ok := p.Headers["x-dgw-shard"].(string); ok {
		b = appendString(append(b, `,"shard":`...), s)
	}
	if s, ok := p.Headers["x-dgw-pos"].(string); ok {
		b = appendString(append(b, `,"pos":`...), s)
	}
	if ms, ok := p.Headers["x-dgw-received-ms"].(int64); ok {
		b = strconv.AppendInt(append(b, `,"at":`...), ms, 10)
	}
	if e.d.Redelivered {
		b = append(b, `,"redelivered":true`...)
	}
	b = append(append(b, `,"d":`...), p.Body...)
	return append(b, '}')
}

// end closes the connection; serve then returns.
func (c *conn) end(code websocket.StatusCode, reason string) {
	c.endOnce.Do(func() {
		go func() {
			_ = c.ws.Close(code, reason)
			c.cancel()
		}()
	})
}

func (c *conn) cleanup() {
	c.mu.Lock()
	c.closed = true
	for ns := range c.grants {
		c.grants[ns].status()
	}
	c.grants = nil
	cons := c.consumers
	c.consumers = nil
	c.mu.Unlock()
	c.cancel()
	_ = c.ws.CloseNow()
	for _, x := range cons {
		x.c.Cancel()
	}
	c.omu.Lock()
	c.urgent, c.events = nil, nil
	c.omu.Unlock()
}
