package fakediscord

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/klauspost/compress/zstd"
)

// payload is a decoded Gateway payload. Raw keeps the exact bytes.
type payload struct {
	Op  int             `json:"op"`
	S   *int64          `json:"s"`
	T   string          `json:"t"`
	D   json.RawMessage `json:"d"`
	Raw []byte          `json:"-"`
}

// testClient is a minimal Gateway client for testing the fake server.
type testClient struct {
	t        *testing.T
	ws       *websocket.Conn
	payloads chan payload
	closed   chan struct{}
	closeErr error
	lastSeq  int64
}

func dial(t *testing.T, url string, useZstd bool) *testClient {
	t.Helper()
	q := "/?v=10&encoding=json"
	if useZstd {
		q += "&compress=zstd-stream"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ws, _, err := websocket.Dial(ctx, url+q, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	ws.SetReadLimit(1 << 24)
	c := &testClient{t: t, ws: ws, payloads: make(chan payload, 1024), closed: make(chan struct{})}
	t.Cleanup(func() { ws.CloseNow() })

	frames := make(chan []byte, 1024)
	go func() {
		defer close(frames)
		for {
			_, data, err := ws.Read(context.Background())
			if err != nil {
				c.closeErr = err
				return
			}
			frames <- data
		}
	}()
	go func() {
		defer close(c.closed)
		if !useZstd {
			for f := range frames {
				c.push(f)
			}
			return
		}
		// One zstd stream for the whole connection; each frame holds the
		// compressed bytes of exactly one payload.
		dec, err := zstd.NewReader(&frameReader{frames: frames}, zstd.WithDecoderConcurrency(1))
		if err != nil {
			panic(err)
		}
		defer dec.Close()
		jd := json.NewDecoder(dec)
		for {
			var raw json.RawMessage
			if err := jd.Decode(&raw); err != nil {
				return
			}
			c.push(raw)
		}
	}()
	return c
}

func (c *testClient) push(raw []byte) {
	var p payload
	if err := json.Unmarshal(raw, &p); err != nil {
		panic("bad payload: " + string(raw))
	}
	p.Raw = append([]byte(nil), raw...)
	c.payloads <- p
}

// frameReader turns a channel of WebSocket frames into a byte stream.
type frameReader struct {
	frames <-chan []byte
	cur    []byte
}

func (r *frameReader) Read(p []byte) (int, error) {
	for len(r.cur) == 0 {
		f, ok := <-r.frames
		if !ok {
			return 0, io.EOF
		}
		r.cur = f
	}
	n := copy(p, r.cur)
	r.cur = r.cur[n:]
	return n, nil
}

// next returns the next payload, failing the test after a timeout.
func (c *testClient) next() payload {
	c.t.Helper()
	select {
	case p := <-c.payloads:
		if p.S != nil {
			c.lastSeq = *p.S
		}
		return p
	case <-c.closed:
		c.t.Fatalf("connection closed: %v", c.closeErr)
	case <-time.After(5 * time.Second):
		c.t.Fatal("timed out waiting for a payload")
	}
	return payload{}
}

// nextDispatch skips heartbeat ACKs and returns the next dispatch.
func (c *testClient) nextDispatch() payload {
	c.t.Helper()
	for {
		p := c.next()
		if p.Op == 0 {
			return p
		}
		if p.Op != 11 {
			c.t.Fatalf("expected a dispatch, got op %d: %s", p.Op, p.Raw)
		}
	}
}

// expectNothing fails if a dispatch arrives within d.
func (c *testClient) expectNothing(d time.Duration) {
	c.t.Helper()
	deadline := time.After(d)
	for {
		select {
		case p := <-c.payloads:
			if p.Op == 0 {
				c.t.Fatalf("unexpected dispatch: %s", p.Raw)
			}
		case <-deadline:
			return
		}
	}
}

// waitClose waits for the server to close the connection and returns the
// close code.
func (c *testClient) waitClose() websocket.StatusCode {
	c.t.Helper()
	for {
		select {
		case <-c.payloads:
		case <-c.closed:
			return websocket.CloseStatus(c.closeErr)
		case <-time.After(5 * time.Second):
			c.t.Fatal("timed out waiting for close")
		}
	}
}

func (c *testClient) send(op int, d any) {
	c.t.Helper()
	b, err := json.Marshal(map[string]any{"op": op, "d": d})
	if err != nil {
		c.t.Fatal(err)
	}
	if err := c.ws.Write(context.Background(), websocket.MessageText, b); err != nil && !errors.Is(err, context.Canceled) {
		c.t.Logf("send op %d: %v", op, err)
	}
}

// hello reads Hello and returns the heartbeat interval.
func (c *testClient) hello() time.Duration {
	c.t.Helper()
	p := c.next()
	if p.Op != 10 {
		c.t.Fatalf("expected Hello, got op %d", p.Op)
	}
	var d struct {
		HeartbeatInterval int64 `json:"heartbeat_interval"`
	}
	_ = json.Unmarshal(p.D, &d)
	return time.Duration(d.HeartbeatInterval) * time.Millisecond
}

func (c *testClient) identify(token string, intents uint64, shard ...int) {
	d := map[string]any{"token": token, "intents": intents, "properties": map[string]string{"os": "linux", "browser": "test", "device": "test"}}
	if len(shard) == 2 {
		d["shard"] = shard
	}
	c.send(2, d)
}

type readyData struct {
	SessionID        string `json:"session_id"`
	ResumeGatewayURL string `json:"resume_gateway_url"`
	Shard            []int  `json:"shard"`
	Guilds           []struct {
		ID string `json:"id"`
	} `json:"guilds"`
}

// login connects, identifies and returns the client and READY.
func login(t *testing.T, s *Server, useZstd bool, intents uint64, shard ...int) (*testClient, readyData) {
	t.Helper()
	c := dial(t, s.GatewayURL(), useZstd)
	c.hello()
	c.identify(s.Token(), intents, shard...)
	p := c.nextDispatch()
	if p.T != "READY" {
		t.Fatalf("expected READY, got %s", p.T)
	}
	var r readyData
	if err := json.Unmarshal(p.D, &r); err != nil {
		t.Fatal(err)
	}
	return c, r
}
