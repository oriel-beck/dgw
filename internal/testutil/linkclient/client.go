// Package linkclient is an instance's connection with TRANSPORT=gateway,
// for tests and the load test: one WebSocket for any number of bots.
package linkclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/link"
)

// Frame is what dgw sends.
type Frame struct {
	Op          string          `json:"op"`
	V           int             `json:"v"`
	ID          string          `json:"id"`
	Queue       string          `json:"q"`
	Tag         uint64          `json:"tag"`
	Type        string          `json:"t"`
	Key         string          `json:"key"`
	Shard       string          `json:"shard"`
	Pos         string          `json:"pos"`
	At          int64           `json:"at"`
	Redelivered bool            `json:"redelivered"`
	App         string          `json:"app"`
	Code        string          `json:"code"`
	Message     string          `json:"message"`
	D           json.RawMessage `json:"d"`
}

// Options of a Client.
type Options struct {
	// OnEvent gets every event, in order, on the read goroutine.
	OnEvent func(*Client, Frame)
	// OnFrame, if set, sees every frame's raw bytes (spec checks).
	OnFrame func([]byte)
	// OnSend, if set, sees every frame sent.
	OnSend func([]byte)
	// OnOther gets status, error and chunk frames.
	OnOther func(Frame)
}

// Client is one connection.
type Client struct {
	ws   *websocket.Conn
	opts Options
	next atomic.Int64

	mu      sync.Mutex
	pending map[string]chan control.Reply
	// Done is closed when the connection ends.
	Done chan struct{}
}

// Dial connects to dgw at base (http://host:port).
func Dial(ctx context.Context, base string, opts Options) (*Client, error) {
	ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(base, "http")+link.Path,
		&websocket.DialOptions{CompressionMode: websocket.CompressionDisabled})
	if err != nil {
		return nil, err
	}
	ws.SetReadLimit(128 << 20)
	c := &Client{ws: ws, opts: opts, pending: map[string]chan control.Reply{}, Done: make(chan struct{})}
	_, b, err := ws.Read(ctx)
	if err != nil {
		return nil, err
	}
	var hello Frame
	if json.Unmarshal(b, &hello) != nil || hello.Op != "hello" {
		return nil, fmt.Errorf("want hello, got %s", b)
	}
	if opts.OnFrame != nil {
		opts.OnFrame(b)
	}
	go c.read()
	return c, nil
}

func (c *Client) read() {
	defer close(c.Done)
	for {
		_, b, err := c.ws.Read(context.Background())
		if err != nil {
			return
		}
		if c.opts.OnFrame != nil {
			c.opts.OnFrame(b)
		}
		var f Frame
		if json.Unmarshal(b, &f) != nil {
			continue
		}
		switch f.Op {
		case "event":
			if c.opts.OnEvent != nil {
				c.opts.OnEvent(c, f)
			}
		case "ping":
			_ = c.Send(map[string]any{"op": "pong"})
		case "reply":
			if f.Type == "" {
				var r control.Reply
				_ = json.Unmarshal(f.D, &r)
				c.mu.Lock()
				ch := c.pending[f.ID]
				delete(c.pending, f.ID)
				c.mu.Unlock()
				if ch != nil {
					ch <- r
				}
				continue
			}
			fallthrough
		default:
			if c.opts.OnOther != nil {
				c.opts.OnOther(f)
			}
		}
	}
}

// Send sends one frame.
func (c *Client) Send(f map[string]any) error {
	b, err := json.Marshal(f)
	if err != nil {
		return err
	}
	if c.opts.OnSend != nil {
		c.opts.OnSend(b)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return c.ws.Write(ctx, websocket.MessageText, b)
}

// Request sends a control request (v is added) and waits for the reply.
func (c *Client) Request(ctx context.Context, req map[string]any) (control.Reply, error) {
	req["v"] = control.Version
	id := fmt.Sprint(c.next.Add(1))
	ch := make(chan control.Reply, 1)
	c.mu.Lock()
	c.pending[id] = ch
	c.mu.Unlock()
	if err := c.Send(map[string]any{"op": "request", "id": id, "d": req}); err != nil {
		return control.Reply{}, err
	}
	select {
	case r := <-ch:
		return r, nil
	case <-c.Done:
		return control.Reply{}, errors.New("connection closed")
	case <-ctx.Done():
		return control.Reply{}, ctx.Err()
	}
}

// Consume starts consuming a queue; Cancel stops; Ack acknowledges.
func (c *Client) Consume(queue string, prefetch int) error {
	return c.Send(map[string]any{"op": "consume", "q": queue, "prefetch": prefetch})
}

// Cancel stops consuming a queue.
func (c *Client) Cancel(queue string) error {
	return c.Send(map[string]any{"op": "cancel", "q": queue})
}

// Ack says events of a queue are handled.
func (c *Client) Ack(queue string, tags ...uint64) error {
	return c.Send(map[string]any{"op": "ack", "q": queue, "tags": tags})
}

// Kill drops the connection without a close frame, as a crash does.
func (c *Client) Kill() { _ = c.ws.CloseNow(); <-c.Done }
