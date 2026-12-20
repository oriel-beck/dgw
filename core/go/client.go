// Package dgw is the Go protocol core for connecting bot instances and
// framework wrappers to a dgw server over RabbitMQ and the dgw REST proxy.
package dgw

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// ProtocolVersion is the dgw control protocol major version this client speaks.
const ProtocolVersion = 1

// Options configures Connect.
type Options struct {
	AMQPURL        string
	Namespace      string // default "dgw"
	Service        string
	InstanceID     string // random if empty
	Intents        []string
	Events         []string
	Partitions     int    // default 1
	Token          string // with JoinKey: register with the Discord token on every connect
	JoinKey        string
	BotKey         string        // or register with the bot key, without the token
	ConnectTimeout time.Duration // default 20s
	HTTPClient     *http.Client
}

// EventMeta carries the dgw metadata attached to a delivered Discord event.
type EventMeta struct {
	Name       string
	MessageID  string
	RoutingKey string
	Shard      string
	Position   string
	ReceivedMs int64
}

// Handler processes one delivered Discord event. Returning a non-nil error
// passes it to the error callback and nacks the message without requeue.
type Handler func(ctx context.Context, data json.RawMessage, meta EventMeta) error

// Error is a structured rejection from dgw's control plane.
type Error struct {
	Code              string
	Message           string
	RetryAfterMs      int
	SupportedVersions []int
}

func (e *Error) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("dgw: %s: %s", e.Code, e.Message)
	}
	return fmt.Sprintf("dgw: %s", e.Code)
}

// ReadyLine is one NDJSON line from GET /dgw/v1/ready.
type ReadyLine struct {
	T    string          `json:"t"`
	D    json.RawMessage `json:"d"`
	AsOf string          `json:"asOf,omitempty"`
}

type brokerReply struct {
	Vhost    string `json:"vhost"`
	Username string `json:"username"`
	Password string `json:"password"`
}

type controlReply struct {
	V                 int          `json:"v"`
	Status            string       `json:"status"`
	Code              string       `json:"code"`
	Message           string       `json:"message"`
	Queues            []string     `json:"queues"`
	InteractionsQueue string       `json:"interactionsQueue"`
	HeartbeatSeconds  int          `json:"heartbeatSeconds"`
	RestURL           string       `json:"restUrl"`
	RestSecret        string       `json:"restSecret"`
	RetryAfterMs      int          `json:"retryAfterMs"`
	SupportedVersions []int        `json:"supportedVersions"`
	ApplicationID     string       `json:"applicationId"`
	Broker            *brokerReply `json:"broker"`
	BotKey            string       `json:"botKey"`
}

// Client is a connected dgw bot instance.
type Client struct {
	opts       Options
	httpClient *http.Client

	mu       sync.RWMutex
	handlers map[string][]Handler
	onError  func(error)

	ctrlConn  *amqp.Connection
	eventConn *amqp.Connection
	rpcCh     *amqp.Channel
	rpcMu     sync.Mutex
	rpcMsgs   <-chan amqp.Delivery
	rpcWait   map[string]chan controlReply
	rpcWaitMu sync.Mutex

	reply  controlReply
	botKey string
	dedupe *dedupeSet

	consumersMu sync.Mutex
	consumers   map[string]context.CancelFunc

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// Connect registers with dgw, switches to the bot's vhost when provisioned,
// and starts consuming assigned event queues.
func Connect(ctx context.Context, opts Options) (*Client, error) {
	if opts.AMQPURL == "" {
		return nil, errors.New("dgw: AMQPURL is required")
	}
	if opts.Service == "" {
		return nil, errors.New("dgw: Service is required")
	}
	if opts.Namespace == "" {
		opts.Namespace = "dgw"
	}
	if opts.InstanceID == "" {
		opts.InstanceID = randomID()
	}
	if opts.Partitions <= 0 {
		opts.Partitions = 1
	}
	if opts.ConnectTimeout <= 0 {
		opts.ConnectTimeout = 20 * time.Second
	}
	hc := opts.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}

	c := &Client{
		opts:       opts,
		httpClient: hc,
		handlers:   map[string][]Handler{},
		rpcWait:    map[string]chan controlReply{},
		dedupe:     newDedupeSet(10_000),
		consumers:  map[string]context.CancelFunc{},
	}

	connCtx, cancel := context.WithTimeout(ctx, opts.ConnectTimeout)
	defer cancel()

	if err := c.dialRPC(opts.AMQPURL); err != nil {
		return nil, err
	}

	req := map[string]any{
		"v":          ProtocolVersion,
		"type":       "register",
		"service":    opts.Service,
		"instanceId": opts.InstanceID,
		"intents":    nonNilStrings(opts.Intents),
		"partitions": opts.Partitions,
	}
	if len(opts.Events) > 0 {
		req["events"] = opts.Events
	}
	if opts.BotKey != "" {
		req["bot"] = map[string]any{"key": opts.BotKey}
	} else {
		req["joinKey"] = opts.JoinKey
		req["bot"] = map[string]any{"token": opts.Token}
	}

	rep, err := c.rpc(connCtx, req)
	if err != nil {
		c.closeConn()
		return nil, err
	}
	if rep.Status == "rejected" {
		c.closeConn()
		return nil, &Error{
			Code:              rep.Code,
			Message:           rep.Message,
			RetryAfterMs:      rep.RetryAfterMs,
			SupportedVersions: rep.SupportedVersions,
		}
	}
	c.reply = rep
	if rep.BotKey != "" {
		c.botKey = rep.BotKey
	} else {
		c.botKey = opts.BotKey
	}

	// Connect to the bot's own vhost for event consumption when provisioned;
	// control RPCs (heartbeat, command, unregister) stay on the bootstrap vhost.
	if rep.Broker != nil && rep.Broker.Vhost != "" {
		botURL, err := withCredentials(opts.AMQPURL, rep.Broker.Username, rep.Broker.Password, rep.Broker.Vhost)
		if err != nil {
			c.closeConn()
			return nil, err
		}
		evConn, err := amqp.DialConfig(botURL, amqp.Config{
			Dial:       amqp.DefaultDial(10 * time.Second),
			Properties: amqp.Table{"connection_name": "dgw-go-events " + opts.Service},
		})
		if err != nil {
			c.closeConn()
			return nil, fmt.Errorf("dgw: dial bot vhost: %w", err)
		}
		c.eventConn = evConn
	} else {
		c.eventConn = c.ctrlConn
	}

	runCtx, runCancel := context.WithCancel(context.Background())
	c.cancel = runCancel

	// Start consuming all assigned queues.
	if err := c.syncConsumers(runCtx, rep.Queues, rep.InteractionsQueue); err != nil {
		_ = c.Close(context.Background())
		return nil, err
	}

	// Start heartbeat loop.
	hb := time.Duration(rep.HeartbeatSeconds) * time.Second
	if hb <= 0 {
		hb = 10 * time.Second
	}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		c.heartbeatLoop(runCtx, hb)
	}()

	return c, nil
}

// On registers a handler for event name (or "*" for every event).
func (c *Client) On(event string, fn Handler) {
	c.mu.Lock()
	c.handlers[event] = append(c.handlers[event], fn)
	c.mu.Unlock()
}

// OnError sets the callback for asynchronous handler or heartbeat errors.
func (c *Client) OnError(fn func(error)) {
	c.mu.Lock()
	c.onError = fn
	c.mu.Unlock()
}

func (c *Client) reportErr(err error) {
	c.mu.RLock()
	fn := c.onError
	c.mu.RUnlock()
	if fn != nil {
		fn(err)
	}
}

// BotKey returns the bot key from the register reply (for later instances to connect without the token).
func (c *Client) BotKey() string { return c.botKey }

// ApplicationID returns the bot's Discord application ID.
func (c *Client) ApplicationID() string { return c.reply.ApplicationID }

// Status returns the registration status ("active", "pending", "approval_needed").
func (c *Client) Status() string { return c.reply.Status }

// Queues returns the partition queues assigned to this instance.
func (c *Client) Queues() []string { return append([]string(nil), c.reply.Queues...) }

// RestURL returns the dgw REST proxy base URL (ending in /api/v10).
func (c *Client) RestURL() string { return c.reply.RestURL }

// RestSecret returns the REST proxy secret for Authorization: Bot <secret>.
func (c *Client) RestSecret() string { return c.reply.RestSecret }

// SetPresence sends a Gateway presence update (opcode 3) via dgw.
func (c *Client) SetPresence(ctx context.Context, presence any) error {
	return c.sendCommand(ctx, 3, presence)
}

// RequestMembers sends a Gateway request guild members command (opcode 8) via dgw.
func (c *Client) RequestMembers(ctx context.Context, req any) error {
	return c.sendCommand(ctx, 8, req)
}

func (c *Client) sendCommand(ctx context.Context, op int, data any) error {
	req := map[string]any{
		"v":          ProtocolVersion,
		"type":       "command",
		"service":    c.opts.Service,
		"instanceId": c.opts.InstanceID,
		"bot":        map[string]any{"key": c.botKey},
		"op":         op,
		"d":          data,
	}
	rep, err := c.rpc(ctx, req)
	if err != nil {
		return err
	}
	if rep.Status == "rejected" {
		return &Error{Code: rep.Code, Message: rep.Message, RetryAfterMs: rep.RetryAfterMs}
	}
	return nil
}

// REST sends a Discord REST request through dgw's rate-limited REST proxy.
// path should start with "/" (for example "/channels/123/messages").
func (c *Client) REST(ctx context.Context, method, path string, body any) (*http.Response, error) {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimSuffix(c.reply.RestURL, "/")+path, r)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bot "+c.reply.RestSecret)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return c.httpClient.Do(req)
}

// Ready fetches GET /dgw/v1/ready?shard=p&shards=n for framework start-up.
func (c *Client) Ready(ctx context.Context, shard, shards int) ([]ReadyLine, error) {
	base := strings.TrimSuffix(c.reply.RestURL, "/api/v10")
	u := fmt.Sprintf("%s/dgw/v1/ready?shard=%d&shards=%d", base, shard, shards)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bot "+c.reply.RestSecret)
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("dgw ready: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	var lines []ReadyLine
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(nil, 16<<20)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var rl ReadyLine
		if err := json.Unmarshal([]byte(line), &rl); err != nil {
			return nil, fmt.Errorf("dgw ready: %w", err)
		}
		lines = append(lines, rl)
	}
	return lines, sc.Err()
}

// Close unregisters this instance, stops heartbeats, and closes the AMQP connection.
func (c *Client) Close(ctx context.Context) error {
	if c.cancel != nil {
		c.cancel()
	}
	if c.ctrlConn != nil && !c.ctrlConn.IsClosed() {
		uctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, _ = c.rpc(uctx, map[string]any{
			"v":          ProtocolVersion,
			"type":       "unregister",
			"service":    c.opts.Service,
			"instanceId": c.opts.InstanceID,
			"bot":        map[string]any{"key": c.botKey},
		})
		cancel()
	}
	c.closeConn()
	c.wg.Wait()
	return nil
}

func (c *Client) dialRPC(rawURL string) error {
	conn, err := amqp.DialConfig(rawURL, amqp.Config{
		Dial:       amqp.DefaultDial(10 * time.Second),
		Properties: amqp.Table{"connection_name": "dgw-go " + c.opts.Service},
	})
	if err != nil {
		return fmt.Errorf("dgw: dial AMQP: %w", err)
	}
	ch, err := conn.Channel()
	if err != nil {
		conn.Close()
		return fmt.Errorf("dgw: AMQP channel: %w", err)
	}
	msgs, err := ch.Consume("amq.rabbitmq.reply-to", "", true, false, false, false, nil)
	if err != nil {
		ch.Close()
		conn.Close()
		return fmt.Errorf("dgw: consume reply-to: %w", err)
	}
	c.ctrlConn, c.rpcCh, c.rpcMsgs = conn, ch, msgs
	go c.rpcReadLoop(msgs)
	return nil
}

func (c *Client) closeConn() {
	if c.eventConn != nil && c.eventConn != c.ctrlConn {
		_ = c.eventConn.Close()
		c.eventConn = nil
	}
	if c.rpcCh != nil {
		_ = c.rpcCh.Close()
		c.rpcCh = nil
	}
	if c.ctrlConn != nil {
		_ = c.ctrlConn.Close()
		c.ctrlConn = nil
	}
}

func (c *Client) rpcReadLoop(msgs <-chan amqp.Delivery) {
	for d := range msgs {
		var rep controlReply
		if err := json.Unmarshal(d.Body, &rep); err != nil {
			continue
		}
		c.rpcWaitMu.Lock()
		ch := c.rpcWait[d.CorrelationId]
		delete(c.rpcWait, d.CorrelationId)
		c.rpcWaitMu.Unlock()
		if ch != nil {
			ch <- rep
		}
	}
}

func (c *Client) rpc(ctx context.Context, req map[string]any) (controlReply, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return controlReply{}, err
	}
	corr := randomID()
	wait := make(chan controlReply, 1)
	c.rpcWaitMu.Lock()
	c.rpcWait[corr] = wait
	c.rpcWaitMu.Unlock()
	defer func() {
		c.rpcWaitMu.Lock()
		delete(c.rpcWait, corr)
		c.rpcWaitMu.Unlock()
	}()

	c.rpcMu.Lock()
	err = c.rpcCh.PublishWithContext(ctx, c.opts.Namespace+".control", "request", false, false, amqp.Publishing{
		ContentType:   "application/json",
		CorrelationId: corr,
		ReplyTo:       "amq.rabbitmq.reply-to",
		Type:          req["type"].(string),
		Body:          body,
	})
	c.rpcMu.Unlock()
	if err != nil {
		return controlReply{}, fmt.Errorf("dgw: publish %s: %w", req["type"], err)
	}
	select {
	case rep := <-wait:
		return rep, nil
	case <-ctx.Done():
		return controlReply{}, ctx.Err()
	}
}

func (c *Client) heartbeatLoop(ctx context.Context, interval time.Duration) {
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			hctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			rep, err := c.rpc(hctx, map[string]any{
				"v":          ProtocolVersion,
				"type":       "heartbeat",
				"service":    c.opts.Service,
				"instanceId": c.opts.InstanceID,
				"bot":        map[string]any{"key": c.botKey},
			})
			cancel()
			if err != nil {
				if ctx.Err() == nil {
					c.reportErr(fmt.Errorf("heartbeat: %w", err))
				}
				continue
			}
			if rep.Status != "rejected" {
				if err := c.syncConsumers(ctx, rep.Queues, rep.InteractionsQueue); err != nil && ctx.Err() == nil {
					c.reportErr(fmt.Errorf("sync consumers: %w", err))
				}
			}
		}
	}
}

func (c *Client) syncConsumers(ctx context.Context, queues []string, interactions string) error {
	want := make(map[string]bool, len(queues)+1)
	for _, q := range queues {
		want[q] = true
	}
	if interactions != "" {
		want[interactions] = true
	}

	c.consumersMu.Lock()
	defer c.consumersMu.Unlock()

	for q, cancel := range c.consumers {
		if !want[q] {
			cancel()
			delete(c.consumers, q)
		}
	}
	for q := range want {
		if _, ok := c.consumers[q]; ok {
			continue
		}
		qctx, cancel := context.WithCancel(ctx)
		if err := c.startConsumer(qctx, q); err != nil {
			cancel()
			return err
		}
		c.consumers[q] = cancel
	}
	return nil
}

func (c *Client) startConsumer(ctx context.Context, queue string) error {
	ch, err := c.eventConn.Channel()
	if err != nil {
		return err
	}
	if err := ch.Qos(32, 0, false); err != nil {
		ch.Close()
		return err
	}
	msgs, err := ch.Consume(queue, "", false, false, false, false, nil)
	if err != nil {
		ch.Close()
		return err
	}
	c.wg.Add(1)
	go func() {
		defer c.wg.Done()
		defer ch.Close()
		for {
			select {
			case <-ctx.Done():
				return
			case d, ok := <-msgs:
				if !ok {
					return
				}
				c.handleDelivery(ctx, d)
			}
		}
	}()
	return nil
}

func (c *Client) handleDelivery(ctx context.Context, d amqp.Delivery) {
	if d.MessageId != "" && c.dedupe.seen(d.MessageId) {
		_ = d.Ack(false)
		return
	}
	name := d.RoutingKey
	if i := strings.IndexByte(name, '.'); i > 0 {
		name = name[:i]
	}
	meta := EventMeta{
		Name:       name,
		MessageID:  d.MessageId,
		RoutingKey: d.RoutingKey,
		Shard:      headerString(d.Headers, "x-dgw-shard"),
		Position:   headerString(d.Headers, "x-dgw-pos"),
		ReceivedMs: headerInt64(d.Headers, "x-dgw-received-ms"),
	}
	c.mu.RLock()
	hs := append([]Handler(nil), c.handlers[name]...)
	hs = append(hs, c.handlers["*"]...)
	c.mu.RUnlock()

	var firstErr error
	for _, fn := range hs {
		if err := fn(ctx, d.Body, meta); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if firstErr != nil {
		c.reportErr(firstErr)
		_ = d.Nack(false, false)
		return
	}
	_ = d.Ack(false)
}

func headerString(h amqp.Table, key string) string {
	v, ok := h[key]
	if !ok || v == nil {
		return ""
	}
	switch x := v.(type) {
	case string:
		return x
	case int32:
		return strconv.FormatInt(int64(x), 10)
	case int64:
		return strconv.FormatInt(x, 10)
	default:
		return fmt.Sprint(x)
	}
}

func headerInt64(h amqp.Table, key string) int64 {
	v, ok := h[key]
	if !ok || v == nil {
		return 0
	}
	switch x := v.(type) {
	case int64:
		return x
	case int32:
		return int64(x)
	case int:
		return int64(x)
	default:
		return 0
	}
}

func withCredentials(rawURL, user, pass, vhost string) (string, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return "", err
	}
	u.User = url.UserPassword(user, pass)
	u.Path = "/" + vhost
	u.RawPath = "/" + url.PathEscape(vhost)
	return u.String(), nil
}

func nonNilStrings(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

func randomID() string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}

// dedupeSet is a bounded FIFO set of seen message IDs.
type dedupeSet struct {
	mu    sync.Mutex
	limit int
	order []string
	set   map[string]struct{}
}

func newDedupeSet(limit int) *dedupeSet {
	return &dedupeSet{limit: limit, set: make(map[string]struct{}, limit)}
}

func (d *dedupeSet) seen(id string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.set[id]; ok {
		return true
	}
	if len(d.order) >= d.limit {
		old := d.order[0]
		d.order = d.order[1:]
		delete(d.set, old)
	}
	d.order = append(d.order, id)
	d.set[id] = struct{}{}
	return false
}
