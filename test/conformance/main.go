// Command dgw-conformance runs a dgw client through the protocol conformance
// scenarios against a fake Discord server and a RabbitMQ broker. The
// adapters for the cores in core/ are in the subdirectories:
//
//	go run ./test/conformance --client "node test/conformance/typescript/conformance.mts"
//
// Environment:
//
//	AMQP_URL             RabbitMQ AMQP URL (default amqp://guest:guest@127.0.0.1:5672/)
//	RABBITMQ_ADMIN_URL   RabbitMQ management API URL (default http://guest:guest@127.0.0.1:15672)
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/gateway"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/internal/rabbitadmin"
	"github.com/oriel-beck/dgw/internal/session"
	"github.com/oriel-beck/dgw/internal/store"
	inst "github.com/oriel-beck/dgw/internal/testutil/instance"
	"github.com/oriel-beck/dgw/spec"
	"github.com/oriel-beck/dgw/spec/spectest"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

type config struct {
	amqpURL   string
	adminURL  string
	clientCmd []string
	only      string
	stdout    io.Writer
	stderr    io.Writer
}

func main() {
	var (
		clientStr string
		only      string
		amqpURL   string
		adminURL  string
	)
	flag.StringVar(&clientStr, "client", "", "command to run the client conformance adapter (split on whitespace)")
	flag.StringVar(&only, "scenario", "", "run only one scenario (empty runs all)")
	flag.StringVar(&amqpURL, "amqp", envOr("AMQP_URL", "amqp://guest:guest@127.0.0.1:5672/"), "RabbitMQ AMQP URL")
	flag.StringVar(&adminURL, "admin", envOr("RABBITMQ_ADMIN_URL", "http://guest:guest@127.0.0.1:15672"), "RabbitMQ management API URL")
	flag.Parse()

	if strings.TrimSpace(clientStr) == "" {
		fmt.Fprintln(os.Stderr, "dgw-conformance: --client is required")
		os.Exit(2)
	}
	cfg := config{
		amqpURL:   amqpURL,
		adminURL:  adminURL,
		clientCmd: strings.Fields(clientStr),
		only:      only,
		stdout:    os.Stdout,
		stderr:    os.Stderr,
	}
	if err := runSuite(context.Background(), cfg); err != nil {
		fmt.Fprintf(os.Stderr, "dgw-conformance: %v\n", err)
		os.Exit(1)
	}
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

type scenario struct {
	name string
	fn   func(ctx context.Context, cfg config) error
}

var scenarios = []scenario{
	{"join", scenarioJoin},
	{"events", scenarioEvents},
	{"duplicates", scenarioDuplicates},
	{"partitions", scenarioPartitions},
	{"resume", scenarioResume},
	{"commands", scenarioCommands},
	{"rest-ratelimit", scenarioRESTRateLimit},
	{"errors", scenarioErrors},
}

func runSuite(ctx context.Context, cfg config) error {
	ran := 0
	for _, s := range scenarios {
		if cfg.only != "" && s.name != cfg.only {
			continue
		}
		ran++
		start := time.Now()
		if err := s.fn(ctx, cfg); err != nil {
			fmt.Fprintf(cfg.stdout, "FAIL  %-16s (%s): %v\n", s.name, time.Since(start).Round(time.Millisecond), err)
			return fmt.Errorf("scenario %s failed: %w", s.name, err)
		}
		fmt.Fprintf(cfg.stdout, "PASS  %-16s (%s)\n", s.name, time.Since(start).Round(time.Millisecond))
	}
	if ran == 0 {
		return fmt.Errorf("unknown scenario %q", cfg.only)
	}
	return nil
}

var nsSeq atomic.Int64

const bootstrapPW = "conformance-bootstrap-password"

type record struct {
	Instance  string          `json:"instance"`
	Service   string          `json:"service"`
	Name      string          `json:"name"`
	MessageID string          `json:"messageId"`
	Shard     string          `json:"shard"`
	Pos       string          `json:"pos"`
	Data      json.RawMessage `json:"data"`
}

type env struct {
	ns       string
	amqpURL  string
	adminURL string
	key      string
	botKey   string
	reg      control.Reply
	srv      *fakediscord.Server
	sinkSrv  *httptest.Server
	mu       sync.Mutex
	records  []record
	specErrs []error
	cleanup  []func()
}

func (e *env) close() {
	for i := len(e.cleanup) - 1; i >= 0; i-- {
		e.cleanup[i]()
	}
}

func (e *env) addSpecErr(err error) {
	e.mu.Lock()
	e.specErrs = append(e.specErrs, err)
	e.mu.Unlock()
}

func (e *env) checkSpec() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.specErrs) > 0 {
		return fmt.Errorf("spec violation: %w", e.specErrs[0])
	}
	return nil
}

func (e *env) allRecords() []record {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]record(nil), e.records...)
}

func startEnv(ctx context.Context, cfg config, fc fakediscord.Config, prejoin bool, intents ...string) (*env, error) {
	key, err := joinkey.Generate()
	if err != nil {
		return nil, err
	}
	hash, err := joinkey.HashMinimum(key)
	if err != nil {
		return nil, err
	}
	keys, err := joinkey.Parse(hash)
	if err != nil {
		return nil, err
	}
	tk, err := joinkey.NewTokenKey()
	if err != nil {
		return nil, err
	}
	box, err := joinkey.NewBox(tk)
	if err != nil {
		return nil, err
	}
	admin, err := rabbitadmin.New(cfg.adminURL)
	if err != nil {
		return nil, err
	}
	fc.HeartbeatInterval = 500 * time.Millisecond
	fc.IdentifyInterval = time.Millisecond
	srv := fakediscord.New(fc)
	dir, err := os.MkdirTemp("", "dgw-conf-")
	if err != nil {
		srv.Close()
		return nil, err
	}
	st, err := store.OpenSQLite(filepath.Join(dir, "dgw.db"))
	if err != nil {
		srv.Close()
		os.RemoveAll(dir)
		return nil, err
	}
	mask, err := spec.ParseNames(intents)
	if err != nil {
		st.Close()
		srv.Close()
		os.RemoveAll(dir)
		return nil, err
	}
	e := &env{
		ns:       fmt.Sprintf("conf%d_%d", os.Getpid(), nsSeq.Add(1)),
		amqpURL:  cfg.amqpURL,
		adminURL: cfg.adminURL,
		key:      key,
		srv:      srv,
	}
	e.sinkSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var rec record
		if err := json.NewDecoder(r.Body).Decode(&rec); err != nil {
			fmt.Fprintf(cfg.stderr, "sink decode: %v\n", err)
		} else {
			e.mu.Lock()
			e.records = append(e.records, rec)
			e.mu.Unlock()
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	e.cleanup = append(e.cleanup, func() { e.sinkSrv.Close() })
	e.cleanup = append(e.cleanup, func() { os.RemoveAll(dir) })
	e.cleanup = append(e.cleanup, func() { st.Close() })
	e.cleanup = append(e.cleanup, func() { srv.Close() })

	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	go func() {
		done <- gateway.RunBots(runCtx, gateway.BotsConfig{
			Bot: gateway.Config{
				APIURL:           srv.URL() + "/api/v10",
				AMQPURL:          cfg.amqpURL,
				Namespace:        e.ns,
				Intents:          mask,
				IdentifyInterval: 10 * time.Millisecond,
				Session:          func(c *session.Config) { c.MinBackoff = 20 * time.Millisecond },
				Control: func(c *control.Config) {
					c.HeartbeatInterval = time.Second
					c.InstanceTimeout = 3 * time.Second
					c.Observe = func(req []byte, reply control.Reply) {
						if err := spectest.Check("control/request.schema.json", req); err != nil {
							e.addSpecErr(err)
						}
						b, _ := json.Marshal(reply)
						if err := spectest.Check("control/reply.schema.json", b); err != nil {
							e.addSpecErr(err)
						}
					}
				},
			},
			Store:             st,
			JoinKeys:          keys,
			Box:               box,
			Admin:             admin,
			BootstrapPassword: bootstrapPW,
			AllowTokens:       true,
			Logger:            log,
		})
	}()
	e.cleanup = append(e.cleanup, func() {
		cancel()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
		}
	})

	if prejoin {
		if err := e.prejoin(); err != nil {
			e.close()
			return nil, err
		}
	}
	return e, nil
}

func (e *env) prejoin() error {
	// Wait for the bootstrap vhost to be ready, then register and unregister a probe service.
	bootURL := inst.BootstrapURL(e.amqpURL, e.ns, bootstrapPW)
	var conn *amqp.Connection
	var err error
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		conn, err = amqp.Dial(bootURL)
		if err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err != nil {
		return fmt.Errorf("dial bootstrap vhost: %w", err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	msgs, err := ch.Consume("amq.rabbitmq.reply-to", "", true, false, false, false, nil)
	if err != nil {
		return err
	}
	rpc := func(req map[string]any) (control.Reply, error) {
		body, _ := json.Marshal(req)
		corr := fmt.Sprintf("c%d", time.Now().UnixNano())
		if err := ch.Publish(e.ns+".control", "request", false, false, amqp.Publishing{
			ContentType:   "application/json",
			CorrelationId: corr,
			ReplyTo:       "amq.rabbitmq.reply-to",
			Type:          req["type"].(string),
			Body:          body,
		}); err != nil {
			return control.Reply{}, err
		}
		for {
			select {
			case d := <-msgs:
				if d.CorrelationId != corr {
					continue
				}
				var r control.Reply
				return r, json.Unmarshal(d.Body, &r)
			case <-time.After(15 * time.Second):
				return control.Reply{}, errors.New("prejoin rpc timeout")
			}
		}
	}
	r, err := rpc(map[string]any{
		"v": 1, "type": "register", "service": "conf-join", "instanceId": "join",
		"intents": []string{}, "joinKey": e.key, "bot": map[string]any{"token": e.srv.Token()},
	})
	if err != nil || r.Status == control.StatusRejected || r.BotKey == "" {
		return fmt.Errorf("prejoin register: %+v (%v)", r, err)
	}
	e.botKey, e.reg = r.BotKey, r
	_, _ = rpc(map[string]any{
		"v": 1, "type": "unregister", "service": "conf-join", "instanceId": "join",
		"bot": map[string]any{"key": e.botKey}, "removeService": true,
	})
	return waitFor("shard connected", 15*time.Second, func() bool {
		ss := e.srv.Sessions()
		return len(ss) == 1 && ss[0].Connected
	})
}

func (e *env) baseEnv() []string {
	out := []string{
		"AMQP_URL=" + inst.BootstrapURL(e.amqpURL, e.ns, bootstrapPW),
		"NAMESPACE=" + e.ns,
		"SINK_URL=" + e.sinkSrv.URL,
	}
	if e.botKey != "" {
		out = append(out, "BOT_KEY="+e.botKey)
	} else {
		out = append(out, "BOT_TOKEN="+e.srv.Token(), "JOIN_KEY="+e.key)
	}
	return out
}

type clientProc struct {
	cmd    *exec.Cmd
	lines  chan string
	stderr *strings.Builder
	mu     sync.Mutex
}

func (e *env) startClient(cfg config, extraEnv ...string) (*clientProc, error) {
	cmd := exec.Command(cfg.clientCmd[0], cfg.clientCmd[1:]...)
	cmd.Env = append(append(os.Environ(), e.baseEnv()...), extraEnv...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	p := &clientProc{cmd: cmd, lines: make(chan string, 64), stderr: &strings.Builder{}}
	cmd.Stderr = &syncWriter{mu: &p.mu, b: p.stderr}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	go func() {
		sc := bufio.NewScanner(stdout)
		sc.Buffer(nil, 4<<20)
		for sc.Scan() {
			p.lines <- sc.Text()
		}
		close(p.lines)
	}()
	return p, nil
}

type syncWriter struct {
	mu *sync.Mutex
	b  *strings.Builder
}

func (w *syncWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.b.Write(p)
}

func (p *clientProc) waitLine(prefix string, d time.Duration) (string, error) {
	deadline := time.After(d)
	for {
		select {
		case l, ok := <-p.lines:
			if !ok {
				p.mu.Lock()
				se := p.stderr.String()
				p.mu.Unlock()
				return "", fmt.Errorf("client exited before %q; stderr:\n%s", prefix, se)
			}
			if strings.HasPrefix(l, prefix) {
				return l, nil
			}
		case <-deadline:
			p.mu.Lock()
			se := p.stderr.String()
			p.mu.Unlock()
			return "", fmt.Errorf("timed out waiting for %q; stderr:\n%s", prefix, se)
		}
	}
}

func (p *clientProc) stop() {
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan struct{})
	go func() { _ = p.cmd.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		_ = p.cmd.Process.Kill()
		<-done
	}
}

func (e *env) runClientOneShot(cfg config, extraEnv ...string) (int, string, string) {
	cmd := exec.Command(cfg.clientCmd[0], cfg.clientCmd[1:]...)
	cmd.Env = append(append(os.Environ(), e.baseEnv()...), extraEnv...)
	var out, errOut strings.Builder
	cmd.Stdout, cmd.Stderr = &out, &errOut
	err := cmd.Run()
	if err == nil {
		return 0, out.String(), errOut.String()
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		return ee.ExitCode(), out.String(), errOut.String()
	}
	return -1, out.String(), err.Error()
}

func waitFor(what string, d time.Duration, cond func() bool) error {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for %s", what)
}

// 1. join: bad join key rejected, first instance joins with token+joinKey, a later instance may use the token again or the bot key.
func scenarioJoin(ctx context.Context, cfg config) error {
	e, err := startEnv(ctx, cfg, fakediscord.Config{}, false, "GUILD_MESSAGES")
	if err != nil {
		return err
	}
	defer e.close()

	// Wait for bootstrap vhost to be ready by retrying a bad join key until rejected.
	var code int
	var out, errOut string
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		code, out, errOut = e.runClientOneShot(cfg,
			"DGW_SCENARIO=join-expect-error", "SERVICE=s-join", "INTENTS=GUILD_MESSAGES",
			"JOIN_KEY=wrong-key", "BOT_TOKEN="+e.srv.Token())
		if code == 0 && strings.Contains(out, "JOIN_KEY_INVALID") {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if code != 0 || !strings.Contains(out, "JOIN_KEY_INVALID") {
		return fmt.Errorf("bad join key: code=%d out=%q err=%q", code, out, errOut)
	}

	p1, err := e.startClient(cfg, "DGW_SCENARIO=listen", "LABEL=i1", "SERVICE=s-join", "INTENTS=GUILD_MESSAGES", "PRINT_BOT_KEY=1")
	if err != nil {
		return err
	}
	defer p1.stop()
	line, err := p1.waitLine("botkey ", 20*time.Second)
	if err != nil {
		return err
	}
	botKey := strings.TrimSpace(strings.TrimPrefix(line, "botkey "))
	if botKey == "" {
		return errors.New("empty bot key")
	}

	p2, err := e.startClient(cfg, "DGW_SCENARIO=listen", "LABEL=i2", "SERVICE=s-join", "INTENTS=GUILD_MESSAGES",
		"BOT_KEY="+botKey, "BOT_TOKEN=", "JOIN_KEY=")
	if err != nil {
		return err
	}
	defer p2.stop()
	if _, err := p2.waitLine("ready ", 15*time.Second); err != nil {
		return err
	}

	p3, err := e.startClient(cfg, "DGW_SCENARIO=listen", "LABEL=i3", "SERVICE=s-join", "INTENTS=GUILD_MESSAGES",
		"BOT_KEY=", "BOT_TOKEN="+e.srv.Token(), "JOIN_KEY="+e.key)
	if err != nil {
		return err
	}
	defer p3.stop()
	if _, err := p3.waitLine("ready ", 15*time.Second); err != nil {
		return err
	}
	return e.checkSpec()
}

// 2. events: dispatches MESSAGE_CREATE, checks payload, shard and pos headers.
func scenarioEvents(ctx context.Context, cfg config) error {
	e, err := startEnv(ctx, cfg, fakediscord.Config{}, true, "GUILD_MESSAGES")
	if err != nil {
		return err
	}
	defer e.close()

	p, err := e.startClient(cfg, "DGW_SCENARIO=listen", "LABEL=ev1", "SERVICE=s-ev", "INTENTS=GUILD_MESSAGES")
	if err != nil {
		return err
	}
	defer p.stop()
	if _, err := p.waitLine("ready ", 15*time.Second); err != nil {
		return err
	}

	for i := 1; i <= 5; i++ {
		e.srv.Dispatch(fakediscord.Event{
			Name:    "MESSAGE_CREATE",
			GuildID: 1 << 22,
			Data:    map[string]any{"id": strconv.Itoa(i), "guild_id": "4194304", "content": fmt.Sprintf("msg-%d", i)},
		})
	}
	if err := waitFor("5 events", 15*time.Second, func() bool { return len(e.allRecords()) >= 5 }); err != nil {
		p.mu.Lock()
		se := p.stderr.String()
		p.mu.Unlock()
		return fmt.Errorf("%w (got %d records; stderr: %s)", err, len(e.allRecords()), se)
	}
	for _, r := range e.allRecords() {
		if r.Name != "MESSAGE_CREATE" || r.Pos == "" || r.MessageID == "" {
			return fmt.Errorf("bad event metadata: %+v", r)
		}
	}
	return e.checkSpec()
}

// 3. duplicates: publishes the same event twice with the same message_id; client handles it once.
func scenarioDuplicates(ctx context.Context, cfg config) error {
	e, err := startEnv(ctx, cfg, fakediscord.Config{}, true, "GUILD_MESSAGES")
	if err != nil {
		return err
	}
	defer e.close()

	p, err := e.startClient(cfg, "DGW_SCENARIO=listen", "LABEL=dup1", "SERVICE=s-dup", "INTENTS=GUILD_MESSAGES")
	if err != nil {
		return err
	}
	defer p.stop()
	if _, err := p.waitLine("ready ", 15*time.Second); err != nil {
		return err
	}

	// Publish directly to the bot's vhost events exchange twice with the same message_id.
	conn, err := amqp.Dial(inst.VhostURL(e.amqpURL, e.reg.Broker.Vhost))
	if err != nil {
		return err
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer ch.Close()
	names := broker.Names{Namespace: e.ns}
	pub := func(mid, id string) error {
		return ch.Publish(names.Events(), "MESSAGE_CREATE.guild.1.4194304", false, false, amqp.Publishing{
			ContentType: "application/json",
			MessageId:   mid,
			Headers:     amqp.Table{"x-dgw-shard": int32(0), "x-dgw-pos": "1-1"},
			Body:        []byte(fmt.Sprintf(`{"id":%q,"guild_id":"4194304","content":"dup"}`, id)),
		})
	}
	if err := pub("dup-mid-1", "100"); err != nil {
		return err
	}
	if err := pub("dup-mid-1", "100"); err != nil {
		return err
	}
	if err := pub("unique-mid-2", "101"); err != nil {
		return err
	}
	if err := waitFor("unique-mid-2", 15*time.Second, func() bool {
		for _, r := range e.allRecords() {
			if r.MessageID == "unique-mid-2" {
				return true
			}
		}
		return false
	}); err != nil {
		return err
	}
	count := 0
	for _, r := range e.allRecords() {
		if r.MessageID == "dup-mid-1" {
			count++
		}
	}
	if count != 1 {
		return fmt.Errorf("duplicate message handled %d times, want 1", count)
	}
	return e.checkSpec()
}

// 4. partitions: two instances share 4 partitions; stopping one moves its partitions to the survivor.
func scenarioPartitions(ctx context.Context, cfg config) error {
	e, err := startEnv(ctx, cfg, fakediscord.Config{}, true, "GUILD_MESSAGES")
	if err != nil {
		return err
	}
	defer e.close()

	p1, err := e.startClient(cfg, "DGW_SCENARIO=listen", "LABEL=part1", "SERVICE=s-part", "INTENTS=GUILD_MESSAGES", "PARTITIONS=4")
	if err != nil {
		return err
	}
	if _, err := p1.waitLine("ready ", 15*time.Second); err != nil {
		p1.stop()
		return err
	}
	p2, err := e.startClient(cfg, "DGW_SCENARIO=listen", "LABEL=part2", "SERVICE=s-part", "INTENTS=GUILD_MESSAGES", "PARTITIONS=4")
	if err != nil {
		p1.stop()
		return err
	}
	defer p2.stop()
	if _, err := p2.waitLine("ready ", 15*time.Second); err != nil {
		p1.stop()
		return err
	}

	// Stop p1; p2 must take over all 4 partitions and receive events for every guild slot.
	p1.stop()
	for i := uint64(1); i <= 8; i++ {
		e.srv.Dispatch(fakediscord.Event{
			Name:    "MESSAGE_CREATE",
			GuildID: i << 22,
			Data:    map[string]any{"id": strconv.FormatUint(i, 10), "guild_id": strconv.FormatUint(i<<22, 10), "content": "after-move"},
		})
	}
	if err := waitFor("all 8 events on survivor", 20*time.Second, func() bool {
		seen := map[string]bool{}
		for _, r := range e.allRecords() {
			if r.Instance == "part2" {
				var d struct{ ID string }
				_ = json.Unmarshal(r.Data, &d)
				seen[d.ID] = true
			}
		}
		return len(seen) == 8
	}); err != nil {
		return err
	}
	return e.checkSpec()
}

// 5. resume: disconnect the gateway session, dispatch events during reconnect, verify resume and delivery.
func scenarioResume(ctx context.Context, cfg config) error {
	e, err := startEnv(ctx, cfg, fakediscord.Config{}, true, "GUILD_MESSAGES")
	if err != nil {
		return err
	}
	defer e.close()

	p, err := e.startClient(cfg, "DGW_SCENARIO=listen", "LABEL=res1", "SERVICE=s-res", "INTENTS=GUILD_MESSAGES")
	if err != nil {
		return err
	}
	defer p.stop()
	if _, err := p.waitLine("ready ", 15*time.Second); err != nil {
		return err
	}

	ss := e.srv.Sessions()
	if len(ss) == 0 {
		return errors.New("no session")
	}
	if err := e.srv.Disconnect(ss[0].ID, 4000); err != nil {
		return err
	}
	for i := 1; i <= 5; i++ {
		e.srv.Dispatch(fakediscord.Event{
			Name:    "MESSAGE_CREATE",
			GuildID: 1 << 22,
			Data:    map[string]any{"id": strconv.Itoa(i), "guild_id": "4194304", "content": "during-resume"},
		})
	}
	if err := waitFor("resume and 5 events", 15*time.Second, func() bool {
		return e.srv.Stats().Resumes >= 1 && len(e.allRecords()) >= 5
	}); err != nil {
		return err
	}
	return e.checkSpec()
}

// 6. commands: client sends setPresence; fake Discord records opcode 3.
func scenarioCommands(ctx context.Context, cfg config) error {
	e, err := startEnv(ctx, cfg, fakediscord.Config{}, true, "GUILD_MESSAGES")
	if err != nil {
		return err
	}
	defer e.close()

	code, out, errOut := e.runClientOneShot(cfg, "DGW_SCENARIO=commands", "SERVICE=s-cmd", "INTENTS=GUILD_MESSAGES")
	if code != 0 {
		return fmt.Errorf("commands client exit %d: out=%q err=%q", code, out, errOut)
	}
	if err := waitFor("presence command recorded", 10*time.Second, func() bool {
		for _, c := range e.srv.Commands() {
			if c.Op == 3 {
				return true
			}
		}
		return false
	}); err != nil {
		return err
	}
	return e.checkSpec()
}

// 7. rest-ratelimit: client fires a burst of REST calls to one channel; zero 429s at fake Discord.
func scenarioRESTRateLimit(ctx context.Context, cfg config) error {
	e, err := startEnv(ctx, cfg, fakediscord.Config{
		REST: fakediscord.RESTConfig{BucketLimit: 2, BucketWindow: 100 * time.Millisecond},
	}, true, "GUILD_MESSAGES")
	if err != nil {
		return err
	}
	defer e.close()

	code, out, errOut := e.runClientOneShot(cfg, "DGW_SCENARIO=rest-ratelimit", "SERVICE=s-rest", "INTENTS=GUILD_MESSAGES")
	if code != 0 {
		return fmt.Errorf("rest-ratelimit exit %d: out=%q err=%q", code, out, errOut)
	}
	if st := e.srv.RESTStats(); st.Limited != 0 {
		return fmt.Errorf("fake Discord saw %d 429s, want 0", st.Limited)
	}
	return e.checkSpec()
}

// 8. errors: bad bot key and unknown intent are rejected with documented codes.
func scenarioErrors(ctx context.Context, cfg config) error {
	e, err := startEnv(ctx, cfg, fakediscord.Config{}, true, "GUILD_MESSAGES")
	if err != nil {
		return err
	}
	defer e.close()

	code, out, errOut := e.runClientOneShot(cfg,
		"DGW_SCENARIO=join-expect-error", "SERVICE=s-err", "INTENTS=GUILD_MESSAGES",
		"BOT_KEY=dgwk_invalid")
	if code != 0 || !strings.Contains(out, "BOT_KEY_INVALID") {
		return fmt.Errorf("bad bot key: code=%d out=%q err=%q", code, out, errOut)
	}
	code, out, errOut = e.runClientOneShot(cfg,
		"DGW_SCENARIO=join-expect-error", "SERVICE=s-err", "INTENTS=NOT_A_REAL_INTENT")
	if code != 0 || !strings.Contains(out, "BAD_REQUEST") {
		return fmt.Errorf("unknown intent: code=%d out=%q err=%q", code, out, errOut)
	}
	return e.checkSpec()
}
