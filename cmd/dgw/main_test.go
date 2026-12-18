package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/internal/testutil"
	"github.com/oriel-beck/dgw/internal/testutil/instance"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

var rabbit *testutil.Rabbit

func TestMain(m *testing.M) { testutil.RunWithRabbit(m, &rabbit) }

func TestUsage(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run(nil, &out, &errOut); code != 2 || !strings.Contains(errOut.String(), "usage") {
		t.Fatalf("code %d, stderr %s", code, errOut.String())
	}
	if code := run([]string{"version"}, &out, &errOut); code != 0 || !strings.HasPrefix(out.String(), "dgw ") {
		t.Fatalf("code %d, stdout %s", code, out.String())
	}
}

// syncBuffer is a bytes.Buffer safe for the process's output goroutine.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}
func (s *syncBuffer) String() string { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

var (
	buildOnce sync.Once
	binPath   string
	buildErr  error
)

// build compiles the binary once, with the race detector and the test-only
// crash hook (crash_dgwtest.go).
func build(t *testing.T) string {
	t.Helper()
	buildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "dgw-bin")
		if err != nil {
			buildErr = err
			return
		}
		binPath = filepath.Join(dir, "dgw")
		if out, err := exec.Command("go", "build", "-race", "-tags", "dgwtest", "-o", binPath, ".").CombinedOutput(); err != nil {
			buildErr = fmt.Errorf("build: %v\n%s", err, out)
		}
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	return binPath
}

const (
	token       = "super-secret-token-value"
	bootstrapPW = "bootstrap-password-value"
	appID       = 1000 // the fake server's default
)

var (
	keyOnce               sync.Once
	joinKey, joinHash, tk string
)

// joinSettings are a join key, its hash and a TOKEN_KEY, made once.
func joinSettings(t *testing.T) (key, hash, tokenKey string) {
	keyOnce.Do(func() {
		joinKey, _ = joinkey.Generate()
		joinHash, _ = joinkey.HashMinimum(joinKey)
		tk, _ = joinkey.NewTokenKey()
	})
	if joinHash == "" {
		t.Fatal("making the join key failed")
	}
	return joinKey, joinHash, tk
}

// harness runs the binary against the fake server and RabbitMQ and collects
// the published events by their "id".
type harness struct {
	t   *testing.T
	bin string
	srv *fakediscord.Server
	env []string
	out syncBuffer
	ns  string
	// reg is the reply to the instance's register, once joined.
	reg control.Reply

	mu   sync.Mutex
	seen map[string][]string // event id -> message_ids, in arrival order
	keys map[string]string   // event id -> routing key
}

func newHarness(t *testing.T, ns string) *harness {
	return newHarnessWith(t, ns, fakediscord.Config{})
}

// newHarnessWith runs the fake server with fc (token and identify interval
// are set here).
func newHarnessWith(t *testing.T, ns string, fc fakediscord.Config) *harness {
	testutil.NeedRabbit(t, rabbit)
	h := &harness{t: t, bin: build(t), ns: ns, seen: map[string][]string{}, keys: map[string]string{}}
	fc.Token, fc.IdentifyInterval = token, time.Millisecond
	h.srv = fakediscord.New(fc)
	t.Cleanup(h.srv.Close)

	_, hash, tokenKey := joinSettings(t)
	h.env = append(os.Environ(),
		"JOIN_KEY_HASH="+hash, "TOKEN_KEY="+tokenKey, "BOOTSTRAP_PASSWORD="+bootstrapPW,
		"AMQP_URL="+rabbit.URL, "RABBITMQ_ADMIN_URL="+rabbit.AdminURL, "NAMESPACE="+ns,
		"DISCORD_API_URL="+h.srv.URL()+"/api/v10", "INTENTS=GUILD_MESSAGES,MESSAGE_CONTENT",
		"LOG_LEVEL=debug", "SQLITE_PATH="+filepath.Join(t.TempDir(), "dgw.db"), "REST_LISTEN=127.0.0.1:0")
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("dgw output:\n%s", h.out.String())
		}
	})
	return h
}

// start runs the binary and waits until its session is connected. The
// first start also joins the bot: an instance registers with the token
// and the join key, and the harness starts collecting the bot's events.
func (h *harness) start() *exec.Cmd {
	h.t.Helper()
	cmd := h.launch()
	if h.reg.ApplicationID == "" {
		h.join()
	}
	h.waitFor("a connected session", func() bool {
		for _, s := range h.srv.Sessions() {
			if s.Connected {
				return true
			}
		}
		return false
	})
	if n := h.srv.Stats().Identifies; n != 1 {
		h.t.Fatalf("%d logins; a restart must resume the saved session", n)
	}
	return cmd
}

// join registers an instance, as a bot's first instance does, and
// consumes every event of the bot's vhost.
func (h *harness) join() {
	t := h.t
	t.Helper()
	key, _, _ := joinSettings(t)
	c := instance.Dial(t, instance.BootstrapURL(rabbit.URL, h.ns, bootstrapPW),
		instance.VhostURL(rabbit.URL, h.ns+"-bootstrap"), h.ns, token, key)
	h.reg = c.Register("test", "i1", "GUILD_MESSAGES")
	if h.reg.Status == control.StatusRejected || h.reg.ApplicationID != strconv.Itoa(appID) || h.reg.Broker == nil {
		t.Fatalf("register: %+v", h.reg)
	}
	// dgw's own login (guest) can bind a queue in the bot's vhost.
	conn, err := amqp.Dial(instance.VhostURL(rabbit.URL, h.reg.Broker.Vhost))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	names := broker.Names{Namespace: h.ns}
	q, err := ch.QueueDeclare("", false, true, true, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := ch.QueueBind(q.Name, "#", names.Events(), false, nil); err != nil {
		t.Fatal(err)
	}
	msgs, err := ch.Consume(q.Name, "", true, true, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for d := range msgs {
			var ev struct {
				ID string `json:"id"`
			}
			_ = json.Unmarshal(d.Body, &ev)
			h.mu.Lock()
			h.seen[ev.ID] = append(h.seen[ev.ID], d.MessageId)
			h.keys[ev.ID] = d.RoutingKey
			h.mu.Unlock()
		}
	}()
}

// launch runs the binary with extra environment variables.
func (h *harness) launch(env ...string) *exec.Cmd {
	h.t.Helper()
	return h.launchCmd("all", env...)
}

// launchCmd runs dgw <command> with extra environment variables.
func (h *harness) launchCmd(command string, env ...string) *exec.Cmd {
	h.t.Helper()
	cmd := exec.Command(h.bin, command)
	cmd.Env = append(append([]string(nil), h.env...), env...)
	cmd.Stdout, cmd.Stderr = &h.out, &h.out
	if err := cmd.Start(); err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	return cmd
}

// stop sends sig and waits for the exit.
func (h *harness) stop(cmd *exec.Cmd, sig os.Signal) error {
	h.t.Helper()
	_ = cmd.Process.Signal(sig)
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		return err
	case <-time.After(30 * time.Second):
		h.t.Fatalf("dgw did not stop on %v", sig)
		return nil
	}
}

func (h *harness) dispatch(from, to int) {
	for i := from; i <= to; i++ {
		id := strconv.Itoa(i)
		h.srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: 1 << 22,
			Data: map[string]any{"id": id, "guild_id": "4194304", "content": "m" + id}})
	}
}

// waitAll waits until events 1..n have all arrived.
func (h *harness) waitAll(n int) {
	h.t.Helper()
	h.waitFor(fmt.Sprintf("events 1..%d", n), func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		for i := 1; i <= n; i++ {
			if len(h.seen[strconv.Itoa(i)]) == 0 {
				return false
			}
		}
		return true
	})
}

func (h *harness) waitFor(what string, cond func() bool) {
	h.t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			h.t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// duplicates checks that repeats of an event kept its message_id and
// returns how many repeats there were.
func (h *harness) duplicates() int {
	h.t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for id, mids := range h.seen {
		for _, m := range mids[1:] {
			if m != mids[0] {
				h.t.Errorf("event %s arrived as %q and %q", id, mids[0], m)
			}
		}
		n += len(mids) - 1
	}
	return n
}

// The milestone 4 check, with the real binary: a clean restart resumes with
// no login and no lost event, including events sent while it was down. The
// token is never printed.
func TestCleanRestart(t *testing.T) {
	h := newHarness(t, "restart")
	cmd := h.start()
	h.dispatch(1, 100)
	h.waitAll(100)
	h.mu.Lock()
	key := h.keys["1"]
	h.mu.Unlock()
	if key != "MESSAGE_CREATE.guild.1.4194304" {
		t.Fatalf("routing key %s", key)
	}
	if err := h.stop(cmd, syscall.SIGTERM); err != nil {
		t.Fatalf("exit: %v", err)
	}
	// A clean stop keeps the session resumable (closed with 4200).
	if s := h.srv.Sessions()[0]; !s.Resumable || h.srv.Stats().BadCloses != 0 {
		t.Fatalf("session after SIGTERM: %+v", s)
	}

	h.dispatch(101, 200) // while dgw is down
	cmd = h.start()
	h.dispatch(201, 300)
	h.waitAll(300)
	if err := h.stop(cmd, syscall.SIGTERM); err != nil {
		t.Fatalf("exit: %v", err)
	}
	st := h.srv.Stats()
	if st.Identifies != 1 || st.Resumes != 1 || st.FailedResumes != 0 {
		t.Fatalf("identifies %d, resumes %d, failed resumes %d", st.Identifies, st.Resumes, st.FailedResumes)
	}
	if d := h.duplicates(); d != 0 {
		t.Errorf("%d repeats after a clean restart; want none", d)
	}
	k, _, _ := joinSettings(t)
	for _, s := range []string{token, k, bootstrapPW, h.reg.Broker.Password, h.reg.BotKey} {
		if strings.Contains(h.out.String(), s) {
			t.Fatalf("%q printed", s)
		}
	}

	// dgw bot-key prints the key the register reply gave.
	bk := exec.Command(h.bin, "bot-key")
	bk.Env = h.env
	out, err := bk.CombinedOutput()
	if err != nil || h.reg.BotKey == "" || !strings.Contains(string(out), "  "+h.reg.BotKey+"\n") {
		t.Fatalf("dgw bot-key: %v\n%s", err, out)
	}
	bk = exec.Command(h.bin, "bot-key", "--app", "999")
	bk.Env = h.env
	if out, err := bk.CombinedOutput(); err == nil || !strings.Contains(string(out), "no key yet") {
		t.Fatalf("dgw bot-key for an unknown bot: %v\n%s", err, out)
	}
}

// The milestone 4 check: kill -9 during traffic loses nothing, and repeats
// keep their message_id.
func TestKill9(t *testing.T) {
	const total = 3000
	h := newHarness(t, "kill9")
	cmd := h.start()

	sent := make(chan struct{})
	go func() {
		defer close(sent)
		for i := 1; i <= total; i += 10 {
			h.dispatch(i, i+9)
			time.Sleep(2 * time.Millisecond)
		}
	}()
	// Kill right after the first event (just after the login) and again in
	// the middle of the traffic.
	for _, after := range []int{1, total / 3} {
		h.waitFor("traffic", func() bool {
			h.mu.Lock()
			defer h.mu.Unlock()
			return len(h.seen) >= after
		})
		_ = h.stop(cmd, syscall.SIGKILL)
		cmd = h.start()
	}
	<-sent
	h.waitAll(total)
	if err := h.stop(cmd, syscall.SIGTERM); err != nil {
		t.Fatalf("exit: %v", err)
	}
	st := h.srv.Stats()
	if st.Identifies != 1 || st.Resumes != 2 {
		t.Fatalf("identifies %d, resumes %d", st.Identifies, st.Resumes)
	}
	t.Logf("%d events, %d repeats after kill -9", total, h.duplicates())
}
