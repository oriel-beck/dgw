//go:build load

package load

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/internal/testutil"
	"github.com/oriel-beck/dgw/internal/testutil/instance"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

var (
	flagMode     = flag.String("load.mode", "standalone", "standalone (dgw all) or cluster (rest, control and one measured gateway worker)")
	flagShards   = flag.Int("load.shards", 200, "shards (the fake server recommends this many)")
	flagGuilds   = flag.Int("load.guilds", 5, "guilds per shard")
	flagRate     = flag.Int("load.rate", 2000, "events per second, spread over the shards")
	flagDuration = flag.Duration("load.duration", 60*time.Second, "how long to measure")
	flagMix      = flag.String("load.mix", "messages", "messages, presence (PRESENCE_UPDATE only) or mixed (half each)")
	flagCPUs     = flag.String("load.cpus", "0-3", "CPUs for the measured dgw process (taskset -c); empty: no pinning")
	flagProcs    = flag.Int("load.gomaxprocs", 4, "GOMAXPROCS of the measured dgw process; 0: Go's default")
	flagOut      = flag.String("load.out", "", "append the result as one JSON line to this file")
	flagPprof    = flag.String("load.pprof", "", "serve pprof from the measured process on this address, and save a heap profile at the end to heap.pprof here")
)

var rabbit *testutil.Rabbit

func TestMain(m *testing.M) { testutil.RunWithRabbit(m, &rabbit) }

const (
	token       = "load-test-bot-token-value"
	bootstrapPW = "load-bootstrap-password"
	appID       = 1000 // the fake server's default
)

// Result is one measured run.
type Result struct {
	Mode       string  `json:"mode"`
	Mix        string  `json:"mix"`
	Shards     int     `json:"shards"`
	Guilds     int     `json:"guilds"`
	CPUs       string  `json:"cpus"`
	GOMAXPROCS int     `json:"gomaxprocs"`
	Target     int     `json:"target_per_sec"`
	Sent       int64   `json:"sent"`
	Received   int64   `json:"received"`
	Seconds    float64 `json:"seconds"`
	PerSec     float64 `json:"received_per_sec"`
	P50ms      float64 `json:"p50_ms"`
	P99ms      float64 `json:"p99_ms"`
	MaxMs      float64 `json:"max_ms"`
	CPUCores   float64 `json:"cpu_cores"` // the measured process's CPU time / wall time
	RSSMB      float64 `json:"rss_mb"`    // at the end
	PeakRSSMB  float64 `json:"peak_rss_mb"`
	StartupSec float64 `json:"startup_sec"` // until every shard was connected
	At         string  `json:"at"`
}

// TestLoad runs dgw against the fake server with generated traffic and
// reports throughput, end-to-end latency (fake server to consumer), and
// the measured process's CPU and memory.
func TestLoad(t *testing.T) {
	testutil.NeedRabbit(t, rabbit)
	r := run(t, config{mode: *flagMode, shards: *flagShards, guilds: *flagGuilds, rate: *flagRate,
		duration: *flagDuration, mix: *flagMix, cpus: *flagCPUs, procs: *flagProcs})
	b, _ := json.Marshal(r)
	t.Logf("result: %s", b)
	t.Logf("%s %s, %d shards: %.0f events/s (target %d), latency p50 %.1f ms p99 %.1f ms max %.1f ms, %.2f cores, RSS %.0f MB (peak %.0f MB), startup %.1fs",
		r.Mode, r.Mix, r.Shards, r.PerSec, r.Target, r.P50ms, r.P99ms, r.MaxMs, r.CPUCores, r.RSSMB, r.PeakRSSMB, r.StartupSec)
	if *flagOut != "" {
		f, err := os.OpenFile(*flagOut, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = f.Write(append(b, '\n'))
		_ = f.Close()
	}
	if r.Received < r.Sent {
		t.Errorf("%d of %d events never arrived", r.Sent-r.Received, r.Sent)
	}
}

type config struct {
	mode           string
	shards, guilds int
	rate           int
	duration       time.Duration
	mix            string
	cpus           string
	procs          int
}

func run(t *testing.T, cfg config) Result {
	bin := build(t)
	var guilds []fakediscord.Guild
	for i := range cfg.shards * cfg.guilds {
		guilds = append(guilds, fakediscord.Guild{ID: guildID(i)})
	}
	srv := fakediscord.New(fakediscord.Config{Token: token, Shards: cfg.shards, MaxConcurrency: 16,
		IdentifyInterval: time.Millisecond, Guilds: guilds, ReplayBuffer: 5000, SessionStartTotal: 100000})
	t.Cleanup(srv.Close)

	ns := fmt.Sprintf("load%d", time.Now().UnixNano()%1e6)
	key, _ := joinkey.Generate()
	hash, _ := joinkey.HashMinimum(key)
	tokenKey, _ := joinkey.NewTokenKey()
	env := append(os.Environ(),
		"JOIN_KEY_HASH="+hash, "TOKEN_KEY="+tokenKey, "BOOTSTRAP_PASSWORD="+bootstrapPW,
		"AMQP_URL="+rabbit.URL, "RABBITMQ_ADMIN_URL="+rabbit.AdminURL, "NAMESPACE="+ns,
		"DISCORD_API_URL="+srv.URL()+"/api/v10", "LOG_LEVEL=warn",
		"SQLITE_PATH="+filepath.Join(t.TempDir(), "dgw.db"), "REST_LISTEN=127.0.0.1:0",
		"DGW_TEST_IDENTIFY_INTERVAL=20ms")
	var logs syncBuffer
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("dgw output:\n%s", logs.String())
		}
	})
	launch := func(measured bool, args []string, extra ...string) *exec.Cmd {
		var cmd *exec.Cmd
		if measured && cfg.cpus != "" {
			cmd = exec.Command("taskset", append([]string{"-c", cfg.cpus, bin}, args...)...)
		} else {
			cmd = exec.Command(bin, args...)
		}
		cmd.Env = append(append([]string(nil), env...), extra...)
		if measured && *flagPprof != "" {
			cmd.Env = append(cmd.Env, "DGW_TEST_PPROF="+*flagPprof)
		}
		if measured && cfg.procs > 0 {
			cmd.Env = append(cmd.Env, "GOMAXPROCS="+strconv.Itoa(cfg.procs))
		}
		cmd.Stdout, cmd.Stderr = &logs, &logs
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
		return cmd
	}

	var measured *exec.Cmd
	switch cfg.mode {
	case "standalone":
		measured = launch(true, []string{"all"})
	case "cluster":
		db := testutil.NewPostgresDB(t)
		rest := freeAddr(t)
		env = append(env, "DATABASE_URL="+db.URL(), "REDIS_URL="+testutil.RedisURL(t)+"/9",
			"REST_URL=http://"+rest+"/api/v10")
		launch(false, []string{"rest"}, "DGW_ID=r1", "REST_LISTEN="+rest)
		launch(false, []string{"control"}, "DGW_ID=c1")
		measured = launch(true, []string{"gateway"}, "DGW_ID=w1")
	default:
		t.Fatalf("unknown -load.mode %q", cfg.mode)
	}

	// Join: the bot's instance registers with every intent the traffic
	// needs and consumes its own queue, as a bot would.
	began := time.Now()
	ic := instance.Dial(t, instance.BootstrapURL(rabbit.URL, ns, bootstrapPW),
		instance.VhostURL(rabbit.URL, ns+"-bootstrap"), ns, token, key)
	reg := ic.Register("load", "i1", "GUILDS", "GUILD_MESSAGES", "MESSAGE_CONTENT", "GUILD_PRESENCES")
	if reg.Status == control.StatusRejected || reg.Broker == nil || len(reg.Queues) == 0 {
		t.Fatalf("register: %+v", reg)
	}
	waitFor(t, 10*time.Minute, "every shard connected with the traffic's intents", func() bool {
		n := 0
		for _, s := range srv.Sessions() {
			if s.Connected && s.Intents&(1<<8|1<<9) == 1<<8|1<<9 {
				n++
			}
		}
		return n == cfg.shards
	})
	startup := time.Since(began)
	// Let the bursts settle before measuring.
	time.Sleep(3 * time.Second)

	c := newConsumer(t, instance.LoginURL(rabbit.URL, reg.Broker), reg.Queues)
	c.reset()
	pid := measured.Process.Pid
	cpu0, wall0 := cpuTime(t, pid), time.Now()
	gen := &generator{srv: srv, guilds: len(guilds), mix: cfg.mix}
	sent := gen.run(cfg.rate, cfg.duration)
	cpu1, wall1 := cpuTime(t, pid), time.Now()
	rss, peak := memory(t, pid)
	if *flagPprof != "" {
		saveProfile(t, "http://"+*flagPprof+"/debug/pprof/heap", "heap.pprof")
	}

	// Wait for the rest, up to 30s; what never comes counts as lost.
	deadline := time.Now().Add(30 * time.Second)
	for c.count() < sent && time.Now().Before(deadline) {
		time.Sleep(50 * time.Millisecond)
	}
	got, lat := c.result()
	secs := wall1.Sub(wall0).Seconds()
	return Result{Mode: cfg.mode, Mix: cfg.mix, Shards: cfg.shards, Guilds: cfg.guilds, CPUs: cfg.cpus,
		GOMAXPROCS: cfg.procs, Target: cfg.rate, Sent: sent, Received: got, Seconds: secs,
		PerSec: float64(min(got, sent)) / secs, P50ms: pct(lat, 0.50), P99ms: pct(lat, 0.99), MaxMs: pct(lat, 1),
		CPUCores: (cpu1 - cpu0).Seconds() / secs, RSSMB: rss, PeakRSSMB: peak, StartupSec: startup.Seconds(),
		At: time.Now().UTC().Format(time.RFC3339)}
}

// saveProfile saves a pprof profile from url to file.
func saveProfile(t *testing.T, url, file string) {
	resp, err := http.Get(url)
	if err != nil {
		t.Logf("profile: %v", err)
		return
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if err := os.WriteFile(file, b, 0o644); err != nil {
		t.Logf("profile: %v", err)
	}
}

func guildID(i int) uint64 { return uint64(i+1) << 22 }

// generator dispatches events on the fake server at a steady rate, each
// with its dispatch time in "t0" (unix nanoseconds).
type generator struct {
	srv    *fakediscord.Server
	guilds int
	mix    string
}

const content = "Lorem ipsum dolor sit amet, consectetur adipiscing elit, sed do eiusmod tempor incididunt ut labore et dolore magna aliqua. Ut enim ad minim veniam, quis nostrud exercitation ullamco laboris."

func (g *generator) event(n int64) fakediscord.Event {
	guild := guildID(int(n % int64(g.guilds)))
	presence := g.mix == "presence" || g.mix == "mixed" && n%2 == 1
	b := make([]byte, 0, 1024)
	if presence {
		b = fmt.Appendf(b, `{"user":{"id":"%d"},"guild_id":"%d","status":"online","activities":[`+
			`{"name":"Some Game","type":0,"created_at":1766100000000,"application_id":"1234567890123456789","details":"Ranked match","state":"In a group (3 of 5)",`+
			`"timestamps":{"start":1766100000000},"assets":{"large_image":"1234567890123456789","large_text":"Map name","small_image":"9876543210987654321","small_text":"Rank"},"party":{"id":"party-abc","size":[3,5]}},`+
			`{"name":"Spotify","type":2,"id":"spotify:1","created_at":1766100000000,"details":"Song title","state":"Artist name","sync_id":"abcdefghijklmnop","flags":48,`+
			`"timestamps":{"start":1766100000000,"end":1766100200000},"assets":{"large_image":"spotify:ab67616d0000b273","large_text":"Album name"},"party":{"id":"spotify:1"}}],`+
			`"client_status":{"desktop":"online","mobile":"idle"},"t0":"%d"}`, 1e17+n%100000, guild, time.Now().UnixNano())
		return fakediscord.Event{Name: "PRESENCE_UPDATE", GuildID: guild, Data: b}
	}
	b = fmt.Appendf(b, `{"id":"%d","channel_id":"%d","guild_id":"%d","author":{"id":"%d","username":"user%d","global_name":"User","avatar":null,"discriminator":"0","public_flags":0},`+
		`"member":{"roles":[],"joined_at":"2025-01-01T00:00:00.000000+00:00","deaf":false,"mute":false,"flags":0},`+
		`"content":%q,"timestamp":"2026-12-19T00:00:00.000000+00:00","edited_timestamp":null,"tts":false,"mention_everyone":false,`+
		`"mentions":[],"mention_roles":[],"attachments":[],"embeds":[],"pinned":false,"type":0,"flags":0,"t0":"%d"}`,
		2e17+n, guild+1, guild, 1e17+n%100000, n%100000, content, time.Now().UnixNano())
	return fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: guild, Data: b}
}

// run sends rate events per second for d, in 1ms ticks, and returns how
// many it sent. It falls behind (and says so) if the fake server cannot
// keep up.
func (g *generator) run(rate int, d time.Duration) int64 {
	start := time.Now()
	var n int64
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for now := range tick.C {
		el := now.Sub(start)
		if el >= d {
			break
		}
		due := int64(el.Seconds() * float64(rate))
		for ; n < due; n++ {
			g.srv.Dispatch(g.event(n))
		}
	}
	return n
}

// consumer counts the events on the instance's queues and their latency.
type consumer struct {
	mu   sync.Mutex
	lat  []float64 // ms
	n    atomic.Int64
	from atomic.Int64 // only events dispatched after this (unix ns) count
}

func newConsumer(t *testing.T, url string, queues []string) *consumer {
	c := &consumer{}
	conn, err := amqp.Dial(url)
	if err != nil {
		t.Fatalf("connecting as the bot: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	for _, q := range queues {
		ch, err := conn.Channel()
		if err != nil {
			t.Fatal(err)
		}
		msgs, err := ch.Consume(q, "", true, false, false, false, nil)
		if err != nil {
			t.Fatalf("consuming %s: %v", q, err)
		}
		go func() {
			for d := range msgs {
				now := time.Now().UnixNano()
				t0 := field(d.Body, `"t0":"`)
				if t0 == 0 || t0 < c.from.Load() {
					continue
				}
				c.n.Add(1)
				c.mu.Lock()
				c.lat = append(c.lat, float64(now-t0)/1e6)
				c.mu.Unlock()
			}
		}()
	}
	return c
}

func (c *consumer) reset() {
	c.from.Store(time.Now().UnixNano())
	c.n.Store(0)
	c.mu.Lock()
	c.lat = c.lat[:0]
	c.mu.Unlock()
}

func (c *consumer) count() int64 { return c.n.Load() }

func (c *consumer) result() (int64, []float64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	l := slices.Clone(c.lat)
	slices.Sort(l)
	return c.n.Load(), l
}

// field reads the number in a string field starting with prefix.
func field(b []byte, prefix string) int64 {
	i := bytes.Index(b, []byte(prefix))
	if i < 0 {
		return 0
	}
	b = b[i+len(prefix):]
	j := bytes.IndexByte(b, '"')
	if j < 0 {
		return 0
	}
	v, _ := strconv.ParseInt(string(b[:j]), 10, 64)
	return v
}

func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	i := min(int(p*float64(len(sorted))), len(sorted)-1)
	return sorted[i]
}

// cpuTime is the process's user + system CPU time, from /proc. With
// taskset the measured process is taskset's exec'd dgw: same PID.
func cpuTime(t *testing.T, pid int) time.Duration {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
	if err != nil {
		t.Fatalf("reading the process's CPU time: %v", err)
	}
	// Fields after the command name, which is in parentheses.
	f := strings.Fields(string(b[bytes.LastIndexByte(b, ')')+2:]))
	ut, _ := strconv.ParseInt(f[11], 10, 64)
	st, _ := strconv.ParseInt(f[12], 10, 64)
	return time.Duration(ut+st) * time.Second / 100 // USER_HZ
}

// memory is the process's resident and peak resident memory in MB.
func memory(t *testing.T, pid int) (rss, peak float64) {
	b, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		t.Fatalf("reading the process's memory: %v", err)
	}
	for _, line := range strings.Split(string(b), "\n") {
		var kb float64
		if _, err := fmt.Sscanf(line, "VmRSS: %f kB", &kb); err == nil {
			rss = kb / 1024
		}
		if _, err := fmt.Sscanf(line, "VmHWM: %f kB", &kb); err == nil {
			peak = kb / 1024
		}
	}
	return rss, peak
}

var (
	buildOnce sync.Once
	binPath   string
	buildErr  error
)

// build compiles dgw once, without the race detector, with the test hooks
// (dgwtest: DGW_TEST_IDENTIFY_INTERVAL).
func build(t *testing.T) string {
	buildOnce.Do(func() {
		dir, err := os.MkdirTemp("", "dgw-load")
		if err != nil {
			buildErr = err
			return
		}
		binPath = filepath.Join(dir, "dgw")
		cmd := exec.Command("go", "build", "-tags", "dgwtest", "-o", binPath, "../../cmd/dgw")
		if out, err := cmd.CombinedOutput(); err != nil {
			buildErr = fmt.Errorf("build: %v\n%s", err, out)
		}
	})
	if buildErr != nil {
		t.Fatal(buildErr)
	}
	return binPath
}

func waitFor(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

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
