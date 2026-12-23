//go:build load

package load

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/internal/testutil/linkclient"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

var (
	flagBots    = flag.Int("load.bots", 100, "TestPlatform: bots, one shard each")
	flagRunners = flag.Int("load.runners", 4, "TestPlatform: runner connections, each with an equal share of the bots")
	flagRawZstd = flag.Bool("load.rawzstd", false, "TestPlatform: the fake server sends uncompressed zstd blocks, to save its own memory")
	flagNoZstd  = flag.Bool("load.nozstd", false, "TestPlatform: COMPRESSION=off")
	flagKill    = flag.Bool("load.kill", true, "TestPlatform: also kill a runner, and dgw, in the middle of the traffic")
)

// TestPlatform is many small bots on one dgw with TRANSPORT=gateway, as a
// bot hosting service would run them: a few runner connections, each with
// hundreds of bots. It measures joining, memory per bot, latency, and that
// no event is lost when a runner or dgw is killed in the middle of the
// traffic.
func TestPlatform(t *testing.T) {
	bots, rate := *flagBots, *flagRate
	multi := fakediscord.NewMulti()
	t.Cleanup(multi.Close)
	p := &platform{t: t, seen: make([]map[int64]bool, bots), bots: make([]*pbot, bots)}
	for i := range bots {
		var guilds []fakediscord.Guild
		for g := range *flagGuilds {
			guilds = append(guilds, fakediscord.Guild{ID: guildID(i*(*flagGuilds) + g), Data: guildData()})
		}
		app := uint64(100000 + i)
		p.seen[i] = map[int64]bool{}
		p.bots[i] = &pbot{i: i, app: app, token: fmt.Sprintf("load-token-%d", app), srv: multi.Host(fakediscord.Config{
			Token: fmt.Sprintf("load-token-%d", app), ApplicationID: app, BotUserID: app + 1e6, Guilds: guilds,
			IdentifyInterval: time.Millisecond, ReplayBuffer: 5000, QueueSize: 256, RawZstd: *flagRawZstd, ResumeWindow: 10 * time.Minute})}
	}
	bin := build(t)
	key, _ := joinkey.Generate()
	hash, _ := joinkey.HashMinimum(key)
	tokenKey, _ := joinkey.NewTokenKey()
	p.key = key
	addr := freeAddr(t)
	p.base = "http://" + addr
	p.env = append(os.Environ(), "TRANSPORT=gateway", "JOIN_KEY_HASH="+hash, "TOKEN_KEY="+tokenKey,
		"DISCORD_API_URL="+multi.URL()+"/api/v10", "LOG_LEVEL=warn", "REST_LISTEN="+addr,
		"SQLITE_PATH="+filepath.Join(t.TempDir(), "dgw.db"), "DGW_TEST_IDENTIFY_INTERVAL=5ms")
	if *flagNoZstd {
		p.env = append(p.env, "COMPRESSION=off")
	}
	if *flagPprof != "" {
		p.env = append(p.env, "DGW_TEST_PPROF="+*flagPprof)
	}
	if *flagProcs > 0 {
		p.env = append(p.env, "GOMAXPROCS="+strconv.Itoa(*flagProcs))
	}
	t.Cleanup(func() {
		if t.Failed() {
			s := p.logs.String()
			t.Logf("dgw output:\n%s", s[max(0, len(s)-6000):])
		}
	})
	cmd := p.start(bin)

	begin := time.Now()
	for r := range *flagRunners {
		p.runners = append(p.runners, &runner{p: p, id: r})
	}
	p.each(func(r *runner) { r.connect() })
	p.waitActive()
	t.Logf("joined %d bots in %.1fs", bots, time.Since(begin).Seconds())
	stop := make(chan struct{})
	defer close(stop)
	go p.heartbeats(stop)

	p.warmUp()
	time.Sleep(10 * time.Second)
	rss, cpu0 := rssMB(t, cmd.Process.Pid), cpuTime(t, cmd.Process.Pid)
	time.Sleep(10 * time.Second)
	idle := (cpuTime(t, cmd.Process.Pid) - cpu0).Seconds() / 10
	t.Logf("idle: RSS %.0f MB = %.2f MB per bot, %.3f cores", rss, rss/float64(bots), idle)
	savePprof(t, *flagPprof, "platform-idle.pprof")

	cpu0 = cpuTime(t, cmd.Process.Pid)
	before := p.sent.Load()
	secs := p.traffic(rate, *flagDuration, nil)
	sent := p.sent.Load() - before
	p.settle("traffic")
	busy := (cpuTime(t, cmd.Process.Pid) - cpu0).Seconds() / secs
	rss = rssMB(t, cmd.Process.Pid)
	p50, p99, top := p.latency()
	t.Logf("traffic: %d events at %.0f/s, latency p50 %.1f ms p99 %.1f ms max %.1f ms (fake Discord to runner), %.2f cores, RSS %.0f MB = %.2f MB per bot",
		sent, float64(sent)/secs, p50, p99, top, busy, rss, rss/float64(bots))
	savePprof(t, *flagPprof, "platform-traffic.pprof")
	if !*flagKill {
		return
	}

	dup := p.dups.Load()
	p.traffic(rate, 15*time.Second, func() {
		r := p.runners[0]
		r.kill()
		time.Sleep(2 * time.Second)
		at := time.Now()
		r.connect()
		t.Logf("runner killed for 2s; its %d bots were back in %.1fs", len(r.mine()), time.Since(at).Seconds())
	})
	p.settle("a killed runner")
	t.Logf("after a killed runner: nothing lost, %d events delivered twice", p.dups.Load()-dup)

	dup = p.dups.Load()
	p.traffic(rate, 30*time.Second, func() {
		_ = cmd.Process.Signal(syscall.SIGKILL)
		_ = cmd.Wait()
		at := time.Now()
		cmd = p.start(bin)
		p.each(func(r *runner) { r.kill(); r.connect() })
		t.Logf("dgw killed; every bot registered again after %.1fs", time.Since(at).Seconds())
		p.waitConnected()
		t.Logf("dgw killed; every session resumed after %.1fs", time.Since(at).Seconds())
	})
	p.settle("a killed dgw")
	failed, logins := 0, 0
	for _, b := range p.bots {
		st := b.srv.Stats()
		failed += st.FailedResumes
		logins += st.Identifies
	}
	t.Logf("after a killed dgw: nothing lost, %d events delivered twice, %d failed resumes, %d logins in all", p.dups.Load()-dup, failed, logins)
}

// guildData is a small community: 30 channels with topics and permission
// overwrites, 20 roles and 20 emojis (about 20 KB of JSON).
var guildData = sync.OnceValue(func() map[string]any {
	var channels, roles, emojis []map[string]any
	for i := range 30 {
		channels = append(channels, map[string]any{"id": strconv.Itoa(5000 + i), "type": 0, "name": fmt.Sprintf("channel-%d", i),
			"position": i, "topic": strings.Repeat("what this channel is for. ", 4), "nsfw": false, "rate_limit_per_user": 0,
			"last_message_id": "1300000000000000000", "parent_id": "5000", "permission_overwrites": []map[string]any{
				{"id": "1", "type": 0, "allow": "0", "deny": "1024"}, {"id": "2", "type": 0, "allow": "1024", "deny": "0"}}})
	}
	for i := range 20 {
		roles = append(roles, map[string]any{"id": strconv.Itoa(7000 + i), "name": fmt.Sprintf("Role %d", i), "color": i * 1000,
			"hoist": false, "position": i, "permissions": "2248473465835073", "managed": false, "mentionable": true, "flags": 0})
		emojis = append(emojis, map[string]any{"id": strconv.Itoa(9000 + i), "name": fmt.Sprintf("emoji_%d", i), "roles": []string{},
			"require_colons": true, "managed": false, "animated": false, "available": true})
	}
	return map[string]any{"name": "A small community", "owner_id": "5", "member_count": 150, "channels": channels, "roles": roles, "emojis": emojis}
})

// warmUp sends each bot 768 KB, so its connection's zstd window and
// buffers are as full as on a bot that has run for a day.
func (p *platform) warmUp() {
	for range 6 {
		for _, b := range p.bots {
			raw := make([]byte, 64<<10)
			for i := range raw {
				raw[i] = "0123456789abcdef"[rand.IntN(16)]
			}
			p.sent.Add(1)
			b.srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: guildID(b.i * (*flagGuilds)), Data: json.RawMessage(fmt.Sprintf(
				`{"id":"%d","guild_id":"%d","channel_id":"1","sent":%d,"content":"%s%s"}`, p.next.Add(1), guildID(b.i*(*flagGuilds)), time.Now().UnixMicro(), raw, raw))})
			time.Sleep(500 * time.Microsecond)
		}
		// Keep the messages out of this process's memory once dgw has
		// saved that they were handled.
		p.settle("warming up")
		time.Sleep(time.Second)
		for _, b := range p.bots {
			b.srv.TrimReplay(0)
		}
	}
	p.latency()
}

type pbot struct {
	i          int
	app        uint64
	token, key string
	queue      string
	srv        *fakediscord.Server
}

type platform struct {
	t       *testing.T
	base    string
	key     string
	env     []string
	logs    syncBuffer
	bots    []*pbot
	runners []*runner
	next    atomic.Int64
	sent    atomic.Int64
	got     atomic.Int64
	dups    atomic.Int64
	mu      sync.Mutex
	seen    []map[int64]bool
	lats    []float64
}

func (p *platform) start(bin string) *exec.Cmd {
	cmd := exec.Command(bin, "all")
	if *flagCPUs != "" {
		cmd = exec.Command("taskset", "-c", *flagCPUs, bin, "all")
	}
	cmd.Env = p.env
	cmd.Stdout, cmd.Stderr = &p.logs, &p.logs
	if err := cmd.Start(); err != nil {
		p.t.Fatal(err)
	}
	p.t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	return cmd
}

func (p *platform) each(f func(*runner)) {
	var wg sync.WaitGroup
	for _, r := range p.runners {
		wg.Add(1)
		go func() { defer wg.Done(); f(r) }()
	}
	wg.Wait()
	if p.t.Failed() {
		p.t.FailNow()
	}
}

func (p *platform) until(what string, wait time.Duration, cond func() bool) {
	p.t.Helper()
	for end := time.Now().Add(wait); !cond(); time.Sleep(50 * time.Millisecond) {
		if time.Now().After(end) {
			p.t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func (p *platform) waitActive() {
	p.until("every bot's intents", 10*time.Minute, func() bool {
		for _, b := range p.bots {
			if !slices.ContainsFunc(b.srv.Sessions(), func(s fakediscord.SessionInfo) bool { return s.Connected && s.Intents&(1<<9) != 0 }) {
				return false
			}
		}
		return true
	})
}

func (p *platform) waitConnected() {
	p.until("every session", 5*time.Minute, func() bool {
		for _, b := range p.bots {
			if !slices.ContainsFunc(b.srv.Sessions(), func(s fakediscord.SessionInfo) bool { return s.Connected }) {
				return false
			}
		}
		return true
	})
}

// traffic sends events to random bots at rate for d. halfway, if set, runs
// after a third of the time, while the traffic goes on; traffic lasts at
// least until it returns.
func (p *platform) traffic(rate int, d time.Duration, halfway func()) (secs float64) {
	begin := time.Now()
	done := make(chan struct{})
	started := halfway == nil
	if started {
		close(done)
	}
	for n := 0; ; n++ {
		at := begin.Add(time.Duration(n) * time.Second / time.Duration(rate))
		time.Sleep(time.Until(at))
		if !started && time.Since(begin) > d/3 {
			started = true
			go func() { defer close(done); halfway() }()
		}
		if time.Since(begin) > d {
			select {
			case <-done:
				if p.t.Failed() {
					p.t.FailNow()
				}
				return time.Since(begin).Seconds()
			default:
			}
		}
		b := p.bots[rand.IntN(len(p.bots))]
		g := guildID(b.i*(*flagGuilds) + rand.IntN(*flagGuilds))
		id := p.next.Add(1)
		p.sent.Add(1)
		b.srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: g, Data: json.RawMessage(fmt.Sprintf(
			`{"id":"%d","guild_id":"%d","channel_id":"1","sent":%d,"author":{"id":"5","username":"someone","discriminator":"0"},"content":%q,"attachments":[],"embeds":[],"mentions":[],"timestamp":"2026-12-23T00:00:00Z"}`,
			id, g, time.Now().UnixMicro(), "!command "+strconv.Itoa(rand.IntN(1e9))))})
	}
}

// settle waits until every event sent so far has arrived.
func (p *platform) settle(what string) {
	p.t.Helper()
	for end := time.Now().Add(time.Minute); p.got.Load() < p.sent.Load(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(end) {
			p.t.Fatalf("%s: %d of %d events lost", what, p.sent.Load()-p.got.Load(), p.sent.Load())
		}
	}
}

func (p *platform) latency() (p50, p99, top float64) {
	p.mu.Lock()
	defer p.mu.Unlock()
	slices.Sort(p.lats)
	n := len(p.lats)
	if n == 0 {
		return
	}
	defer func() { p.lats = nil }()
	return p.lats[n/2], p.lats[n*99/100], p.lats[n-1]
}

func (p *platform) heartbeats(stop chan struct{}) {
	for {
		for _, b := range p.bots {
			select {
			case <-stop:
				return
			case <-time.After(15 * time.Second / time.Duration(len(p.bots))):
			}
			if c := p.runners[b.i%len(p.runners)].client(); c != nil {
				_ = c.Send(map[string]any{"op": "request", "id": "hb", "d": map[string]any{"type": "heartbeat", "v": 1,
					"service": "runner", "instanceId": "r", "bot": map[string]any{"key": b.key}}})
			}
		}
	}
}

// runner is one connection with every len(runners)-th bot.
type runner struct {
	p  *platform
	id int
	mu sync.Mutex
	c  *linkclient.Client
}

func (r *runner) mine() (out []*pbot) {
	for i := r.id; i < len(r.p.bots); i += *flagRunners {
		out = append(out, r.p.bots[i])
	}
	return out
}

func (r *runner) client() *linkclient.Client {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.c
}

func (r *runner) kill() {
	r.mu.Lock()
	c := r.c
	r.c = nil
	r.mu.Unlock()
	if c != nil {
		c.Kill()
	}
}

// connect registers the runner's bots and consumes their queues.
func (r *runner) connect() {
	p := r.p
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	var c *linkclient.Client
	for {
		var err error
		if c, err = linkclient.Dial(ctx, p.base, linkclient.Options{OnEvent: r.event}); err == nil {
			break
		}
		if ctx.Err() != nil {
			p.t.Error(err)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	r.mu.Lock()
	r.c = c
	r.mu.Unlock()
	work := make(chan *pbot)
	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for b := range work {
				for {
					req := map[string]any{"type": "register", "service": "runner", "instanceId": "r", "intents": []string{"GUILD_MESSAGES"}}
					if b.key != "" {
						req["bot"] = map[string]any{"key": b.key}
					} else {
						req["bot"], req["joinKey"] = map[string]any{"token": b.token}, p.key
					}
					rep, err := c.Request(ctx, req)
					if err != nil {
						p.t.Errorf("register: %v", err)
						return
					}
					if rep.Code == control.CodeUnavailable {
						time.Sleep(200 * time.Millisecond)
						continue
					}
					if rep.Status == control.StatusRejected {
						p.t.Errorf("register: %+v", rep)
						return
					}
					b.key, b.queue = rep.BotKey, rep.Queues[0]
					_ = c.Consume(b.queue, 32)
					break
				}
			}
		}()
	}
	for _, b := range r.mine() {
		select {
		case work <- b:
		case <-ctx.Done():
		}
	}
	close(work)
	wg.Wait()
}

func (r *runner) event(c *linkclient.Client, f linkclient.Frame) {
	now := time.Now().UnixMicro()
	if f.Type != "MESSAGE_CREATE" {
		_ = c.Ack(f.Queue, f.Tag)
		return
	}
	var d struct {
		ID   int64 `json:"id,string"`
		Sent int64 `json:"sent"`
	}
	_ = json.Unmarshal(f.D, &d)
	ns, _, _ := strings.Cut(f.Queue, ".")
	app, _ := strconv.Atoi(ns[strings.LastIndex(ns, "-")+1:])
	i := app - 100000
	p := r.p
	p.mu.Lock()
	first := !p.seen[i][d.ID]
	p.seen[i][d.ID] = true
	if first {
		p.lats = append(p.lats, float64(now-d.Sent)/1000)
	}
	p.mu.Unlock()
	if first {
		p.got.Add(1)
	} else {
		p.dups.Add(1)
	}
	_ = c.Ack(f.Queue, f.Tag)
}

func savePprof(t *testing.T, addr, name string) {
	if addr == "" {
		return
	}
	resp, err := http.Get("http://" + addr + "/debug/pprof/heap?gc=1")
	if err != nil {
		t.Log(err)
		return
	}
	defer resp.Body.Close()
	f, err := os.Create(filepath.Join(os.TempDir(), name))
	if err != nil {
		t.Log(err)
		return
	}
	defer f.Close()
	_, _ = f.ReadFrom(resp.Body)
}

func rssMB(t *testing.T, pid int) float64 {
	rss, _ := memory(t, pid)
	return rss
}
