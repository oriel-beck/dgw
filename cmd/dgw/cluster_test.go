package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/internal/testutil"
	"github.com/oriel-beck/dgw/internal/testutil/instance"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

// The cluster tests run the real binary as dgw control, dgw gateway and
// dgw rest processes with the default timings (30s leases, 15s worker
// timeout), sharing PostgreSQL and Valkey. The fake server recommends 4
// shards; guild (4+i)<<22 lives on shard i.

const clusterShards = 4

func clusterGuild(shard int) uint64 { return uint64(4+shard) << 22 }

type clusterHarness struct {
	*harness
	pg    *store.Postgres
	procs map[string]*exec.Cmd
	addrs map[string]string // rest process -> its address

	// dispatched counts the numbered MESSAGE_CREATE events sent so far.
	dispatched int
}

// newCluster runs the fake server and prepares the cluster settings:
// dbURL is the PostgreSQL URL the processes get (the test reads the
// state through the direct one), redisDB a Valkey database of its own.
func newCluster(t *testing.T, ns string, redisDB int, db testutil.StoreDB, dbURL string) *clusterHarness {
	var guilds []fakediscord.Guild
	for i := range clusterShards {
		guilds = append(guilds, fakediscord.Guild{ID: clusterGuild(i)})
	}
	h := newHarnessWith(t, ns, fakediscord.Config{Shards: clusterShards, Guilds: guilds})
	c := &clusterHarness{harness: h, procs: map[string]*exec.Cmd{}, addrs: map[string]string{}}
	c.addrs["r1"], c.addrs["r2"] = freeAddr(t), freeAddr(t)
	h.env = append(h.env, "DATABASE_URL="+dbURL,
		fmt.Sprintf("REDIS_URL=%s/%d", testutil.RedisURL(t), redisDB),
		"REST_URL=http://"+c.addrs["r1"]+"/api/v10")
	c.pg = db.Open(t).(*store.Postgres)
	return c
}

// run starts process id as dgw <role>.
func (c *clusterHarness) run(role, id string) {
	c.t.Helper()
	env := []string{"DGW_ID=" + id}
	if a, ok := c.addrs[id]; ok {
		env = append(env, "REST_LISTEN="+a)
	}
	c.procs[id] = c.launchCmd(role, env...)
}

// kill stops process id with sig and waits for it to exit.
func (c *clusterHarness) kill(id string, sig syscall.Signal) {
	c.t.Helper()
	_ = c.stop(c.procs[id], sig)
	delete(c.procs, id)
}

// holders counts the valid shard leases per worker.
func (c *clusterHarness) holders() map[string]int {
	out := map[string]int{}
	ls, _ := c.pg.Leases(context.Background(), store.ShardLeasePrefix(appID))
	for _, l := range ls {
		if l.Valid {
			out[l.Holder]++
		}
	}
	return out
}

func (c *clusterHarness) holderOf(lease string) string {
	ls, _ := c.pg.Leases(context.Background(), lease)
	if len(ls) == 1 && ls[0].Valid {
		return ls[0].Holder
	}
	return ""
}

func (c *clusterHarness) connected() int {
	n := 0
	for _, s := range c.srv.Sessions() {
		if s.Connected {
			n++
		}
	}
	return n
}

// running waits until every shard is connected and held by the workers
// in want (any spread when want is empty), with each in want holding one.
func (c *clusterHarness) running(want ...string) {
	c.t.Helper()
	c.waitFor(fmt.Sprintf("%d shards on %v", clusterShards, want), func() bool {
		h, total := c.holders(), 0
		for _, n := range h {
			total += n
		}
		if total != clusterShards || c.connected() != clusterShards {
			return false
		}
		for _, w := range want {
			if h[w] == 0 {
				return false
			}
		}
		if len(want) > 0 && len(h) != len(want) {
			return false
		}
		return true
	})
}

// send dispatches the next numbered message on shard (n % shards).
func (c *clusterHarness) send() {
	c.dispatched++
	id := strconv.Itoa(c.dispatched)
	g := clusterGuild(c.dispatched % clusterShards)
	c.srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: g,
		Data: map[string]any{"id": id, "guild_id": strconv.FormatUint(g, 10), "content": "m" + id}})
}

// traffic sends messages and changes channels on every shard until the
// returned stop is called.
func (c *clusterHarness) traffic() (stop func()) {
	done, quit := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; ; i++ {
			select {
			case <-quit:
				return
			case <-time.After(20 * time.Millisecond):
			}
			c.send()
			if i%5 == 0 {
				g := clusterGuild(i % clusterShards)
				c.srv.SetChannel(g, map[string]any{"id": strconv.FormatUint(g+uint64(i)+100, 10), "name": fmt.Sprint("c", i)})
			}
		}
	}()
	var once sync.Once
	return func() { once.Do(func() { close(quit); <-done }) }
}

// noLoss waits for every message sent and checks the repeats.
func (c *clusterHarness) noLoss() {
	c.t.Helper()
	c.waitAll(c.dispatched)
	if d := c.duplicates(); d > 0 {
		c.t.Logf("%d of %d events published twice (same message_id)", d, c.dispatched)
	}
}

// cacheMatches waits until rest process base serves every guild as the
// server has it.
func (c *clusterHarness) cacheMatches(base string) {
	c.t.Helper()
	var msg string
	c.waitFor("the cached guilds through "+base, func() bool {
		for i := range clusterShards {
			if msg = cacheMismatch(c.srv, base, c.reg.RestSecret, clusterGuild(i)); msg != "" {
				return false
			}
		}
		return true
	})
}

func (c *clusterHarness) logins() int { return c.srv.Stats().Identifies }

// start runs rest r1 (control reaches Discord through it), control c1
// and the given workers, joins the bot and waits for its shards, one
// login each.
func (c *clusterHarness) start(workers ...string) {
	c.t.Helper()
	c.run("rest", "r1")
	c.run("control", "c1")
	for _, w := range workers {
		c.run("gateway", w)
	}
	c.join()
	c.running(workers...)
	if n := c.logins(); n != clusterShards {
		c.t.Fatalf("%d logins for %d shards", n, clusterShards)
	}
}

// A rolling update replaces every worker, one at a time, while events
// flow and guilds change: the shards move with planned handovers, so
// there are no new logins and no lost events, and the moved shards serve
// their guilds from Valkey.
func TestClusterRollingUpdate(t *testing.T) {
	db := testutil.NewPostgresDB(t)
	c := newCluster(t, "clroll", 1, db, db.URL())
	c.addrs["w3"] = freeAddr(t) // its health endpoint
	c.start("w1", "w2")
	stop := c.traffic()
	began := time.Now()
	for _, step := range [][2]string{{"w1", "w3"}, {"w2", "w4"}} {
		old, repl := step[0], step[1]
		c.run("gateway", repl)
		c.waitFor(repl+" takes a shard", func() bool { return c.holders()[repl] > 0 })
		c.kill(old, syscall.SIGTERM)
		c.waitFor(old+"'s shards elsewhere", func() bool { h := c.holders(); return h[old] == 0 })
	}
	c.running("w3", "w4")
	elapsed := time.Since(began)
	want := fmt.Sprintf(`"shardsReady":"%d/%[1]d"`, c.holders()["w3"])
	c.waitFor("w3 ready", func() bool {
		resp, err := http.Get("http://" + c.addrs["w3"] + "/readyz")
		if err != nil {
			return false
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode == 200 && strings.Contains(string(body), want)
	})
	stop()
	c.noLoss()
	c.cacheMatches("http://" + c.addrs["r1"])
	if n := c.logins(); n != clusterShards {
		t.Fatalf("%d logins: the rolling update logged in again", n)
	}
	st := c.srv.Stats()
	t.Logf("rolling update of 2 workers in %v: %d events, %d resumes, %d logins", elapsed.Round(time.Millisecond), c.dispatched, st.Resumes, st.Identifies)
}

// Killing a worker moves its shards to another, which resumes them
// without loss once their leases run out; killing the active control or
// rest process hands over to its standby within 45 seconds.
func TestClusterFailover(t *testing.T) {
	db := testutil.NewPostgresDB(t)
	c := newCluster(t, "clfail", 2, db, db.URL())
	c.start("w1", "w2")
	c.run("control", "c2")
	c.waitFor("r1 active", func() bool { return c.holderOf("rest") == "r1" })
	c.run("rest", "r2")

	// A worker dies, once every session was saved: a session killed
	// before its first save (right after its login) cannot be resumed.
	c.waitFor("every session saved", func() bool {
		states, _ := c.pg.App(appID).LoadShards(context.Background())
		return len(states) == clusterShards
	})
	stop := c.traffic()
	t0 := time.Now()
	c.kill("w1", syscall.SIGKILL)
	c.running("w2")
	workerTook := time.Since(t0)
	stop()
	c.noLoss()
	if n := c.logins(); n != clusterShards {
		t.Fatalf("%d logins after the worker died", n)
	}
	c.cacheMatches("http://" + c.addrs["r2"])

	// The active control dies: the standby takes the lease and answers.
	t0 = time.Now()
	c.kill("c1", syscall.SIGKILL)
	c.waitFor("c2 active", func() bool { return c.holderOf("control") == "c2" })
	key, _, _ := joinSettings(t)
	ic := instance.Dial(t, instance.BootstrapURL(rabbit.URL, c.ns, bootstrapPW),
		instance.VhostURL(rabbit.URL, c.ns+"-bootstrap"), c.ns, token, key)
	if r := ic.Register("test", "i2", "GUILD_MESSAGES"); r.Status == control.StatusRejected {
		t.Fatalf("register after the control failover: %+v", r)
	}
	controlTook := time.Since(t0)
	c.send()
	c.noLoss()

	// The active rest process dies: the standby serves REST and state.
	t0 = time.Now()
	c.kill("r1", syscall.SIGKILL)
	r2 := "http://" + c.addrs["r2"]
	c.waitFor("REST through r2", func() bool { return c.restCall(r2) == 200 && c.holderOf("rest") == "r2" })
	restTook := time.Since(t0)
	c.cacheMatches(r2)

	t.Logf("worker kill -9: shards resumed elsewhere after %v; control failover %v; rest failover %v",
		workerTook.Round(time.Millisecond), controlTook.Round(time.Millisecond), restTook.Round(time.Millisecond))
	for what, took := range map[string]time.Duration{"control": controlTook, "rest": restTook} {
		if took > 45*time.Second {
			t.Errorf("the %s failover took %v, over 45s", what, took)
		}
	}
	if n := c.logins(); n != clusterShards {
		t.Fatalf("%d logins", n)
	}
}

// restCall sends GET /users/@me through base and returns the status.
func (c *clusterHarness) restCall(base string) int {
	req, _ := http.NewRequest("GET", base+"/api/v10/users/@me", nil)
	req.Header.Set("Authorization", "Bot "+c.reg.RestSecret)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode
}

// PostgreSQL goes away for longer than a lease: the open sessions keep
// publishing all along, and nothing moves or logs in when it is back.
func TestClusterPostgresOutage(t *testing.T) {
	db := testutil.NewPostgresDB(t)
	u, err := url.Parse(db.URL())
	if err != nil {
		t.Fatal(err)
	}
	proxy := newTCPProxy(t, u.Host)
	u.Host = proxy.addr()
	c := newCluster(t, "clpg", 3, db, u.String())
	c.start("w1", "w2")
	before := c.holders()

	proxy.cut()
	outage := 40 * time.Second
	end := time.Now().Add(outage)
	for time.Now().Before(end) {
		c.send()
		c.waitAll(c.dispatched) // published during the outage
		time.Sleep(200 * time.Millisecond)
	}
	if n := c.connected(); n != clusterShards {
		t.Fatalf("%d sessions connected after the outage", n)
	}
	sent := c.dispatched
	proxy.restore()

	// Back: the leases are renewed by their holders, nothing moves.
	c.waitFor("the leases renewed", func() bool {
		h := c.holders()
		return h["w1"] == before["w1"] && h["w2"] == before["w2"]
	})
	time.Sleep(20 * time.Second) // longer than the worker timeout
	for range 20 {
		c.send()
	}
	c.noLoss()
	if h := c.holders(); h["w1"] != before["w1"] || h["w2"] != before["w2"] {
		t.Fatalf("shards moved after the outage: %v -> %v", before, h)
	}
	st := c.srv.Stats()
	if st.Identifies != clusterShards || st.Resumes != 0 {
		t.Fatalf("the outage touched the sessions: %d logins, %d resumes", st.Identifies, st.Resumes)
	}
	t.Logf("PostgreSQL down %v: %d events published during it, %d after, no session touched", outage, sent, c.dispatched-sent)
}

// tcpProxy forwards to target until cut, which drops every connection
// and refuses new ones until restore.
type tcpProxy struct {
	ln     net.Listener
	target string
	mu     sync.Mutex
	down   bool
	conns  map[net.Conn]struct{}
}

func newTCPProxy(t *testing.T, target string) *tcpProxy {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &tcpProxy{ln: ln, target: target, conns: map[net.Conn]struct{}{}}
	t.Cleanup(func() { ln.Close(); p.cut() })
	go p.serve()
	return p
}

func (p *tcpProxy) addr() string { return p.ln.Addr().String() }

func (p *tcpProxy) serve() {
	for {
		in, err := p.ln.Accept()
		if err != nil {
			return
		}
		go p.pipe(in)
	}
}

func (p *tcpProxy) pipe(in net.Conn) {
	p.mu.Lock()
	down := p.down
	p.mu.Unlock()
	if down {
		in.Close()
		return
	}
	out, err := net.Dial("tcp", p.target)
	if err != nil {
		in.Close()
		return
	}
	p.mu.Lock()
	if p.down {
		p.mu.Unlock()
		in.Close()
		out.Close()
		return
	}
	p.conns[in], p.conns[out] = struct{}{}, struct{}{}
	p.mu.Unlock()
	go func() { _, _ = io.Copy(out, in); out.Close() }()
	_, _ = io.Copy(in, out)
	in.Close()
	p.mu.Lock()
	delete(p.conns, in)
	delete(p.conns, out)
	p.mu.Unlock()
}

func (p *tcpProxy) cut() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = true
	for c := range p.conns {
		c.Close()
	}
	clear(p.conns)
}

func (p *tcpProxy) restore() {
	p.mu.Lock()
	p.down = false
	p.mu.Unlock()
}
