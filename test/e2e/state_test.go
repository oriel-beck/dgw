package e2e

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

// proc is a state.ts instance driven over stdin.
type proc struct {
	label  string
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	lines  chan string
	stderr *lockedBuffer
}

func (e *env) startState(label, service string, extra ...string) *proc {
	e.t.Helper()
	cmd := exec.Command("node", filepath.Join(filepath.Dir(fixture), "state.ts"))
	cmd.Env = append(os.Environ(), "AMQP_URL="+rabbit.URL, "NAMESPACE="+e.ns, "SERVICE="+service,
		"INTENTS=GUILD_MESSAGES", "LABEL="+label)
	cmd.Env = append(cmd.Env, extra...)
	stdout, _ := cmd.StdoutPipe()
	stdin, _ := cmd.StdinPipe()
	p := &proc{label: label, cmd: cmd, stdin: stdin, lines: make(chan string, 16), stderr: &lockedBuffer{}}
	cmd.Stderr = p.stderr
	if err := cmd.Start(); err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	e.t.Cleanup(func() {
		if e.t.Failed() {
			e.t.Logf("%s stderr:\n%s", label, p.stderr.String())
		}
	})
	go func() {
		sc := bufio.NewScanner(stdout)
		sc.Buffer(nil, 16<<20)
		for sc.Scan() {
			p.lines <- sc.Text()
		}
		close(p.lines)
	}()
	if line := p.next(e.t, 30*time.Second); !strings.HasPrefix(line, "ready ") {
		e.t.Fatalf("%s: %q", label, line)
	}
	return p
}

func (p *proc) next(t *testing.T, wait time.Duration) string {
	t.Helper()
	select {
	case l, ok := <-p.lines:
		if !ok {
			t.Fatalf("%s exited; stderr:\n%s", p.label, p.stderr.String())
		}
		return l
	case <-time.After(wait):
		t.Fatalf("%s: no answer; stderr:\n%s", p.label, p.stderr.String())
	}
	return ""
}

// ask sends a command and returns the answer's JSON.
func (p *proc) ask(t *testing.T, cmd, prefix string) string {
	t.Helper()
	if _, err := io.WriteString(p.stdin, cmd+"\n"); err != nil {
		t.Fatal(err)
	}
	line := p.next(t, 30*time.Second)
	if !strings.HasPrefix(line, prefix+" ") {
		t.Fatalf("%s %s: %q", p.label, cmd, line)
	}
	return strings.TrimPrefix(line, prefix+" ")
}

// guildView is a guild reduced to names, as state.ts dumps it.
type guildView struct {
	Name     string            `json:"name"`
	Channels map[string]string `json:"channels"`
	Roles    map[string]string `json:"roles"`
	Threads  map[string]string `json:"threads"`
}

type stateDump struct {
	Partitions []int                `json:"partitions"`
	Guilds     map[string]guildView `json:"guilds"`
}

func viewOf(g fakediscord.GuildState) guildView {
	names := func(m map[string]map[string]any) map[string]string {
		out := map[string]string{}
		for id, o := range m {
			out[id], _ = o["name"].(string)
		}
		return out
	}
	name, _ := g.Guild["name"].(string)
	return guildView{Name: name, Channels: names(g.Channels), Roles: names(g.Roles), Threads: names(g.Threads)}
}

func sameView(a, b guildView) bool {
	return a.Name == b.Name && maps.Equal(a.Channels, b.Channels) && maps.Equal(a.Roles, b.Roles) && maps.Equal(a.Threads, b.Threads)
}

// churn changes channels, roles, threads and guild names until stop is
// closed, one change at a time (the fake's state and its events stay in
// the same order). IDs are unique across guilds, as on Discord.
func churn(srv *fakediscord.Server, guilds []uint64, stop <-chan struct{}, changes *int) {
	rng := rand.New(rand.NewPCG(1, 2))
	for {
		select {
		case <-stop:
			return
		default:
		}
		g := guilds[rng.IntN(len(guilds))]
		// Channels g+1000.., roles g+2000.., threads g+3000.. (numeric, like
		// snowflakes).
		base := g + 1000
		n := uint64(rng.IntN(20))
		id := strconv.FormatUint(base+n, 10)
		roleID, threadID := strconv.FormatUint(g+2000+n, 10), strconv.FormatUint(g+3000+n, 10)
		name := fmt.Sprintf("n%d", rng.IntN(1_000_000))
		switch rng.IntN(9) {
		case 0, 1, 2:
			srv.SetChannel(g, map[string]any{"id": id, "name": name, "type": 0})
		case 3:
			if id != strconv.FormatUint(base, 10) { // the threads' parent stays
				srv.DeleteChannel(g, id)
			}
		case 4:
			srv.SetRole(g, map[string]any{"id": roleID, "name": name})
		case 5:
			srv.DeleteRole(g, roleID)
		case 6:
			srv.SetThread(g, map[string]any{"id": threadID, "name": name, "parent_id": strconv.FormatUint(base, 10), "type": 11})
		case 7:
			srv.DeleteThread(g, threadID)
		case 8:
			srv.UpdateGuild(g, map[string]any{"name": name})
		}
		*changes++
		time.Sleep(time.Millisecond)
	}
}

// The milestone 9 check: instances that join while channels are being
// changed end with the fake server's state, each for its own partitions.
func TestLateJoinerState(t *testing.T) {
	var guilds []uint64
	var fg []fakediscord.Guild
	for i := uint64(1); i <= 12; i++ {
		g := i << 22
		guilds = append(guilds, g)
		parent := strconv.FormatUint(g+1000, 10)
		fg = append(fg, fakediscord.Guild{ID: g, Data: map[string]any{
			"channels": []any{map[string]any{"id": parent, "name": "general", "type": 0}},
			"threads":  []any{map[string]any{"id": strconv.FormatUint(g+3000, 10), "name": "first", "parent_id": parent, "type": 11}},
		}})
	}
	e := startDGWWith(t, fakediscord.Config{Guilds: fg}, "GUILD_MESSAGES")

	stop := make(chan struct{})
	var wg sync.WaitGroup
	changes := 0
	wg.Add(1)
	go func() { defer wg.Done(); churn(e.srv, guilds, stop, &changes) }()
	time.Sleep(time.Second)
	// Late joiners: the first takes both partitions, then hands one over.
	a := e.startState("a", "state", "PARTITIONS=2")
	time.Sleep(500 * time.Millisecond)
	b := e.startState("b", "state", "PARTITIONS=2")
	time.Sleep(3 * time.Second)
	close(stop)
	wg.Wait()
	t.Logf("%d changes while the instances joined", changes)

	want := map[string]guildView{}
	for _, g := range guilds {
		st, _ := e.srv.Guild(g)
		want[strconv.FormatUint(g, 10)] = viewOf(st)
	}
	var last [2]stateDump
	check := func() string {
		owner := map[string]string{}
		for i, p := range []*proc{a, b} {
			var d stateDump
			if err := json.Unmarshal([]byte(p.ask(t, "state", "state")), &d); err != nil {
				t.Fatal(err)
			}
			last[i] = d
			if len(d.Partitions) != 1 {
				return fmt.Sprintf("%s has partitions %v", p.label, d.Partitions)
			}
			for id := range d.Guilds {
				gid, _ := strconv.ParseUint(id, 10, 64)
				if broker.Slot(gid)%2 != d.Partitions[0] {
					return fmt.Sprintf("%s keeps guild %s of another partition", p.label, id)
				}
				owner[id] = p.label
			}
		}
		for id, w := range want {
			p := map[string]int{"a": 0, "b": 1}[owner[id]]
			if owner[id] == "" {
				return "no instance has guild " + id
			}
			if got := last[p].Guilds[id]; !sameView(got, w) {
				return fmt.Sprintf("guild %s: %+v, want %+v\ndgw has %s", id, got, w, []*proc{a, b}[p].ask(t, "snapshot "+id, "snapshot"))
			}
		}
		return ""
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		msg := check()
		if msg == "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(msg)
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Logf("a: %d guilds, b: %d guilds, all equal to the fake server's", len(last[0].Guilds), len(last[1].Guilds))
}

// The milestone 9 check: two instances requesting members at once each get
// only their own chunks.
func TestMembersToEachCaller(t *testing.T) {
	const guild = 7 << 22
	e := startDGWWith(t, fakediscord.Config{Guilds: []fakediscord.Guild{{ID: guild, Members: 4500}}}, "GUILD_MESSAGES")
	procs := []*proc{e.startState("a", "members"), e.startState("b", "members")}
	type res struct{ Count, Unique int }
	out := make([]res, len(procs))
	var wg sync.WaitGroup
	for i, p := range procs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = json.Unmarshal([]byte(p.ask(t, "members "+strconv.Itoa(guild), "members")), &out[i])
		}()
	}
	wg.Wait()
	for i, r := range out {
		// Five chunks each: a chunk of the other request would show up as
		// duplicate members.
		if r.Count != 4500 || r.Unique != 4500 {
			t.Fatalf("instance %d got %+v, want 4500 members once each", i, r)
		}
	}
	var requests int
	for _, c := range e.srv.Commands() {
		if c.Op == 8 {
			requests++
		}
	}
	if requests != 2 {
		t.Fatalf("%d member requests reached Discord", requests)
	}
}
