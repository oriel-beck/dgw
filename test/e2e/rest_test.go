package e2e

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/test/fakediscord"
)

// The milestone 8 check: four client processes flooding one channel through
// the REST proxy cause no 429. The proxy learns the bucket from the first
// response; before that it sends one request at a time.
func TestRESTFloodOneChannel(t *testing.T) {
	const processes, each = 4, 10
	e := startDGWWith(t, fakediscord.Config{REST: fakediscord.RESTConfig{BucketLimit: 5, BucketWindow: 500 * time.Millisecond}},
		"GUILD_MESSAGES")
	flood := filepath.Join(filepath.Dir(fixture), "flood.ts")
	type proc struct {
		cmd    *exec.Cmd
		done   chan []int
		stderr *lockedBuffer
	}
	var procs []proc
	for i := range processes {
		cmd := exec.Command("node", flood)
		cmd.Env = append(os.Environ(), "AMQP_URL="+rabbit.URL, "NAMESPACE="+e.ns, "SERVICE=flood",
			fmt.Sprintf("LABEL=p%d", i), fmt.Sprint("COUNT=", each), "CHANNEL=1")
		stdout, _ := cmd.StdoutPipe()
		stderr := &lockedBuffer{}
		cmd.Stderr = stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
		ready, done := make(chan struct{}), make(chan []int, 1)
		go func() {
			sc := bufio.NewScanner(stdout)
			for sc.Scan() {
				line := sc.Text()
				switch {
				case line == "ready":
					close(ready)
				case strings.HasPrefix(line, "done "):
					var st []int
					_ = json.Unmarshal([]byte(strings.TrimPrefix(line, "done ")), &st)
					done <- st
				}
			}
		}()
		select {
		case <-ready:
		case <-time.After(30 * time.Second):
			t.Fatalf("process %d did not register:\n%s", i, stderr.String())
		}
		procs = append(procs, proc{cmd, done, stderr})
	}
	start := time.Now()
	for _, p := range procs {
		_ = p.cmd.Process.Signal(syscall.SIGUSR2)
	}
	for i, p := range procs {
		select {
		case st := <-p.done:
			for _, s := range st {
				if s != 200 {
					t.Errorf("process %d got %v", i, st)
					break
				}
			}
		case <-time.After(60 * time.Second):
			t.Fatalf("process %d did not finish; Discord %+v; stderr:\n%s", i, e.srv.RESTStats(), p.stderr.String())
		}
	}
	took := time.Since(start)
	st := e.srv.RESTStats()
	if st.Limited != 0 || st.Requests != processes*each {
		t.Fatalf("Discord: %+v", st)
	}
	// Every request carried the bot token, not the secret, and the label.
	for _, r := range e.srv.RESTRequests() {
		if r.Header.Get("Authorization") != "Bot "+e.srv.Token() || r.Header.Get("X-Dgw-Service") != "" {
			t.Fatalf("forwarded headers %v", r.Header)
		}
	}
	t.Logf("%d requests from %d processes in %v (bucket: 5 per 500 ms), no 429", processes*each, processes, took.Round(time.Millisecond))
}
