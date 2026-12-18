package e2e

import (
	"bufio"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/test/fakediscord"
)

// The echo bot in examples/echo, run as is against dgw and the fake
// server: "!echo <text>" gets <text> back as a reply; bots and other
// messages get nothing.
func TestEchoBot(t *testing.T) {
	e := startDGWWith(t, fakediscord.Config{}, "GUILD_MESSAGES")
	echo := filepath.Join(filepath.Dir(fixture), "../../../../examples/echo/echo.ts")
	cmd := exec.Command("node", echo)
	cmd.Env = append(os.Environ(), "AMQP_URL="+rabbit.URL, "NAMESPACE="+e.ns)
	stdout, _ := cmd.StdoutPipe()
	stderr := &lockedBuffer{}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	ready := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		for sc.Scan() {
			if strings.HasPrefix(sc.Text(), "echo bot ready") {
				ready <- sc.Text()
			}
		}
	}()
	select {
	case line := <-ready:
		t.Log(line)
	case <-time.After(30 * time.Second):
		t.Fatalf("echo bot did not start; stderr:\n%s", stderr.String())
	}
	// It asked for MESSAGE_CONTENT: wait until the handover is over, i.e.
	// the only connected session has it. Until the switch, the old session
	// publishes messages without their content (after it, they are held
	// for the new session's copy), and the switch is not visible here.
	waitFor(t, "the echo bot's intents", func() bool {
		ss := e.srv.Sessions()
		n, content := 0, false
		for _, s := range ss {
			if s.Connected {
				n++
				content = s.Intents&(1<<15) != 0
			}
		}
		return n == 1 && content
	})

	const guild = 3 << 22
	msg := func(id, content string, bot bool) {
		e.srv.Dispatch(fakediscord.Event{Name: "MESSAGE_CREATE", GuildID: guild, Data: map[string]any{
			"id": id, "channel_id": "77", "guild_id": "12582912", "content": content,
			"author": map[string]any{"id": "5", "username": "u", "bot": bot},
		}})
	}
	msg("1001", "hello there", false)
	msg("1002", "!echo from a bot", true)
	msg("1003", "!echo hi <@1>", false)
	waitFor(t, "the reply", func() bool { return len(e.srv.RESTRequests()) > 0 })
	time.Sleep(500 * time.Millisecond) // nothing else follows
	reqs := e.srv.RESTRequests()
	if len(reqs) != 1 || reqs[0].Method != "POST" || reqs[0].Path != "/api/v10/channels/77/messages" {
		t.Fatalf("requests %+v; stderr:\n%s", reqs, stderr.String())
	}
	var body struct {
		Content          string `json:"content"`
		MessageReference struct {
			MessageID string `json:"message_id"`
		} `json:"message_reference"`
		AllowedMentions struct {
			Parse []string `json:"parse"`
		} `json:"allowed_mentions"`
	}
	if err := json.Unmarshal(reqs[0].Body, &body); err != nil {
		t.Fatal(err)
	}
	if body.Content != "hi <@1>" || body.MessageReference.MessageID != "1003" || body.AllowedMentions.Parse == nil {
		t.Fatalf("reply %s", reqs[0].Body)
	}
	if h := reqs[0].Header.Get("Authorization"); h != "Bot "+e.srv.Token() {
		t.Fatalf("authorization %q", h)
	}
}
