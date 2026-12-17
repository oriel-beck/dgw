package main

import (
	"net/http"
	"regexp"
	"strings"
	"syscall"
	"testing"
)

// The milestone 8 check, with the real binary at debug level: a wrong
// secret is rejected locally, and neither the bot token, the generated
// secret nor tokens in webhook or interaction paths appear in the output.
func TestRESTNoTokensInLogs(t *testing.T) {
	h := newHarness(t, "restlogs")
	cmd := h.start()
	var url string
	h.waitFor("the proxy's URL", func() bool {
		m := regexp.MustCompile(`"REST proxy listening" addr=\S+ url=(\S+)`).FindStringSubmatch(h.out.String())
		if m != nil {
			url = m[1]
		}
		return url != ""
	})
	call := func(path, auth string) int {
		req, _ := http.NewRequest("POST", url+path, strings.NewReader(`{"content":"x"}`))
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	if code := call("/channels/1/messages", "Bot wrong-secret-value"); code != 401 {
		t.Fatalf("wrong secret: %d", code)
	}
	if code := call("/channels/1/messages", "Bot "+token); code != 401 {
		t.Fatalf("the bot token works as the secret: %d", code)
	}
	if n := len(h.srv.RESTRequests()); n != 0 {
		t.Fatalf("Discord saw %d requests", n)
	}
	h.srv.FailNextREST("webhooks", 429) // logged as a retry
	if code := call("/webhooks/5/webhook-token-value", ""); code != 200 {
		t.Fatalf("webhook: %d", code)
	}
	if code := call("/interactions/6/interaction-token-value/callback", ""); code != 204 {
		t.Fatalf("callback: %d", code)
	}
	if err := h.stop(cmd, syscall.SIGTERM); err != nil {
		t.Fatalf("exit: %v", err)
	}
	out := h.out.String()
	if !strings.Contains(out, "wrong or missing secret") || !strings.Contains(out, "Discord answered 429") {
		t.Fatalf("expected log lines missing:\n%s", out)
	}
	secret := regexp.MustCompile(`[0-9a-f]{64}`).FindString(out)
	for _, s := range []string{token, "wrong-secret-value", "webhook-token-value", "interaction-token-value"} {
		if strings.Contains(out, s) {
			t.Fatalf("%q in the output", s)
		}
	}
	if secret != "" {
		t.Fatalf("a 64-hex value (the generated secret?) in the output: %s", secret)
	}
}
