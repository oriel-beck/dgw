package dgwdisgo

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/disgoorg/disgo/gateway"
)

func TestIntentNames(t *testing.T) {
	got := IntentNames(gateway.IntentGuilds | gateway.IntentGuildMessages | gateway.IntentMessageContent)
	want := []string{"GUILDS", "GUILD_MESSAGES", "MESSAGE_CONTENT"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
}

func TestRewriteTransport(t *testing.T) {
	var gotPath, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	rt, err := RewriteTransport(srv.URL+"/api/v10", "sec-123", http.DefaultTransport)
	if err != nil {
		t.Fatal(err)
	}
	req, _ := http.NewRequest(http.MethodGet, "https://discord.com/api/v10/channels/10/messages", nil)
	resp, err := rt.RoundTrip(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if gotPath != "/api/v10/channels/10/messages" || gotAuth != "Bot sec-123" {
		t.Fatalf("got path=%q auth=%q", gotPath, gotAuth)
	}
}
