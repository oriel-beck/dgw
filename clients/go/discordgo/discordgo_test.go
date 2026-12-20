package dgwdiscordgo

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/bwmarrin/discordgo"
)

func TestIntentNames(t *testing.T) {
	got := IntentNames(discordgo.IntentsGuilds | discordgo.IntentsGuildMessages | discordgo.IntentMessageContent)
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

func TestApplyEventPopulatesStateAndRewritesREST(t *testing.T) {
	var gotPath, gotAuth string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		gotAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"99","channel_id":"10","content":"pong"}`))
	}))
	defer srv.Close()

	s, err := discordgo.New("Bot test-secret")
	if err != nil {
		t.Fatal(err)
	}
	base, _ := url.Parse(srv.URL + "/api/v10")
	s.Client = &http.Client{Transport: &rewriteTransport{base: base, next: http.DefaultTransport}}

	applyEvent(s, "READY", json.RawMessage(`{"v":10,"user":{"id":"1001","username":"bot"},"guilds":[{"id":"4194304","unavailable":true}]}`), nil)
	applyEvent(s, "GUILD_CREATE", json.RawMessage(`{"id":"4194304","name":"g1","unavailable":false,"channels":[{"id":"10","name":"general","type":0}]}`), nil)

	if s.State.User == nil || s.State.User.ID != "1001" {
		t.Fatalf("state user: %+v", s.State.User)
	}
	if len(s.State.Guilds) != 1 || s.State.Guilds[0].ID != "4194304" {
		t.Fatalf("state guilds: %+v", s.State.Guilds)
	}

	if _, err := s.ChannelMessageSend("10", "pong"); err != nil {
		t.Fatalf("ChannelMessageSend: %v", err)
	}
	if gotPath != "/api/v10/channels/10/messages" || gotAuth != "Bot test-secret" {
		t.Fatalf("REST rewrite: path=%q auth=%q", gotPath, gotAuth)
	}
}
