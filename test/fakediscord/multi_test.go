package fakediscord

import (
	"encoding/json"
	"net/http"
	"testing"
)

func TestMulti(t *testing.T) {
	a := New(Config{Token: "token-a", ApplicationID: 11})
	defer a.Close()
	b := New(Config{Token: "token-b", ApplicationID: 22})
	defer b.Close()
	m := NewMulti(a, b)
	defer m.Close()
	get := func(token string) (int, string) {
		req, _ := http.NewRequest("GET", m.URL()+"/api/v10/applications/@me", nil)
		req.Header.Set("Authorization", "Bot "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var app struct{ ID string }
		_ = json.NewDecoder(resp.Body).Decode(&app)
		return resp.StatusCode, app.ID
	}
	if code, id := get("token-a"); code != 200 || id != "11" {
		t.Fatalf("a: %d %s", code, id)
	}
	if code, id := get("token-b"); code != 200 || id != "22" {
		t.Fatalf("b: %d %s", code, id)
	}
	if code, _ := get("nope"); code != 401 {
		t.Fatalf("unknown token: %d", code)
	}
	// A reset token: the old one is refused, the new one reaches the bot.
	a.SetToken("token-a2")
	if code, _ := get("token-a"); code != 401 {
		t.Fatalf("old token: %d", code)
	}
	if code, id := get("token-a2"); code != 200 || id != "11" {
		t.Fatalf("new token: %d %s", code, id)
	}
}
