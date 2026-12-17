package rest

import "testing"

func TestParseRoute(t *testing.T) {
	cases := []struct {
		method, path   string
		key, major, lg string
		own, callback  bool
	}{
		{"POST", "/channels/1/messages", "POST /channels/1/messages", "1", "POST /channels/1/messages", false, false},
		{"PATCH", "/channels/1/messages/22", "PATCH /channels/1/messages/:id", "1", "PATCH /channels/1/messages/:id", false, false},
		{"PUT", "/channels/1/messages/22/reactions/%F0%9F%91%8D/@me", "PUT /channels/1/messages/:id/reactions/%F0%9F%91%8D/@me", "1",
			"PUT /channels/1/messages/:id/reactions/%F0%9F%91%8D/@me", false, false},
		{"PUT", "/guilds/3/members/44/roles/55", "PUT /guilds/3/members/:id/roles/:id", "3", "PUT /guilds/3/members/:id/roles/:id", false, false},
		{"GET", "/users/@me/guilds", "GET /users/@me/guilds", "", "GET /users/@me/guilds", false, false},
		{"GET", "/users/123", "GET /users/:id", "", "GET /users/:id", false, false},
		{"POST", "/interactions/7/sekrit/callback", "POST /interactions/:id/:token/callback", "", "POST /interactions/:id/:token/callback", true, true},
		{"POST", "/webhooks/8/sekrit", "POST /webhooks/8/sekrit", "8/sekrit", "POST /webhooks/8/:token", true, false},
		{"PATCH", "/webhooks/8/sekrit/messages/9", "PATCH /webhooks/8/sekrit/messages/:id", "8/sekrit", "PATCH /webhooks/8/:token/messages/:id", true, false},
		{"GET", "/webhooks/8", "GET /webhooks/8", "8", "GET /webhooks/8", false, false},
	}
	for _, c := range cases {
		r := parseRoute(c.method, c.path)
		if r.key != c.key || r.major != c.major || r.log != c.lg || r.ownToken != c.own || r.callback != c.callback {
			t.Errorf("%s %s: %+v", c.method, c.path, r)
		}
	}
}
