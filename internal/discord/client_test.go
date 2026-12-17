package discord

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/oriel-beck/dgw/spec"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

func TestClient(t *testing.T) {
	srv := fakediscord.New(fakediscord.Config{Shards: 3, MaxConcurrency: 2, SessionStartTotal: 1000})
	defer srv.Close()
	c := &Client{BaseURL: srv.URL() + "/api/v10", Token: srv.Token()}

	gb, err := c.GatewayBot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if gb.URL != srv.GatewayURL() || gb.Shards != 3 || gb.SessionStartLimit.MaxConcurrency != 2 ||
		gb.SessionStartLimit.Total != 1000 || gb.SessionStartLimit.Remaining != 1000 {
		t.Fatalf("gateway/bot %+v", gb)
	}
	app, err := c.Application(context.Background())
	if err != nil || app.ID != "1000" || app.Flags == 0 {
		t.Fatalf("application %+v, %v", app, err)
	}

	bad := &Client{BaseURL: srv.URL() + "/api/v10", Token: "wrong"}
	_, err = bad.GatewayBot(context.Background())
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Status != 401 {
		t.Fatalf("err %v", err)
	}
}

func TestPrivilegedIntents(t *testing.T) {
	for _, tc := range []struct {
		flags uint64
		want  []string
	}{
		{0, nil},
		{FlagGatewayGuildMembersLimited | FlagGatewayMessageContent, []string{"GUILD_MEMBERS", "MESSAGE_CONTENT"}},
		{FlagGatewayPresence, []string{"GUILD_PRESENCES"}},
	} {
		got := spec.Names(Application{Flags: tc.flags}.PrivilegedIntents())
		if !slices.Equal(got, tc.want) {
			t.Errorf("flags %b: %v, want %v", tc.flags, got, tc.want)
		}
	}
}
