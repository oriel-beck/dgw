package gateway

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/discord"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/test/fakediscord"
)

// otherBox has its own TOKEN_KEY.
func otherBox(t *testing.T) *joinkey.Box {
	t.Helper()
	k, err := joinkey.NewTokenKey()
	if err != nil {
		t.Fatal(err)
	}
	b, err := joinkey.NewBox(k)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// The rest role answers a token check only with a proof made with the same
// TOKEN_KEY, and passes Discord's answer through: the application for a
// good token, Discord's own 401 for a bad one.
func TestRESTRoleTokenCheck(t *testing.T) {
	fd := fakediscord.New(fakediscord.Config{Token: "token-7001", ApplicationID: 7001})
	defer fd.Close()
	box := otherBox(t)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	c := newTokenChecker(box, fd.URL()+"/api/v10", log)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !c.serve(w, r) {
			localError(w, http.StatusTeapot, `{"message":"not a token check","code":0}`)
		}
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	check := restRoleTokenCheck(srv.URL+"/api/v10", box, log)
	app, err := check(ctx, "token-7001")
	if err != nil || app.ID != "7001" {
		t.Fatalf("good token: %+v, %v", app, err)
	}
	_, err = check(ctx, "wrong")
	var ae *discord.APIError
	if !errors.As(err, &ae) || ae.Status != http.StatusUnauthorized || ae.Local || !rejected(err) {
		t.Fatalf("bad token: %v", err)
	}

	// Without the proof it is not a token check; with another TOKEN_KEY's
	// proof it is refused, without calling Discord.
	plain := &discord.Client{BaseURL: srv.URL + "/api/v10", Token: "token-7001"}
	if _, err := plain.Application(ctx); !errors.As(err, &ae) || ae.Status != http.StatusTeapot {
		t.Fatalf("no proof: %v", err)
	}
	before := fd.RESTStats()
	other := &discord.Client{BaseURL: srv.URL + "/api/v10", Token: "token-7001",
		HTTP: &http.Client{Transport: tokenCheckTransport{box: otherBox(t)}}}
	if _, err := other.Application(ctx); !errors.As(err, &ae) || ae.Status != http.StatusForbidden || !ae.Local {
		t.Fatalf("other TOKEN_KEY: %v", err)
	}
	if after := fd.RESTStats(); after != before {
		t.Fatalf("a refused check reached Discord: %+v -> %+v", before, after)
	}
}
