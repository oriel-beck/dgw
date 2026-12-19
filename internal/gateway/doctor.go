package gateway

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/discord"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/internal/store"
	"github.com/oriel-beck/dgw/spec"
)

// Severity is how a doctor check came out.
type Severity int

const (
	// OK: the check passed.
	OK Severity = iota
	// Warn: dgw works, but something will stop it soon or weakens it.
	Warn
	// Fail: something dgw needs does not work.
	Fail
)

// String is the label "dgw doctor" prints.
func (s Severity) String() string {
	switch s {
	case Warn:
		return "warn"
	case Fail:
		return "FAIL"
	}
	return "ok"
}

// Finding is the result of one check: what was looked at, what was found
// and, for a warning or a failure, what to do about it.
type Finding struct {
	Severity Severity
	Check    string
	Detail   string
	Fix      string
}

// DiagnoseConfig is what the bot checks read.
type DiagnoseConfig struct {
	Store store.Store
	// Box opens the saved tokens (TOKEN_KEY).
	Box *joinkey.Box
	// APIURL is Discord's REST base (DISCORD_API_URL).
	APIURL string
	HTTP   *http.Client
}

// Diagnose checks every bot in the state: its saved token opens with
// TOKEN_KEY, Discord accepts it, the privileged intents its sessions request
// are enabled for its application, and its login budget has room. It calls
// Discord with each token (GET /gateway/bot and GET /applications/@me) but
// never logs in and changes nothing.
func Diagnose(ctx context.Context, cfg DiagnoseConfig) []Finding {
	apps, err := cfg.Store.Apps(ctx)
	if err != nil {
		return []Finding{{Fail, "bots", fmt.Sprintf("listing the bots in the state: %v", err),
			"check that the state file (SQLITE_PATH or DATABASE_URL) can be read"}}
	}
	if len(apps) == 0 {
		return []Finding{{OK, "bots", "none has joined yet", ""}}
	}
	var out []Finding
	for _, app := range apps {
		out = append(out, diagnoseBot(ctx, cfg, app)...)
	}
	return out
}

func diagnoseBot(ctx context.Context, cfg DiagnoseConfig, app uint64) []Finding {
	name := fmt.Sprintf("bot %d", app)
	st := cfg.Store.App(app)
	sealed, ok, err := st.LoadValue(ctx, keyBotToken)
	if err != nil {
		return []Finding{{Fail, name, fmt.Sprintf("reading the saved token: %v", err),
			"check that the state file (SQLITE_PATH or DATABASE_URL) can be read"}}
	}
	if !ok {
		return []Finding{{Warn, name, "no token is saved",
			"no instance has joined this bot through dgw; instances join with the bot's token (see dgw join-info)"}}
	}
	token, err := cfg.Box.Open(tokenLabel(app), sealed)
	if err != nil {
		return []Finding{{Fail, name + " token", "the saved token does not open with TOKEN_KEY",
			"start dgw with the TOKEN_KEY the bot was joined with. The token cannot be recovered without it"}}
	}

	api := &discord.Client{BaseURL: cfg.APIURL, Token: string(token), HTTP: cfg.HTTP}
	gb, err := api.GatewayBot(ctx)
	if rejected(err) {
		return []Finding{{Fail, name + " token", "Discord rejected the token",
			"the token was probably reset or regenerated in the Developer Portal. An instance must join with the new token, which dgw then saves. Until then the bot cannot log in"}}
	}
	if err != nil {
		return []Finding{{Warn, name, fmt.Sprintf("asking Discord failed: %v", err),
			"check that this host can reach Discord (DISCORD_API_URL) and run dgw doctor again"}}
	}
	out := []Finding{{OK, name + " token", "Discord accepts it", ""}}

	appInfo, err := api.Application(ctx)
	if err != nil {
		out = append(out, Finding{Warn, name + " intents", fmt.Sprintf("GET /applications/@me: %v", err),
			"check that this host can reach Discord and run dgw doctor again"})
	} else {
		shards, err := st.LoadShards(ctx)
		if err != nil {
			out = append(out, Finding{Warn, name + " intents", fmt.Sprintf("reading the saved sessions: %v", err),
				"check that the state file can be read"})
		} else {
			var requested uint64
			for _, s := range shards {
				requested |= s.Intents
			}
			out = append(out, intentFinding(name, requested, appInfo.PrivilegedIntents()))
		}
	}

	limit := gb.SessionStartLimit
	out = append(out, loginFinding(name, limit))
	if p, err := control.LoadPending(ctx, st); err != nil {
		out = append(out, Finding{Warn, name + " intents", fmt.Sprintf("reading the pending intent change: %v", err),
			"check that the state file can be read"})
	} else if p != nil && p.Cost > limit.Remaining {
		out = append(out, Finding{Warn, name + " intents", fmt.Sprintf(
			"an intent change waiting for approval costs %d logins; %d are left today", p.Cost, limit.Remaining),
			"approve it after the reset (dgw intents status shows the cost)"})
	}
	return out
}

// intentFinding fails when a session requests a privileged intent the
// application does not have enabled: Discord refuses the session.
func intentFinding(name string, requested, enabled uint64) Finding {
	missing := requested & discord.PrivilegedIntentMask &^ enabled
	if missing != 0 {
		return Finding{Fail, name + " intents", fmt.Sprintf(
			"requests %s, which the application does not have enabled", strings.Join(spec.Names(missing), ", ")),
			"turn them on under Bot > Privileged Gateway Intents in the Developer Portal, or remove them from the registrations. Discord closes the session without them (4014, disallowed intents)"}
	}
	return Finding{OK, name + " intents", "the privileged intents it requests are enabled", ""}
}

// loginFinding warns when less than a tenth of the daily logins are left
// and fails when none are: no session can start until the reset.
func loginFinding(name string, l discord.SessionStartLimit) Finding {
	reset := (time.Duration(l.ResetAfter) * time.Millisecond).Round(time.Minute)
	switch {
	case l.Total > 0 && l.Remaining == 0:
		return Finding{Fail, name + " logins", fmt.Sprintf(
			"0 of %d logins left today: no session can start until the reset in %s", l.Total, reset),
			"wait for the reset. A saved session resumes without a login, so a restart that resumes still works; any session that must log in again, and any intent change, waits"}
	case l.Total > 0 && l.Remaining*10 < l.Total:
		return Finding{Warn, name + " logins", fmt.Sprintf(
			"%d of %d logins left today (reset in %s)", l.Remaining, l.Total, reset),
			"avoid changes that log every shard in again (intent changes, doubling the shard count) until the reset"}
	}
	return Finding{OK, name + " logins", fmt.Sprintf("%d of %d logins left today", l.Remaining, l.Total), ""}
}
