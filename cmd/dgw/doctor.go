package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/oriel-beck/dgw/internal/config"
	"github.com/oriel-beck/dgw/internal/gateway"
	"github.com/oriel-beck/dgw/internal/rabbitadmin"
	"github.com/oriel-beck/dgw/internal/store"
)

// runDoctor is "dgw doctor": it checks the settings, RabbitMQ, the state
// and each joined bot, and explains every problem. It changes nothing. It
// calls Discord with each bot's token but never logs in. Exit 0: no
// failures (warnings may remain); 1: a failure; 2: the settings do not load.
//
// Opening a PostgreSQL state applies pending migrations, as dgw does at
// its start.
func runDoctor(args []string, stdout, stderr io.Writer) int {
	if len(args) != 0 {
		fmt.Fprint(stderr, "usage: dgw doctor\n")
		return 2
	}
	cfg, err := config.FromEnv()
	if err != nil {
		fmt.Fprintf(stderr, "dgw doctor: the settings do not load; fix the setting named below "+
			"(docs/rest-cli-and-config.md lists them):\n%v\n", err)
		return 2
	}
	ctx := context.Background()
	findings := settingsFindings(cfg)
	findings = append(findings, rabbitFindings(ctx, cfg)...)
	st, stateFindings := openStateFindings(ctx, cfg)
	findings = append(findings, stateFindings...)
	if st != nil {
		defer st.Close()
		findings = append(findings, gateway.Diagnose(ctx, gateway.DiagnoseConfig{
			Store: st, Box: cfg.Box, APIURL: cfg.APIURL,
			HTTP: &http.Client{Timeout: 30 * time.Second},
		})...)
	}
	return report(findings, stdout)
}

func settingsFindings(cfg config.Config) []gateway.Finding {
	var out []gateway.Finding
	out = append(out, gateway.Finding{Severity: gateway.OK, Check: "settings",
		Detail: fmt.Sprintf("loaded (broker %s, isolation %s)", config.RedactURL(cfg.AMQPURL), cfg.Isolation)})
	if n := cfg.JoinKeys.Len(); n > 1 {
		out = append(out, gateway.Finding{Severity: gateway.Warn, Check: "join key",
			Detail: fmt.Sprintf("%d join key hashes are accepted, while a key is being replaced", n),
			Fix:    "once every instance uses the new key, remove the old hash from JOIN_KEY_HASH"})
	}
	if !cfg.AllowTokens {
		out = append(out, gateway.Finding{Severity: gateway.Fail, Check: "broker",
			Detail: "the broker address is plain AMQP to a public host, so every registration is refused",
			Fix: "use amqps:// for AMQP_URL, or set BROKER_PRIVATE=true if the network is private " +
				"(ALLOW_PLAINTEXT_TOKENS=true for local development)"})
	}
	if cfg.Isolation == gateway.IsolationPrefix {
		out = append(out, gateway.Finding{Severity: gateway.Warn, Check: "isolation",
			Detail: "ISOLATION=prefix: every bot shares one vhost; anyone with broker access can read every bot's events",
			Fix:    "use the default ISOLATION=vhost unless the bots must share a vhost"})
	}
	return out
}

// rabbitFindings checks that AMQP_URL connects and, with vhost isolation,
// that RABBITMQ_ADMIN_URL reaches the management API as an administrator
// (dgw creates each bot's vhost and user through it).
func rabbitFindings(ctx context.Context, cfg config.Config) []gateway.Finding {
	conn, err := amqp.DialConfig(cfg.AMQPURL, amqp.Config{
		Dial:       amqp.DefaultDial(5 * time.Second),
		Properties: amqp.Table{"connection_name": "dgw doctor"},
	})
	if err != nil {
		return []gateway.Finding{{Severity: gateway.Fail, Check: "RabbitMQ",
			Detail: fmt.Sprintf("cannot connect to %s: %v", config.RedactURL(cfg.AMQPURL), err),
			Fix:    "check AMQP_URL: RabbitMQ must be running and reachable from this host, and the login and vhost in the URL must be right"}}
	}
	conn.Close()
	out := []gateway.Finding{{Severity: gateway.OK, Check: "RabbitMQ",
		Detail: "connected to " + config.RedactURL(cfg.AMQPURL)}}
	if cfg.Isolation != gateway.IsolationVhost {
		return out
	}
	admin, err := rabbitadmin.New(cfg.AdminURL)
	if err == nil {
		err = admin.Check(ctx)
	}
	if err != nil {
		return append(out, gateway.Finding{Severity: gateway.Fail, Check: "RabbitMQ management",
			Detail: err.Error(),
			Fix: "RABBITMQ_ADMIN_URL must reach the management API (the management plugin, port 15672; " +
				"15671 over TLS) with an administrator's login: dgw creates each bot's vhost and user through it"})
	}
	return append(out, gateway.Finding{Severity: gateway.OK, Check: "RabbitMQ management",
		Detail: "the administrator login works"})
}

// openStateFindings opens the state the running dgw uses. A missing SQLite
// file is not a problem: dgw has not run here yet.
func openStateFindings(ctx context.Context, cfg config.Config) (store.Store, []gateway.Finding) {
	if cfg.DatabaseURL == "" {
		path := cfg.SQLitePath
		if path == "" {
			path = "dgw.db"
		}
		if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) {
			return nil, []gateway.Finding{{Severity: gateway.OK, Check: "state",
				Detail: "no state file at " + path + " yet: dgw has not run here"}}
		}
	}
	st, where, err := openState(ctx, cfg.DatabaseURL, cfg.SQLitePath, true)
	if err != nil {
		return nil, []gateway.Finding{{Severity: gateway.Fail, Check: "state",
			Detail: fmt.Sprintf("opening %s: %v", where, err),
			Fix:    "check DATABASE_URL (PostgreSQL must be reachable) or SQLITE_PATH (readable and writable)"}}
	}
	return st, []gateway.Finding{{Severity: gateway.OK, Check: "state", Detail: "opened " + where}}
}

// report prints the findings with their fixes and returns the exit code.
func report(findings []gateway.Finding, stdout io.Writer) int {
	fails, warns := 0, 0
	for _, f := range findings {
		switch f.Severity {
		case gateway.Fail:
			fails++
		case gateway.Warn:
			warns++
		}
		fmt.Fprintf(stdout, "%-4s  %-20s %s\n", f.Severity, f.Check, f.Detail)
		if f.Fix != "" {
			fmt.Fprintf(stdout, "      fix: %s\n", f.Fix)
		}
	}
	switch {
	case fails > 0:
		fmt.Fprintf(stdout, "\n%d failure(s), %d warning(s). Fix the failures first.\n", fails, warns)
		return 1
	case warns > 0:
		fmt.Fprintf(stdout, "\nNo failures, %d warning(s).\n", warns)
	default:
		fmt.Fprintln(stdout, "\nAll checks passed.")
	}
	return 0
}
