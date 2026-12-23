package main

import (
	"context"
	"fmt"
	"io"
	"net/url"

	"github.com/oriel-beck/dgw/internal/config"
	"github.com/oriel-beck/dgw/internal/gateway"
	"github.com/oriel-beck/dgw/internal/link"
)

// runJoinInfo prints what bot instances connect to: the bootstrap vhost,
// user and password (BOOTSTRAP_PASSWORD, or the one dgw generated and
// saved on its first start).
func runJoinInfo(args []string, stdout, stderr io.Writer) int {
	if len(args) != 0 {
		fmt.Fprint(stderr, "usage: dgw join-info\n")
		return 2
	}
	cfg, err := config.FromEnv()
	if err != nil {
		fmt.Fprintf(stderr, "dgw: bad settings:\n%v\n", err)
		return 2
	}
	if cfg.Transport == gateway.TransportGateway {
		fmt.Fprintf(stdout, "TRANSPORT=gateway: instances connect to dgw itself, at the address they reach REST_LISTEN (%s) at,\n"+
			"e.g. ws://<host>:<port>%s, and register with the join key and their bot token.\n", cfg.RESTListen, link.Path)
		return 0
	}
	if cfg.Isolation == "prefix" {
		fmt.Fprintf(stdout, "ISOLATION=prefix: instances connect with AMQP_URL's login and vhost (%s)\n"+
			"and register with the join key and their bot token.\n", config.RedactURL(cfg.AMQPURL))
		return 0
	}
	password := cfg.BootstrapPassword
	if password == "" {
		st, where, err := openState(context.Background(), cfg.DatabaseURL, cfg.SQLitePath, false)
		if err != nil {
			fmt.Fprintf(stderr, "dgw join-info: opening %s: %v\n", where, err)
			return 1
		}
		defer st.Close()
		sealed, ok, err := st.LoadValue(context.Background(), gateway.KeyBootstrapPassword)
		if err != nil {
			fmt.Fprintf(stderr, "dgw join-info: %v\n", err)
			return 1
		}
		if !ok {
			fmt.Fprint(stderr, "dgw join-info: no bootstrap password yet: start dgw once (it generates one), or set BOOTSTRAP_PASSWORD\n")
			return 1
		}
		b, err := cfg.Box.Open(gateway.BootstrapPasswordLabel, sealed)
		if err != nil {
			fmt.Fprintf(stderr, "dgw join-info: the saved password does not open with this TOKEN_KEY: %v\n", err)
			return 1
		}
		password = string(b)
	}
	vhost := gateway.BootstrapVhost(cfg.Namespace)
	u, err := url.Parse(cfg.AMQPURL)
	if err != nil {
		fmt.Fprintf(stderr, "dgw join-info: AMQP_URL: %v\n", err)
		return 1
	}
	u.User = url.UserPassword(vhost, password)
	u.Path, u.RawPath = "/"+vhost, "/"+url.PathEscape(vhost)
	u.RawQuery = ""
	fmt.Fprintf(stdout, `Bot instances connect to the bootstrap vhost and register there with the
join key (from dgw keygen) and their bot token:

  url       %s
  vhost     %s
  user      %s
  password  %s

The host is AMQP_URL's; use the address instances reach RabbitMQ at.
The reply to register gives each bot its own login and vhost.
`, u, vhost, vhost, password)
	return 0
}
