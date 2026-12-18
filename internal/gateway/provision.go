package gateway

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"net"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/oriel-beck/dgw/internal/broker"
	"github.com/oriel-beck/dgw/internal/control"
	"github.com/oriel-beck/dgw/internal/rabbitadmin"
)

// Isolation modes (ISOLATION).
const (
	// IsolationVhost gives each bot its own vhost and RabbitMQ user (needs
	// the management API).
	IsolationVhost = "vhost"
	// IsolationPrefix puts every bot in AMQP_URL's vhost with a name
	// prefix each: anyone with broker access can read every bot.
	IsolationPrefix = "prefix"
)

// BotLimits are the RabbitMQ limits set on each bot's vhost and user.
type BotLimits struct {
	MaxConnections int // vhost and user (BOT_MAX_CONNECTIONS, default 100)
	MaxChannels    int // user (BOT_MAX_CHANNELS, default 500)
	MaxQueues      int // vhost (BOT_MAX_QUEUES, default 200)
}

func (l *BotLimits) defaults() {
	if l.MaxConnections <= 0 {
		l.MaxConnections = 100
	}
	if l.MaxChannels <= 0 {
		l.MaxChannels = 500
	}
	if l.MaxQueues <= 0 {
		l.MaxQueues = 200
	}
}

// login is a bot's RabbitMQ user, as saved (the password sealed with
// TOKEN_KEY under the label "login:<app>").
type login struct {
	User      string    `json:"user"`
	Password  []byte    `json:"password"`
	Rotations int       `json:"rotations"`
	Old       []oldUser `json:"old,omitempty"`
}

// oldUser is a user replaced by rotate_credentials, deleted after Until
// (Unix ms).
type oldUser struct {
	Name  string `json:"name"`
	Until int64  `json:"until"`
}

// provisioner creates and deletes what a bot needs in RabbitMQ.
type provisioner interface {
	// control is where dgw consumes control requests.
	control() broker.Endpoint
	// endpoint is where dgw keeps the bot's exchanges and queues.
	endpoint(app uint64) broker.Endpoint
	// vhosts reports whether bots get vhosts and users of their own.
	vhosts() bool
	// ensureBot creates (or repairs) the bot's vhost and user with this
	// password. Repeatable.
	ensureBot(ctx context.Context, app uint64, user, password string) error
	// deleteUsers deletes users; deleteBot deletes the vhost.
	deleteUsers(ctx context.Context, users []string) error
	deleteBot(ctx context.Context, app uint64) error
	// botUsers lists every user of the bot.
	botUsers(ctx context.Context, app uint64) ([]string, error)
	// userName is the bot's user after n rotations.
	userName(app uint64, rotations int) string
	vhost(app uint64) string
}

// vhostProvisioner gives each bot a vhost and user through the
// management API.
type vhostProvisioner struct {
	admin   *rabbitadmin.Client
	amqpURL *url.URL // dgw's own login
	dgwUser string
	ns      string
	limits  BotLimits
}

func newVhostProvisioner(admin *rabbitadmin.Client, amqpURL, ns string, limits BotLimits) (*vhostProvisioner, error) {
	u, err := url.Parse(amqpURL)
	if err != nil {
		return nil, fmt.Errorf("AMQP_URL: %w", err)
	}
	user := "guest"
	if u.User != nil {
		user = u.User.Username()
	}
	limits.defaults()
	return &vhostProvisioner{admin: admin, amqpURL: u, dgwUser: user, ns: ns, limits: limits}, nil
}

// BootstrapVhost is the vhost holding only the control exchange, and the
// name of the user instances reach it with.
func BootstrapVhost(ns string) string { return ns + "-bootstrap" }

func (p *vhostProvisioner) vhosts() bool { return true }

func (p *vhostProvisioner) urlFor(vhost string) string {
	u := *p.amqpURL
	u.Path = "/" + vhost
	u.RawPath = "/" + url.PathEscape(vhost)
	return u.String()
}

func (p *vhostProvisioner) control() broker.Endpoint {
	return broker.Endpoint{URL: p.urlFor(BootstrapVhost(p.ns)), Names: broker.Names{Namespace: p.ns}}
}

func (p *vhostProvisioner) vhost(app uint64) string { return p.ns + "-" + strconv.FormatUint(app, 10) }

func (p *vhostProvisioner) endpoint(app uint64) broker.Endpoint {
	return broker.Endpoint{URL: p.urlFor(p.vhost(app)), Names: broker.Names{Namespace: p.ns}}
}

func (p *vhostProvisioner) userName(app uint64, rotations int) string {
	if rotations == 0 {
		return p.vhost(app)
	}
	return p.vhost(app) + "-r" + strconv.Itoa(rotations)
}

// ensureBootstrap creates the bootstrap vhost and user: the user may
// publish to the control exchange and use direct reply-to, nothing else.
func (p *vhostProvisioner) ensureBootstrap(ctx context.Context, password string) error {
	vh := BootstrapVhost(p.ns)
	steps := []func() error{
		func() error { return p.admin.PutVhost(ctx, vh) },
		func() error {
			return p.admin.PutPermissions(ctx, vh, p.dgwUser, rabbitadmin.Permissions{Configure: ".*", Write: ".*", Read: ".*"})
		},
		func() error { return p.admin.PutUser(ctx, vh, password) },
		func() error {
			names := broker.Names{Namespace: p.ns}
			return p.admin.PutPermissions(ctx, vh, vh, rabbitadmin.Permissions{
				Configure: "^$", Write: "^" + regexp.QuoteMeta(names.Control()) + "$", Read: "^$"})
		},
	}
	for _, step := range steps {
		if err := step(); err != nil {
			return err
		}
	}
	return nil
}

func (p *vhostProvisioner) ensureBot(ctx context.Context, app uint64, user, password string) error {
	vh := p.vhost(app)
	names := broker.Names{Namespace: p.ns}
	steps := []func() error{
		func() error { return p.admin.PutVhost(ctx, vh) },
		func() error { return p.admin.PutVhostLimit(ctx, vh, "max-connections", p.limits.MaxConnections) },
		func() error { return p.admin.PutVhostLimit(ctx, vh, "max-queues", p.limits.MaxQueues) },
		func() error {
			// Caps on every queue: services may ask for less, never more.
			return p.admin.PutPolicy(ctx, vh, "dgw-limits", rabbitadmin.Policy{Pattern: ".*", ApplyTo: "queues",
				Definition: map[string]any{"message-ttl": 10 * 60 * 1000, "max-length-bytes": 1 << 30}})
		},
		func() error {
			return p.admin.PutPermissions(ctx, vh, p.dgwUser, rabbitadmin.Permissions{Configure: ".*", Write: ".*", Read: ".*"})
		},
		func() error { return p.admin.PutUser(ctx, user, password) },
		func() error { return p.admin.PutUserLimit(ctx, user, "max-connections", p.limits.MaxConnections) },
		func() error { return p.admin.PutUserLimit(ctx, user, "max-channels", p.limits.MaxChannels) },
		func() error {
			return p.admin.PutPermissions(ctx, vh, user, rabbitadmin.Permissions{
				Configure: "^$", Write: "^$", Read: "^" + regexp.QuoteMeta(names.Namespace) + `\.q\..*`})
		},
	}
	for _, step := range steps {
		if err := step(); err != nil {
			return err
		}
	}
	return nil
}

func (p *vhostProvisioner) botUsers(ctx context.Context, app uint64) ([]string, error) {
	base := p.vhost(app)
	users, err := p.admin.Users(ctx, base)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, u := range users {
		if u == base || strings.HasPrefix(u, base+"-r") {
			out = append(out, u)
		}
	}
	return out, nil
}

func (p *vhostProvisioner) deleteUsers(ctx context.Context, users []string) error {
	for _, u := range users {
		if err := p.admin.DeleteUser(ctx, u); err != nil {
			return err
		}
	}
	return nil
}

func (p *vhostProvisioner) deleteBot(ctx context.Context, app uint64) error {
	return p.admin.DeleteVhost(ctx, p.vhost(app))
}

// prefixProvisioner keeps every bot in AMQP_URL's vhost, each under its own
// namespace; instances use the operator's login.
type prefixProvisioner struct {
	amqpURL string
	ns      string
}

func (p *prefixProvisioner) vhosts() bool { return false }
func (p *prefixProvisioner) control() broker.Endpoint {
	return broker.Endpoint{URL: p.amqpURL, Names: broker.Names{Namespace: p.ns}}
}
func (p *prefixProvisioner) vhost(app uint64) string { return "" }
func (p *prefixProvisioner) endpoint(app uint64) broker.Endpoint {
	return broker.Endpoint{URL: p.amqpURL, Names: broker.Names{Namespace: p.ns + "-" + strconv.FormatUint(app, 10)}}
}
func (p *prefixProvisioner) userName(uint64, int) string                             { return "" }
func (p *prefixProvisioner) ensureBot(context.Context, uint64, string, string) error { return nil }
func (p *prefixProvisioner) botUsers(context.Context, uint64) ([]string, error)      { return nil, nil }
func (p *prefixProvisioner) deleteUsers(context.Context, []string) error             { return nil }
func (p *prefixProvisioner) deleteBot(context.Context, uint64) error                 { return nil }

// brokerLogin is the reply's login for a bot ("" user: none).
func brokerLogin(p provisioner, app uint64, user, password string) *control.BrokerLogin {
	if !p.vhosts() || user == "" {
		return nil
	}
	return &control.BrokerLogin{Vhost: p.vhost(app), Username: user, Password: password}
}

// randomPassword is 32 random bytes, unpadded base64url.
func randomPassword() string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

// PrivateBroker reports whether tokens may travel to this broker over its
// URL: amqps://, or a host that is loopback, a private (RFC 1918) or
// unique local (ULA) address, or a single-label name (a container or LAN
// host name).
func PrivateBroker(amqpURL string) bool {
	u, err := url.Parse(amqpURL)
	if err != nil {
		return false
	}
	if u.Scheme == "amqps" {
		return true
	}
	host := u.Hostname()
	if host == "localhost" {
		return true
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback() || ip.IsPrivate()
	}
	return host != "" && !strings.Contains(host, ".")
}
