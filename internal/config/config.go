// Package config reads dgw's settings from the environment. Standalone mode
// needs only JOIN_KEY_HASH, TOKEN_KEY and AMQP_URL; bots join by
// registering with the join key and their token.
package config

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/oriel-beck/dgw/internal/discord"
	"github.com/oriel-beck/dgw/internal/joinkey"
	"github.com/oriel-beck/dgw/spec"
)

// Config is every setting.
type Config struct {
	// Transport is how events reach instances (TRANSPORT): rabbitmq
	// (default), or gateway: dgw keeps the queues in memory and instances
	// connect to it with a WebSocket. No RabbitMQ is needed then.
	Transport string
	// Compression of the Discord connections (COMPRESSION): zstd
	// (default) or off, which about halves the memory of small bots
	// (0.71 to 0.38 MB each, measured with 1,000) and costs bandwidth.
	Compression string
	// MemoryMax bounds the events held with TRANSPORT=gateway, for every
	// bot together (MEMORY_MAX_MB, default 256).
	MemoryMax int64
	AMQPURL   string
	Namespace string
	APIURL    string
	// Intents are always requested; registrations add to them. Default
	// none.
	Intents uint64
	// AllowedIntents limit registrations. Zero means every normal intent
	// plus the privileged ones enabled in the Developer Portal.
	AllowedIntents uint64
	// IntentPolicy is auto, approve or locked.
	IntentPolicy string
	Shards       int
	// AutoReshard doubles the shard count when a shard passes ReshardAt
	// servers (AUTO_RESHARD, default true; false: dgw only warns).
	AutoReshard bool
	// ReshardAt is that server count (RESHARD_AT, default 1800, below
	// Discord's 2,500 per shard).
	ReshardAt int
	// SQLitePath is the standalone store's file.
	SQLitePath string
	// QueueType is classic (default) or quorum, for service queues.
	QueueType string
	// ServiceTTL keeps a service's queues this long after its last
	// instance leaves. Default 24h.
	ServiceTTL time.Duration
	LogLevel   slog.Level
	LogFormat  string // text or json
	// Cache is where guild state for GET /dgw/v1/guilds is kept: memory
	// (the default, saved to the store; "on" is accepted too), redis (a
	// Redis or Valkey server at RedisURL, shared by a cluster) or off
	// (very large bots that don't need it).
	Cache    string
	RedisURL string

	// Role is the command: all (standalone), control, gateway or rest.
	Role string
	// DatabaseURL is PostgreSQL (DATABASE_URL): required by the cluster
	// roles, optional for dgw all (instead of SQLITE_PATH).
	DatabaseURL string
	// ID names this process in a cluster (DGW_ID; default the host name
	// and a random suffix).
	ID string
	// WorkerCapacity is how many shards a gateway worker holds
	// (WORKER_CAPACITY, default 32).
	WorkerCapacity int
	// RESTAdvertiseURL is how the other rest process reaches this one
	// (REST_ADVERTISE_URL; default from REST_LISTEN).
	RESTAdvertiseURL string

	// RESTListen is the REST proxy's address. Default 127.0.0.1:8833.
	RESTListen string
	// RESTURL is the proxy's base URL for instances. Default
	// http://<RESTListen>/api/v10.
	RESTURL string
	// RESTGlobalPerSecond is Discord's global limit for the bot. Default 50.
	RESTGlobalPerSecond int
	// RESTMaxBody caps one request body, RESTMaxTotalBody all bodies held
	// at once (bytes; defaults 100 MB and 256 MB).
	RESTMaxBody, RESTMaxTotalBody int64

	// JoinKeys check the join key instances register with (JOIN_KEY_HASH,
	// from dgw keygen; several hashes separated by commas while a key is
	// replaced). Box seals saved tokens and passwords (TOKEN_KEY).
	JoinKeys *joinkey.Verifier
	Box      *joinkey.Box
	// Isolation is vhost (default: a vhost and user per bot, created over
	// RabbitMQ's management API at AdminURL) or prefix (one vhost, a
	// namespace per bot).
	Isolation string
	// AdminURL defaults to http://<AMQP_URL's user:pass>@<its host>:15672
	// (https and 15671 for amqps://).
	AdminURL string
	// BootstrapPassword is the bootstrap user's password; empty generates
	// and saves one (dgw join-info prints it).
	BootstrapPassword string
	// AllowTokens: tokens and join keys may cross the broker connection,
	// because it is amqps://, the host is private, or BROKER_PRIVATE /
	// ALLOW_PLAINTEXT_TOKENS is true.
	AllowTokens bool
	// BotTTL: a bot with no live instance that long leaves. Default 24h.
	BotTTL time.Duration
	// Per-bot RabbitMQ limits (BOT_MAX_CONNECTIONS, BOT_MAX_CHANNELS,
	// BOT_MAX_QUEUES; defaults 100, 500, 200).
	BotMaxConnections, BotMaxChannels, BotMaxQueues int
}

// LogValue keeps passwords and keys out of logs.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("transport", c.Transport),
		slog.String("compression", c.Compression),
		slog.Int64("memory_max", c.MemoryMax),
		slog.String("amqp_url", RedactURL(c.AMQPURL)),
		slog.String("namespace", c.Namespace),
		slog.String("api_url", c.APIURL),
		slog.Any("intents", spec.Names(c.Intents)),
		slog.Any("allowed_intents", spec.Names(c.AllowedIntents)),
		slog.String("intent_policy", c.IntentPolicy),
		slog.Int("shards", c.Shards),
		slog.Bool("auto_reshard", c.AutoReshard),
		slog.Int("reshard_at", c.ReshardAt),
		slog.String("sqlite_path", c.SQLitePath),
		slog.String("queue_type", c.QueueType),
		slog.Duration("service_ttl", c.ServiceTTL),
		slog.String("rest_listen", c.RESTListen),
		slog.String("rest_url", c.RESTURL),
		slog.Int("join_key_hashes", c.JoinKeys.Len()),
		slog.String("isolation", c.Isolation),
		slog.String("rabbitmq_admin_url", RedactURL(c.AdminURL)),
		slog.Bool("bootstrap_password_set", c.BootstrapPassword != ""),
		slog.Bool("allow_tokens", c.AllowTokens),
		slog.Duration("bot_ttl", c.BotTTL),
		slog.Int("rest_global_per_second", c.RESTGlobalPerSecond),
		slog.String("role", c.Role),
		slog.String("id", c.ID),
		slog.String("database_url", RedactURL(c.DatabaseURL)),
		slog.Int("worker_capacity", c.WorkerCapacity),
		slog.String("cache", c.Cache),
		slog.String("redis_url", RedactURL(c.RedisURL)),
	)
}

// RedactURL hides the password in a URL like amqp://user:pass@host/.
func RedactURL(u string) string {
	at := strings.LastIndex(u, "@")
	scheme := strings.Index(u, "://")
	if at < 0 || scheme < 0 {
		return u
	}
	creds := u[scheme+3 : at]
	if i := strings.Index(creds, ":"); i >= 0 {
		return u[:scheme+3] + creds[:i] + ":***" + u[at:]
	}
	return u
}

// Roles are the commands that run dgw.
const (
	RoleAll     = "all"
	RoleControl = "control"
	RoleGateway = "gateway"
	RoleRest    = "rest"
)

// FromEnv reads the settings of dgw all with os.LookupEnv.
func FromEnv() (Config, error) { return Load(os.LookupEnv) }

// Load reads the settings of dgw all through lookup.
func Load(lookup func(string) (string, bool)) (Config, error) { return LoadRole(RoleAll, lookup) }

// LoadRole reads the settings of a role through lookup. Each role requires
// only what it uses.
func LoadRole(role string, lookup func(string) (string, bool)) (Config, error) {
	get := func(k, def string) string {
		if v, ok := lookup(k); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
		return def
	}
	var errs []error
	c := Config{
		Transport:  get("TRANSPORT", "rabbitmq"),
		AMQPURL:    get("AMQP_URL", ""),
		Namespace:  get("NAMESPACE", "dgw"),
		APIURL:     get("DISCORD_API_URL", discord.DefaultAPIURL),
		LogFormat:  get("LOG_FORMAT", "text"),
		SQLitePath: get("SQLITE_PATH", "dgw.db"),
		QueueType:  get("QUEUE_TYPE", "classic"),
		RESTListen: get("REST_LISTEN", "127.0.0.1:8833"),
		RESTURL:    get("REST_URL", ""),
		Isolation:  get("ISOLATION", "vhost"),
	}
	positive := func(key string, def int64) int64 {
		s := get(key, "")
		if s == "" {
			return def
		}
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil || n < 1 {
			errs = append(errs, fmt.Errorf("%s %q: want a positive number", key, s))
			return def
		}
		return n
	}
	c.RESTGlobalPerSecond = int(positive("REST_GLOBAL_PER_SECOND", 50))
	c.RESTMaxBody = positive("REST_MAX_BODY_MB", 100) << 20
	c.RESTMaxTotalBody = positive("REST_MAX_TOTAL_BODY_MB", 256) << 20
	if c.RESTMaxTotalBody < c.RESTMaxBody {
		errs = append(errs, errors.New("REST_MAX_TOTAL_BODY_MB must be at least REST_MAX_BODY_MB"))
	}

	c.BotMaxConnections = int(positive("BOT_MAX_CONNECTIONS", 100))
	c.BotMaxChannels = int(positive("BOT_MAX_CHANNELS", 500))
	c.BotMaxQueues = int(positive("BOT_MAX_QUEUES", 200))

	if get("DISCORD_TOKEN", "") != "" || get("DISCORD_TOKEN_FILE", "") != "" {
		errs = append(errs, errors.New("DISCORD_TOKEN is no longer read: bots join by registering with their token and the join key (see dgw keygen); remove it from dgw's settings"))
	}
	c.Role = role
	cluster := role != RoleAll
	needsJoin := role == RoleAll || role == RoleControl
	if h := get("JOIN_KEY_HASH", ""); h == "" && needsJoin {
		errs = append(errs, errors.New("JOIN_KEY_HASH is required: run dgw keygen"))
	} else if h == "" {
	} else if v, err := joinkey.Parse(h); err != nil {
		errs = append(errs, err)
	} else {
		c.JoinKeys = v
	}
	if k := get("TOKEN_KEY", ""); k == "" {
		errs = append(errs, errors.New("TOKEN_KEY is required: run dgw keygen"))
	} else if b, err := joinkey.NewBox(k); err != nil {
		errs = append(errs, err)
	} else {
		c.Box = b
	}
	switch c.Compression = get("COMPRESSION", "zstd"); c.Compression {
	case "zstd", "off":
	default:
		errs = append(errs, fmt.Errorf("COMPRESSION %q: want zstd or off", c.Compression))
	}
	c.MemoryMax = positive("MEMORY_MAX_MB", 256) << 20
	switch c.Transport {
	case "rabbitmq":
		if c.AMQPURL == "" {
			errs = append(errs, errors.New("AMQP_URL is required, e.g. amqp://guest:guest@rabbitmq:5672/ (or set TRANSPORT=gateway to run without RabbitMQ)"))
		}
	case "gateway":
		if cluster {
			errs = append(errs, fmt.Errorf("TRANSPORT=gateway runs in one process (dgw all); dgw %s needs RabbitMQ", role))
		}
		if c.AMQPURL != "" {
			errs = append(errs, errors.New("AMQP_URL is set, but TRANSPORT=gateway does not use RabbitMQ: remove one of them"))
		}
	default:
		errs = append(errs, fmt.Errorf("TRANSPORT %q: want rabbitmq or gateway", c.Transport))
	}
	switch c.Isolation {
	case "vhost":
		c.AdminURL = get("RABBITMQ_ADMIN_URL", "")
		if c.AdminURL == "" && c.AMQPURL != "" {
			u, err := adminURL(c.AMQPURL)
			if err != nil {
				errs = append(errs, fmt.Errorf("AMQP_URL: %w", err))
			}
			c.AdminURL = u
		}
	case "prefix":
	default:
		errs = append(errs, fmt.Errorf("ISOLATION %q: want vhost or prefix", c.Isolation))
	}
	c.BootstrapPassword = get("BOOTSTRAP_PASSWORD", "")
	flag := func(key string) bool {
		switch v := get(key, "false"); v {
		case "true":
			return true
		case "false":
		default:
			errs = append(errs, fmt.Errorf("%s %q: want true or false", key, v))
		}
		return false
	}
	brokerPrivate, plaintext := flag("BROKER_PRIVATE"), flag("ALLOW_PLAINTEXT_TOKENS")
	c.AllowTokens = brokerPrivate || plaintext || c.Transport == "rabbitmq" && PrivateBroker(c.AMQPURL)
	botTTL, err := time.ParseDuration(get("BOT_TTL", "24h"))
	if err != nil || botTTL <= 0 {
		errs = append(errs, fmt.Errorf("BOT_TTL: want a duration like 24h"))
	}
	c.BotTTL = botTTL
	if !validNamespace(c.Namespace) {
		errs = append(errs, fmt.Errorf("NAMESPACE %q: use letters, digits, '-' and '_'", c.Namespace))
	}

	intents, err := ParseIntents(get("INTENTS", ""))
	if err != nil {
		errs = append(errs, fmt.Errorf("INTENTS: %w", err))
	}
	c.Intents = intents
	allowed, err := ParseIntents(get("ALLOWED_INTENTS", ""))
	if err != nil {
		errs = append(errs, fmt.Errorf("ALLOWED_INTENTS: %w", err))
	}
	c.AllowedIntents = allowed
	c.IntentPolicy = get("INTENT_POLICY", "auto")
	if p := c.IntentPolicy; p != "auto" && p != "approve" && p != "locked" {
		errs = append(errs, fmt.Errorf("INTENT_POLICY %q: want auto, approve or locked", p))
	}

	if s := get("SHARDS", ""); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 {
			errs = append(errs, fmt.Errorf("SHARDS %q: want a positive number", s))
		}
		c.Shards = n
	}
	switch v := get("AUTO_RESHARD", "true"); v {
	case "true":
		c.AutoReshard = true
	case "false":
	default:
		errs = append(errs, fmt.Errorf("AUTO_RESHARD %q: want true or false", v))
	}
	c.ReshardAt = int(positive("RESHARD_AT", 1800))
	if c.ReshardAt >= 2500 {
		errs = append(errs, fmt.Errorf("RESHARD_AT %d: must be below 2500, Discord's limit of servers per shard", c.ReshardAt))
	}
	if c.QueueType != "classic" && c.QueueType != "quorum" {
		errs = append(errs, fmt.Errorf("QUEUE_TYPE %q: want classic or quorum", c.QueueType))
	}
	ttl, err := time.ParseDuration(get("SERVICE_TTL", "24h"))
	if err != nil || ttl <= 0 {
		errs = append(errs, fmt.Errorf("SERVICE_TTL: want a duration like 24h"))
	}
	c.ServiceTTL = ttl
	if err := c.LogLevel.UnmarshalText([]byte(get("LOG_LEVEL", "info"))); err != nil {
		errs = append(errs, fmt.Errorf("LOG_LEVEL: %w", err))
	}
	c.DatabaseURL = get("DATABASE_URL", "")
	if cluster && c.DatabaseURL == "" {
		errs = append(errs, fmt.Errorf("DATABASE_URL is required by dgw %s: the cluster keeps its state in PostgreSQL", role))
	}
	host, _ := os.Hostname()
	c.ID = get("DGW_ID", host+"-"+randomSuffix())
	if !validNamespace(c.ID) {
		errs = append(errs, fmt.Errorf("DGW_ID %q: use letters, digits, '-' and '_'", c.ID))
	}
	c.WorkerCapacity = int(positive("WORKER_CAPACITY", 32))
	c.RESTAdvertiseURL = get("REST_ADVERTISE_URL", "")
	if role == RoleControl && c.RESTURL == "" {
		errs = append(errs, errors.New("REST_URL is required by dgw control: the address of the rest processes, handed to instances"))
	}
	defCache := "memory"
	if cluster {
		defCache = "redis"
	}
	c.Cache, c.RedisURL = get("CACHE", defCache), get("REDIS_URL", "")
	switch c.Cache {
	case "on":
		c.Cache = "memory"
	}
	if cluster && c.Cache == "memory" {
		errs = append(errs, errors.New("CACHE=memory does not work in a cluster: use redis (REDIS_URL) or off"))
	}
	switch c.Cache {
	case "memory", "off":
	case "redis":
		if c.RedisURL == "" {
			errs = append(errs, errors.New("CACHE=redis needs REDIS_URL"))
		}
	default:
		errs = append(errs, fmt.Errorf("CACHE %q: want memory, redis or off", c.Cache))
	}
	if c.LogFormat != "text" && c.LogFormat != "json" {
		errs = append(errs, fmt.Errorf("LOG_FORMAT %q: want text or json", c.LogFormat))
	}
	return c, errors.Join(errs...)
}

func randomSuffix() string {
	b := make([]byte, 3)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// adminURL derives the management API's address from the AMQP URL: the
// same host and login, port 15672 (15671 and https for amqps).
func adminURL(amqpURL string) (string, error) {
	u, err := url.Parse(amqpURL)
	if err != nil {
		return "", err
	}
	scheme, port := "http", "15672"
	if u.Scheme == "amqps" {
		scheme, port = "https", "15671"
	}
	user := u.User
	if user == nil {
		user = url.UserPassword("guest", "guest")
	}
	return (&url.URL{Scheme: scheme, User: user, Host: net.JoinHostPort(u.Hostname(), port)}).String(), nil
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

// ParseIntents accepts names and bitfields separated by commas, spaces or
// '|'. A number may hold bits dgw does not know yet.
func ParseIntents(s string) (uint64, error) {
	var mask uint64
	for _, f := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ' ' || r == '|' }) {
		if n, err := strconv.ParseUint(f, 10, 64); err == nil {
			mask |= n
			continue
		}
		m, err := spec.ParseNames([]string{f})
		if err != nil {
			return 0, err
		}
		mask |= m
	}
	return mask, nil
}

func validNamespace(ns string) bool {
	if ns == "" {
		return false
	}
	for _, r := range ns {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_') {
			return false
		}
	}
	return true
}
