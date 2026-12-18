// Package config reads dgw's settings from the environment. Standalone mode
// needs only DISCORD_TOKEN (or DISCORD_TOKEN_FILE) and AMQP_URL.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/oriel-beck/dgw/internal/discord"
	"github.com/oriel-beck/dgw/spec"
)

// Config is every setting.
type Config struct {
	Token     string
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
	// AutoReshard doubles the shard count when a shard passes 1,800
	// servers (AUTO_RESHARD=true). Default false: dgw warns instead.
	AutoReshard bool
	// SQLitePath is the standalone store's file.
	SQLitePath string
	// QueueType is classic (default) or quorum, for service queues.
	QueueType string
	// ServiceTTL keeps a service's queues this long after its last
	// instance leaves. Default 24h.
	ServiceTTL time.Duration
	LogLevel   slog.Level
	LogFormat  string // text or json
	// Cache keeps guild state for GET /dgw/v1/guilds (CACHE=on, the
	// default). Off for very large bots that don't need it.
	Cache bool

	// RESTListen is the REST proxy's address. Default 127.0.0.1:8833.
	RESTListen string
	// RESTURL is the proxy's base URL for instances. Default
	// http://<RESTListen>/api/v10.
	RESTURL string
	// RESTSecret is what instances authenticate with. If empty, dgw
	// generates one, keeps it in the store and hands it to instances when
	// they register.
	RESTSecret string
	// RESTGlobalPerSecond is Discord's global limit for the bot. Default 50.
	RESTGlobalPerSecond int
	// RESTMaxBody caps one request body, RESTMaxTotalBody all bodies held
	// at once (bytes; defaults 100 MB and 256 MB).
	RESTMaxBody, RESTMaxTotalBody int64
}

// LogValue keeps the token out of logs.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("amqp_url", RedactURL(c.AMQPURL)),
		slog.String("namespace", c.Namespace),
		slog.String("api_url", c.APIURL),
		slog.Any("intents", spec.Names(c.Intents)),
		slog.Any("allowed_intents", spec.Names(c.AllowedIntents)),
		slog.String("intent_policy", c.IntentPolicy),
		slog.Int("shards", c.Shards),
		slog.Bool("auto_reshard", c.AutoReshard),
		slog.String("sqlite_path", c.SQLitePath),
		slog.String("queue_type", c.QueueType),
		slog.Duration("service_ttl", c.ServiceTTL),
		slog.String("rest_listen", c.RESTListen),
		slog.String("rest_url", c.RESTURL),
		slog.Bool("rest_secret_set", c.RESTSecret != ""),
		slog.Int("rest_global_per_second", c.RESTGlobalPerSecond),
		slog.Bool("cache", c.Cache),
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

// FromEnv reads the settings with os.LookupEnv.
func FromEnv() (Config, error) { return Load(os.LookupEnv) }

// Load reads the settings through lookup.
func Load(lookup func(string) (string, bool)) (Config, error) {
	get := func(k, def string) string {
		if v, ok := lookup(k); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
		return def
	}
	var errs []error
	c := Config{
		AMQPURL:    get("AMQP_URL", ""),
		Namespace:  get("NAMESPACE", "dgw"),
		APIURL:     get("DISCORD_API_URL", discord.DefaultAPIURL),
		LogFormat:  get("LOG_FORMAT", "text"),
		SQLitePath: get("SQLITE_PATH", "dgw.db"),
		QueueType:  get("QUEUE_TYPE", "classic"),
		RESTListen: get("REST_LISTEN", "127.0.0.1:8833"),
		RESTURL:    get("REST_URL", ""),
		RESTSecret: get("REST_PROXY_SECRET", ""),
	}
	if f := get("REST_PROXY_SECRET_FILE", ""); f != "" {
		b, err := os.ReadFile(f)
		if err != nil {
			errs = append(errs, fmt.Errorf("REST_PROXY_SECRET_FILE: %w", err))
		}
		c.RESTSecret = strings.TrimSpace(string(b))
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

	c.Token = get("DISCORD_TOKEN", "")
	if f := get("DISCORD_TOKEN_FILE", ""); f != "" {
		b, err := os.ReadFile(f)
		if err != nil {
			errs = append(errs, fmt.Errorf("DISCORD_TOKEN_FILE: %w", err))
		}
		c.Token = strings.TrimSpace(string(b))
	}
	c.Token = strings.TrimPrefix(c.Token, "Bot ")
	if c.Token == "" {
		errs = append(errs, errors.New("DISCORD_TOKEN (or DISCORD_TOKEN_FILE) is required"))
	}
	if c.AMQPURL == "" {
		errs = append(errs, errors.New("AMQP_URL is required, e.g. amqp://guest:guest@rabbitmq:5672/"))
	}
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
	switch v := get("AUTO_RESHARD", "false"); v {
	case "true":
		c.AutoReshard = true
	case "false":
	default:
		errs = append(errs, fmt.Errorf("AUTO_RESHARD %q: want true or false", v))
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
	switch v := get("CACHE", "on"); v {
	case "on":
		c.Cache = true
	case "off":
	default:
		errs = append(errs, fmt.Errorf("CACHE %q: want on or off", v))
	}
	if c.LogFormat != "text" && c.LogFormat != "json" {
		errs = append(errs, fmt.Errorf("LOG_FORMAT %q: want text or json", c.LogFormat))
	}
	return c, errors.Join(errs...)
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
