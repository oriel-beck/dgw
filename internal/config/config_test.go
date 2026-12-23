package config

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/oriel-beck/dgw/internal/joinkey"
)

func env(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

var (
	hashOnce sync.Once
	testHash string
)

// base is the required settings plus extra.
func base(t *testing.T, extra map[string]string) map[string]string {
	t.Helper()
	hashOnce.Do(func() {
		h, err := joinkey.HashMinimum(strings.Repeat("k", 32))
		if err != nil {
			panic(err)
		}
		testHash = h
	})
	m := map[string]string{"JOIN_KEY_HASH": testHash, "TOKEN_KEY": strings.Repeat("ab", 32), "AMQP_URL": "amqp://u:p@h/"}
	for k, v := range extra {
		m[k] = v
	}
	return m
}

func TestMinimal(t *testing.T) {
	c, err := Load(env(base(t, nil)))
	if err != nil {
		t.Fatal(err)
	}
	if c.JoinKeys.Len() != 1 || c.Box == nil || c.Isolation != "vhost" || c.AdminURL != "http://u:p@h:15672" ||
		c.BootstrapPassword != "" || !c.AllowTokens || c.BotTTL != 24*time.Hour ||
		c.BotMaxConnections != 100 || c.BotMaxChannels != 500 || c.BotMaxQueues != 200 || c.Namespace != "dgw" || c.APIURL != "https://discord.com/api/v10" ||
		c.Intents != 0 || c.AllowedIntents != 0 || c.IntentPolicy != "auto" || c.Shards != 0 || c.LogLevel != slog.LevelInfo || c.SQLitePath != "dgw.db" ||
		c.QueueType != "classic" || c.ServiceTTL != 24*time.Hour ||
		c.RESTListen != "127.0.0.1:8833" || c.RESTURL != "" || c.RESTGlobalPerSecond != 50 ||
		c.RESTMaxBody != 100<<20 || c.RESTMaxTotalBody != 256<<20 || !c.AutoReshard || c.ReshardAt != 1800 {
		t.Fatalf("%+v", c)
	}
	c, err = Load(env(base(t, map[string]string{"AUTO_RESHARD": "false", "RESHARD_AT": "2000"})))
	if err != nil || c.AutoReshard || c.ReshardAt != 2000 {
		t.Fatalf("AUTO_RESHARD=false RESHARD_AT=2000: %v %v %v", c.AutoReshard, c.ReshardAt, err)
	}
	if _, err := Load(env(base(t, map[string]string{"RESHARD_AT": "2500"}))); err == nil || !strings.Contains(err.Error(), "RESHARD_AT") {
		t.Fatalf("RESHARD_AT=2500: %v", err)
	}
}

func TestREST(t *testing.T) {
	c, err := Load(env(base(t, map[string]string{"REST_LISTEN": "0.0.0.0:9000",
		"REST_URL": "http://dgw:9000/api/v10", "REST_GLOBAL_PER_SECOND": "120",
		"REST_MAX_BODY_MB": "10", "REST_MAX_TOTAL_BODY_MB": "20"})))
	if err != nil {
		t.Fatal(err)
	}
	if c.RESTListen != "0.0.0.0:9000" || c.RESTURL != "http://dgw:9000/api/v10" ||
		c.RESTGlobalPerSecond != 120 || c.RESTMaxBody != 10<<20 || c.RESTMaxTotalBody != 20<<20 {
		t.Fatalf("%+v", c)
	}
	_, err = Load(env(base(t, map[string]string{"REST_GLOBAL_PER_SECOND": "0", "REST_MAX_BODY_MB": "300"})))
	for _, want := range []string{"REST_GLOBAL_PER_SECOND", "REST_MAX_TOTAL_BODY_MB"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error %v does not mention %s", err, want)
		}
	}
}

func TestErrors(t *testing.T) {
	_, err := Load(env(map[string]string{"INTENTS": "NOPE", "NAMESPACE": "a.b", "SHARDS": "0", "LOG_FORMAT": "xml",
		"QUEUE_TYPE": "stream", "SERVICE_TTL": "soon",
		"ALLOWED_INTENTS": "NOPE", "INTENT_POLICY": "yolo", "AUTO_RESHARD": "yes", "ISOLATION": "none",
		"BROKER_PRIVATE": "yes", "BOT_TTL": "-1h", "BOT_MAX_QUEUES": "0"}))
	for _, want := range []string{"JOIN_KEY_HASH is required", "TOKEN_KEY is required", "AMQP_URL", "ISOLATION", "BROKER_PRIVATE", "BOT_TTL", "BOT_MAX_QUEUES", "INTENTS", "NAMESPACE", "SHARDS", "LOG_FORMAT", "QUEUE_TYPE", "SERVICE_TTL", "ALLOWED_INTENTS", "INTENT_POLICY", "AUTO_RESHARD"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error %v does not mention %s", err, want)
		}
	}
}

// TestJoinSettings: a bad hash or key refuses to start, DISCORD_TOKEN is
// refused with a pointer to the join flow, and the token transport and
// management URL follow AMQP_URL.
func TestJoinSettings(t *testing.T) {
	weak := "$argon2id$v=19$m=1024,t=1,p=1$" + "c2FsdHNhbHRzYWx0c2FsdA" + "$" + strings.Repeat("A", 43)
	for name, m := range map[string]map[string]string{
		"JOIN_KEY_HASH":         {"JOIN_KEY_HASH": weak},
		"JOIN_KEY_HASH garbage": {"JOIN_KEY_HASH": "hunter2"},
		"TOKEN_KEY":             {"TOKEN_KEY": "short"},
		"DISCORD_TOKEN":         {"DISCORD_TOKEN": "abc"},
		"ISOLATION":             {"ISOLATION": "nope"},
	} {
		_, err := Load(env(base(t, m)))
		want := strings.Fields(name)[0]
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v", name, err)
		}
	}
	for amqpURL, want := range map[string]struct {
		allow bool
		admin string
	}{
		"amqp://u:p@rabbitmq:5672/":   {true, "http://u:p@rabbitmq:15672"},
		"amqp://u:p@10.0.0.5/":        {true, "http://u:p@10.0.0.5:15672"},
		"amqp://u:p@[fd00::1]/":       {true, "http://u:p@[fd00::1]:15672"},
		"amqp://localhost/":           {true, "http://guest:guest@localhost:15672"},
		"amqp://u:p@mq.example.com/":  {false, "http://u:p@mq.example.com:15672"},
		"amqps://u:p@mq.example.com/": {true, "https://u:p@mq.example.com:15671"},
		"amqp://u:p@203.0.113.9/":     {false, "http://u:p@203.0.113.9:15672"},
	} {
		c, err := Load(env(base(t, map[string]string{"AMQP_URL": amqpURL})))
		if err != nil || c.AllowTokens != want.allow || c.AdminURL != want.admin {
			t.Errorf("%s: allow %v admin %q %v", amqpURL, c.AllowTokens, c.AdminURL, err)
		}
	}
	for _, k := range []string{"BROKER_PRIVATE", "ALLOW_PLAINTEXT_TOKENS"} {
		c, err := Load(env(base(t, map[string]string{"AMQP_URL": "amqp://u:p@mq.example.com/", k: "true"})))
		if err != nil || !c.AllowTokens {
			t.Errorf("%s=true: %v %v", k, c.AllowTokens, err)
		}
	}
	c, err := Load(env(base(t, map[string]string{"ISOLATION": "prefix", "RABBITMQ_ADMIN_URL": "http://x"})))
	if err != nil || c.Isolation != "prefix" || c.AdminURL != "" {
		t.Errorf("prefix: %+v %v", c, err)
	}
	c, err = Load(env(base(t, map[string]string{"RABBITMQ_ADMIN_URL": "http://a:b@mgmt:15672", "BOOTSTRAP_PASSWORD": "pw",
		"BOT_TTL": "1h", "BOT_MAX_CONNECTIONS": "5", "BOT_MAX_CHANNELS": "6", "BOT_MAX_QUEUES": "7"})))
	if err != nil || c.AdminURL != "http://a:b@mgmt:15672" || c.BootstrapPassword != "pw" || c.BotTTL != time.Hour ||
		c.BotMaxConnections != 5 || c.BotMaxChannels != 6 || c.BotMaxQueues != 7 {
		t.Errorf("explicit: %+v %v", c, err)
	}
}

func TestIntents(t *testing.T) {
	for in, want := range map[string]uint64{
		"513": 513, "GUILDS,GUILD_MESSAGES": 513, "guilds guild_messages": 513, "GUILDS|GUILD_MESSAGES": 513,
		"": 0, "GUILDS,1099511627776": 1 | 1<<40,
	} {
		if got, err := ParseIntents(in); err != nil || got != want {
			t.Errorf("%q: %d %v", in, got, err)
		}
	}
}

func TestLogValueHidesSecrets(t *testing.T) {
	c, err := Load(env(base(t, map[string]string{"AMQP_URL": "amqp://user:hunter2@rabbit:5672/",
		"BOOTSTRAP_PASSWORD": "BOOTSECRET", "TOKEN_KEY": strings.Repeat("cd", 32)})))
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	slog.New(slog.NewTextHandler(&buf, nil)).Info("config", "config", c)
	out := buf.String()
	if strings.Contains(out, "TOPSECRET") || strings.Contains(out, "hunter2") || strings.Contains(out, "BOOTSECRET") || strings.Contains(out, "cdcd") ||
		strings.Contains(out, "argon2") || !strings.Contains(out, "user:***@rabbit") {
		t.Fatalf("log line: %s", out)
	}
}

func TestCache(t *testing.T) {
	base := base(t, nil)
	for v, want := range map[string]string{"": "memory", "on": "memory", "memory": "memory", "off": "off"} {
		base["CACHE"] = v
		if v == "" {
			delete(base, "CACHE")
		}
		if c, err := Load(env(base)); err != nil || c.Cache != want {
			t.Fatalf("CACHE=%q: %v %v", v, c.Cache, err)
		}
	}
	base["CACHE"] = "redis"
	if _, err := Load(env(base)); err == nil || !strings.Contains(err.Error(), "REDIS_URL") {
		t.Fatalf("redis without REDIS_URL: %v", err)
	}
	base["REDIS_URL"] = "redis://:secret@valkey:6379/0"
	c, err := Load(env(base))
	if err != nil || c.Cache != "redis" || c.RedisURL != base["REDIS_URL"] {
		t.Fatalf("redis: %+v %v", c, err)
	}
	var out strings.Builder
	slog.New(slog.NewTextHandler(&out, nil)).Info("x", "config", c)
	if strings.Contains(out.String(), "secret") {
		t.Fatalf("REDIS_URL password logged: %s", out.String())
	}
	base["CACHE"] = "maybe"
	if _, err := Load(env(base)); err == nil || !strings.Contains(err.Error(), "CACHE") {
		t.Fatalf("bad value: %v", err)
	}
}

func TestRoles(t *testing.T) {
	cluster := map[string]string{"TOKEN_KEY": strings.Repeat("ab", 32), "AMQP_URL": "amqp://u:p@h/",
		"DATABASE_URL": "postgres://u:secret@db/dgw", "REDIS_URL": "redis://valkey:6379/0"}
	// gateway and rest need no join key; the cache defaults to redis.
	for _, role := range []string{RoleGateway, RoleRest} {
		c, err := LoadRole(role, env(cluster))
		if err != nil || c.Cache != "redis" || c.Role != role || c.WorkerCapacity != 32 || c.ID == "" {
			t.Fatalf("%s: %+v %v", role, c, err)
		}
	}
	// control needs the join key and REST_URL.
	_, err := LoadRole(RoleControl, env(cluster))
	if err == nil || !strings.Contains(err.Error(), "JOIN_KEY_HASH") || !strings.Contains(err.Error(), "REST_URL") {
		t.Fatalf("control without join key and REST_URL: %v", err)
	}
	ctl := base(t, cluster)
	ctl["REST_URL"] = "http://rest:8080"
	if _, err := LoadRole(RoleControl, env(ctl)); err != nil {
		t.Fatalf("control: %v", err)
	}
	// DATABASE_URL is required in a cluster.
	noDB := base(t, nil)
	noDB["REDIS_URL"] = "redis://valkey"
	if _, err := LoadRole(RoleGateway, env(noDB)); err == nil || !strings.Contains(err.Error(), "DATABASE_URL") {
		t.Fatalf("gateway without DATABASE_URL: %v", err)
	}
	// memory caches can't be shared.
	mem := base(t, cluster)
	mem["CACHE"] = "memory"
	if _, err := LoadRole(RoleGateway, env(mem)); err == nil || !strings.Contains(err.Error(), "CACHE=memory") {
		t.Fatalf("gateway with CACHE=memory: %v", err)
	}
	mem["CACHE"] = "off"
	mem["DGW_ID"] = "worker-1"
	mem["WORKER_CAPACITY"] = "8"
	c, err := LoadRole(RoleGateway, env(mem))
	if err != nil || c.ID != "worker-1" || c.WorkerCapacity != 8 || c.Cache != "off" {
		t.Fatalf("settings: %+v %v", c, err)
	}
	mem["DGW_ID"] = "a b"
	if _, err := LoadRole(RoleGateway, env(mem)); err == nil || !strings.Contains(err.Error(), "DGW_ID") {
		t.Fatalf("bad DGW_ID: %v", err)
	}
	// dgw all keeps its minimal settings and may use PostgreSQL.
	all := base(t, map[string]string{"DATABASE_URL": "postgres://u:secret@db/dgw"})
	c, err = Load(env(all))
	if err != nil || c.DatabaseURL == "" || c.Cache != "memory" {
		t.Fatalf("all: %+v %v", c, err)
	}
	var out strings.Builder
	slog.New(slog.NewTextHandler(&out, nil)).Info("x", "config", c)
	if strings.Contains(out.String(), "secret") {
		t.Fatalf("DATABASE_URL password logged: %s", out.String())
	}
}

func TestCompression(t *testing.T) {
	for v, want := range map[string]string{"": "zstd", "zstd": "zstd", "off": "off", "gzip": ""} {
		c, err := Load(env(base(t, map[string]string{"COMPRESSION": v})))
		if want == "" && (err == nil || !strings.Contains(err.Error(), "COMPRESSION")) || want != "" && (err != nil || c.Compression != want) {
			t.Errorf("%q: %q %v", v, c.Compression, err)
		}
	}
}

// TRANSPORT=gateway needs no RabbitMQ settings, and only runs in one
// process.
func TestGatewayTransport(t *testing.T) {
	m := base(t, map[string]string{"TRANSPORT": "gateway", "MEMORY_MAX_MB": "64"})
	delete(m, "AMQP_URL")
	c, err := Load(env(m))
	if err != nil || c.Transport != "gateway" || c.MemoryMax != 64<<20 || c.AllowTokens {
		t.Fatalf("%+v %v", c, err)
	}
	if c, err := Load(env(base(t, nil))); err != nil || c.Transport != "rabbitmq" {
		t.Fatalf("default: %q %v", c.Transport, err)
	}
	for _, bad := range []map[string]string{{"TRANSPORT": "gateway"} /* AMQP_URL too */, {"TRANSPORT": "pigeon"}} {
		if _, err := Load(env(base(t, bad))); err == nil || !strings.Contains(err.Error(), "TRANSPORT") {
			t.Errorf("%v: %v", bad, err)
		}
	}
	m["DATABASE_URL"], m["REST_URL"], m["CACHE"] = "postgres://x/y", "http://r", "off"
	if _, err := LoadRole(RoleControl, env(m)); err == nil || !strings.Contains(err.Error(), "TRANSPORT") {
		t.Errorf("cluster: %v", err)
	}
}
