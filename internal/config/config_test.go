package config

import (
	"bytes"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) (string, bool) {
	return func(k string) (string, bool) { v, ok := m[k]; return v, ok }
}

func TestMinimal(t *testing.T) {
	c, err := Load(env(map[string]string{"DISCORD_TOKEN": "abc", "AMQP_URL": "amqp://u:p@h/"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.Token != "abc" || c.Namespace != "dgw" || c.APIURL != "https://discord.com/api/v10" ||
		c.Intents != 0 || c.AllowedIntents != 0 || c.IntentPolicy != "auto" || c.Shards != 0 || c.LogLevel != slog.LevelInfo || c.SQLitePath != "dgw.db" ||
		c.QueueType != "classic" || c.ServiceTTL != 24*time.Hour ||
		c.RESTListen != "127.0.0.1:8833" || c.RESTURL != "" || c.RESTSecret != "" || c.RESTGlobalPerSecond != 50 ||
		c.RESTMaxBody != 100<<20 || c.RESTMaxTotalBody != 256<<20 || c.AutoReshard {
		t.Fatalf("%+v", c)
	}
	c, err = Load(env(map[string]string{"DISCORD_TOKEN": "abc", "AMQP_URL": "amqp://h/", "AUTO_RESHARD": "true"}))
	if err != nil || !c.AutoReshard {
		t.Fatalf("AUTO_RESHARD=true: %v %v", c.AutoReshard, err)
	}
}

func TestREST(t *testing.T) {
	dir := t.TempDir()
	f := filepath.Join(dir, "secret")
	if err := os.WriteFile(f, []byte("from-file\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(env(map[string]string{"DISCORD_TOKEN": "abc", "AMQP_URL": "amqp://h/", "REST_LISTEN": "0.0.0.0:9000",
		"REST_URL": "http://dgw:9000/api/v10", "REST_PROXY_SECRET_FILE": f, "REST_GLOBAL_PER_SECOND": "120",
		"REST_MAX_BODY_MB": "10", "REST_MAX_TOTAL_BODY_MB": "20"}))
	if err != nil {
		t.Fatal(err)
	}
	if c.RESTListen != "0.0.0.0:9000" || c.RESTURL != "http://dgw:9000/api/v10" || c.RESTSecret != "from-file" ||
		c.RESTGlobalPerSecond != 120 || c.RESTMaxBody != 10<<20 || c.RESTMaxTotalBody != 20<<20 {
		t.Fatalf("%+v", c)
	}
	_, err = Load(env(map[string]string{"DISCORD_TOKEN": "abc", "AMQP_URL": "amqp://h/", "REST_GLOBAL_PER_SECOND": "0",
		"REST_MAX_BODY_MB": "300"}))
	for _, want := range []string{"REST_GLOBAL_PER_SECOND", "REST_MAX_TOTAL_BODY_MB"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error %v does not mention %s", err, want)
		}
	}
}

func TestErrors(t *testing.T) {
	_, err := Load(env(map[string]string{"INTENTS": "NOPE", "NAMESPACE": "a.b", "SHARDS": "0", "LOG_FORMAT": "xml",
		"QUEUE_TYPE": "stream", "SERVICE_TTL": "soon",
		"ALLOWED_INTENTS": "NOPE", "INTENT_POLICY": "yolo", "AUTO_RESHARD": "yes"}))
	for _, want := range []string{"DISCORD_TOKEN", "AMQP_URL", "INTENTS", "NAMESPACE", "SHARDS", "LOG_FORMAT", "QUEUE_TYPE", "SERVICE_TTL", "ALLOWED_INTENTS", "INTENT_POLICY", "AUTO_RESHARD"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error %v does not mention %s", err, want)
		}
	}
}

func TestTokenFileAndPrefix(t *testing.T) {
	f := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(f, []byte("Bot secret-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(env(map[string]string{"DISCORD_TOKEN_FILE": f, "AMQP_URL": "amqp://h/"}))
	if err != nil || c.Token != "secret-token" {
		t.Fatalf("%q %v", c.Token, err)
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
	c, _ := Load(env(map[string]string{"DISCORD_TOKEN": "TOPSECRET", "AMQP_URL": "amqp://user:hunter2@rabbit:5672/",
		"REST_PROXY_SECRET": "PROXYSECRET"}))
	var buf bytes.Buffer
	slog.New(slog.NewTextHandler(&buf, nil)).Info("config", "config", c)
	out := buf.String()
	if strings.Contains(out, "TOPSECRET") || strings.Contains(out, "hunter2") || strings.Contains(out, "PROXYSECRET") || !strings.Contains(out, "user:***@rabbit") {
		t.Fatalf("log line: %s", out)
	}
}

func TestCache(t *testing.T) {
	base := map[string]string{"DISCORD_TOKEN": "abc", "AMQP_URL": "amqp://h/"}
	if c, err := Load(env(base)); err != nil || !c.Cache {
		t.Fatalf("default: %v %v", c.Cache, err)
	}
	base["CACHE"] = "off"
	if c, err := Load(env(base)); err != nil || c.Cache {
		t.Fatalf("off: %v %v", c.Cache, err)
	}
	base["CACHE"] = "maybe"
	if _, err := Load(env(base)); err == nil || !strings.Contains(err.Error(), "CACHE") {
		t.Fatalf("bad value: %v", err)
	}
}
