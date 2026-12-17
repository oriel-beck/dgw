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
		c.QueueType != "classic" || c.ServiceTTL != 24*time.Hour {
		t.Fatalf("%+v", c)
	}
}

func TestErrors(t *testing.T) {
	_, err := Load(env(map[string]string{"INTENTS": "NOPE", "NAMESPACE": "a.b", "SHARDS": "0", "LOG_FORMAT": "xml",
		"QUEUE_TYPE": "stream", "SERVICE_TTL": "soon",
		"ALLOWED_INTENTS": "NOPE", "INTENT_POLICY": "yolo"}))
	for _, want := range []string{"DISCORD_TOKEN", "AMQP_URL", "INTENTS", "NAMESPACE", "SHARDS", "LOG_FORMAT", "QUEUE_TYPE", "SERVICE_TTL", "ALLOWED_INTENTS", "INTENT_POLICY"} {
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
	c, _ := Load(env(map[string]string{"DISCORD_TOKEN": "TOPSECRET", "AMQP_URL": "amqp://user:hunter2@rabbit:5672/"}))
	var buf bytes.Buffer
	slog.New(slog.NewTextHandler(&buf, nil)).Info("config", "config", c)
	out := buf.String()
	if strings.Contains(out, "TOPSECRET") || strings.Contains(out, "hunter2") || !strings.Contains(out, "user:***@rabbit") {
		t.Fatalf("log line: %s", out)
	}
}
