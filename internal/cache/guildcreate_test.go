package cache

import (
	"encoding/json"
	"strings"
	"testing"
)

// GuildCreate puts the channels, roles and threads back into guild.data,
// as arrays even when empty, and leaves out what is not cached.
func TestGuildCreate(t *testing.T) {
	g := Guild{
		ID:    "4194304",
		Guild: Entry{Data: json.RawMessage(`{"id":"4194304","name":"g","member_count":3}`)},
		Channels: []Entry{
			{Data: json.RawMessage(`{"id":"100","name":"general"}`)},
			{Data: json.RawMessage(`{"id":"101","name":"off-topic"}`)},
		},
		Roles:   nil,
		Threads: []Entry{{Data: json.RawMessage(`{"id":"200","type":11}`)}},
	}
	raw, err := GuildCreate(g)
	if err != nil {
		t.Fatal(err)
	}
	var d map[string]json.RawMessage
	if err := json.Unmarshal(raw, &d); err != nil {
		t.Fatalf("not an object: %v", err)
	}
	if string(d["name"]) != `"g"` || string(d["member_count"]) != "3" {
		t.Fatalf("guild fields lost: %s", raw)
	}
	if string(d["unavailable"]) != "false" {
		t.Fatalf("unavailable = %s, want false (discord.js needs it)", d["unavailable"])
	}
	if got := string(d["roles"]); got != "[]" {
		t.Fatalf("roles = %s, want []", got)
	}
	var channels []map[string]any
	if err := json.Unmarshal(d["channels"], &channels); err != nil || len(channels) != 2 || channels[1]["name"] != "off-topic" {
		t.Fatalf("channels = %s (%v)", d["channels"], err)
	}
	for _, field := range []string{"members", "presences", "voice_states"} {
		if _, ok := d[field]; ok {
			t.Fatalf("%s is not cached but is in the payload", field)
		}
	}
}

// A guild without an id in its data gets the one it is stored under.
func TestGuildCreateAddsID(t *testing.T) {
	raw, err := GuildCreate(Guild{ID: "7", Guild: Entry{Data: json.RawMessage(`{"name":"g"}`)}})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"id":"7"`) {
		t.Fatalf("no id: %s", raw)
	}
}

func TestGuildCreateRejectsBadData(t *testing.T) {
	if _, err := GuildCreate(Guild{ID: "7", Guild: Entry{Data: json.RawMessage(`[1]`)}}); err == nil {
		t.Fatal("an array is not a guild")
	}
}
