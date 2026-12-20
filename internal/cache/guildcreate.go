package cache

import (
	"encoding/json"
	"fmt"
)

// GuildCreate returns a guild's GUILD_CREATE payload in Discord's format:
// guild.data with the channels, roles and active threads put back. Members,
// presences and voice states are not cached, so the payload has none of
// them (see the Guild schema in spec/http.openapi.json).
func GuildCreate(g Guild) (json.RawMessage, error) {
	var d map[string]json.RawMessage
	if err := json.Unmarshal(g.Guild.Data, &d); err != nil {
		return nil, fmt.Errorf("guild %s: %w", g.ID, err)
	}
	if d == nil {
		d = map[string]json.RawMessage{}
	}
	if _, ok := d["id"]; !ok {
		id, _ := json.Marshal(g.ID)
		d["id"] = id
	}
	// Discord sends unavailable: false on the GUILD_CREATE that brings a
	// guild listed unavailable in READY back. discord.js only marks it
	// available when the field is there. Only available guilds are built.
	d["unavailable"] = json.RawMessage("false")
	for field, es := range map[string][]Entry{"channels": g.Channels, "roles": g.Roles, "threads": g.Threads} {
		b, err := entryList(es)
		if err != nil {
			return nil, fmt.Errorf("guild %s %s: %w", g.ID, field, err)
		}
		d[field] = b
	}
	out, err := json.Marshal(d)
	if err != nil {
		return nil, fmt.Errorf("guild %s: %w", g.ID, err)
	}
	return out, nil
}

// entryList is the JSON array of the objects in es, never null.
func entryList(es []Entry) (json.RawMessage, error) {
	list := make([]json.RawMessage, 0, len(es))
	for _, e := range es {
		list = append(list, e.Data)
	}
	return json.Marshal(list)
}
