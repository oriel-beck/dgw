package broker

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/oriel-beck/dgw/spec/spectest"
)

func TestRoutingKeys(t *testing.T) {
	const guild = 81384788765712384 // (id >> 22) % 64 = 2
	const channel = 41771983423143937
	cases := []struct {
		name                 string
		guildID, channel, id uint64
		want                 string
	}{
		{"MESSAGE_CREATE", guild, channel, 5, "MESSAGE_CREATE.guild.2.81384788765712384"},
		{"MESSAGE_CREATE", 0, channel, 5, "MESSAGE_CREATE.dm.38.41771983423143937"},
		{"GUILD_UPDATE", 0, 0, guild, "GUILD_UPDATE.guild.2.81384788765712384"},
		{"GUILD_DELETE", 0, 0, guild, "GUILD_DELETE.guild.2.81384788765712384"},
		{"USER_UPDATE", 0, 0, 1001, "USER_UPDATE.global.0.0"},
		{"INTERACTION_CREATE", guild, channel, 9, "INTERACTION_CREATE.guild.2.81384788765712384"},
		{"INTERACTION_CREATE", 0, channel, 9, "INTERACTION_CREATE.dm.38.41771983423143937"},
		{"BRAND_NEW", 0, 0, 0, "BRAND_NEW.global.0.0"},
	}
	for _, c := range cases {
		got := RoutingKey(c.name, RouteEvent(c.name, c.guildID, c.channel, c.id))
		if got != c.want {
			t.Errorf("%s(%d,%d,%d) = %s, want %s", c.name, c.guildID, c.channel, c.id, got, c.want)
		}
	}
	if Slot(guild) != int((guild>>22)%64) {
		t.Fatal("slot formula")
	}
}

func TestNames(t *testing.T) {
	n := Names{Namespace: "bot2"}
	if n.Events() != "bot2.events" || n.Control() != "bot2.control" || n.Status() != "bot2.status" {
		t.Fatalf("%s %s %s", n.Events(), n.Control(), n.Status())
	}
}

func TestSlotKeys(t *testing.T) {
	if k := SlotKeys(0, 1); len(k) != 1 || k[0] != "#" {
		t.Fatalf("one partition: %v", k)
	}
	seen := map[string]int{}
	for p := 0; p < 8; p++ {
		keys := SlotKeys(p, 8)
		if len(keys) != 8 {
			t.Fatalf("partition %d: %d keys", p, len(keys))
		}
		for _, k := range keys {
			seen[k]++
		}
	}
	if len(seen) != Slots {
		t.Fatalf("%d distinct slots", len(seen))
	}
	if k := SlotKeys(2, 8); k[0] != "*.*.2.*" || k[1] != "*.*.10.*" {
		t.Fatalf("keys %v", k)
	}
	n := Names{Namespace: "dgw"}
	if n.PartitionQueue("mod", 3) != "dgw.q.mod.3" || n.InstanceQueue("mod", "x") != "dgw.q.mod.i.x" ||
		n.InteractionsQueue("mod") != "dgw.q.mod.interactions" || n.ServiceExchange("mod") != "dgw.s.mod" {
		t.Fatal("names")
	}
}

// The names and routing keys follow spec/amqp.json.
func TestNamesMatchSpec(t *testing.T) {
	var c struct {
		Exchanges map[string]struct {
			Name string `json:"name"`
			Type string `json:"type"`
		} `json:"exchanges"`
		Queues  map[string]json.RawMessage `json:"queues"`
		Routing struct {
			Event struct {
				Examples []string `json:"examples"`
			} `json:"event"`
			Control struct {
				Key string `json:"key"`
			} `json:"control"`
		} `json:"routingKeys"`
	}
	spectest.ReadJSON(t, "amqp.json", &c)
	queue := func(k string) string {
		var q struct {
			Name string `json:"name"`
		}
		_ = json.Unmarshal(c.Queues[k], &q)
		return q.Name
	}
	fill := func(s string) string {
		return strings.NewReplacer("{ns}", "bot2", "{service}", "svc", "{partition}", "3", "{instanceId}", "i1").Replace(s)
	}
	n := Names{Namespace: "bot2"}
	for _, x := range []struct{ got, spec string }{
		{n.Events(), c.Exchanges["events"].Name}, {n.Control(), c.Exchanges["control"].Name},
		{n.Status(), c.Exchanges["status"].Name}, {n.ServiceExchange("svc"), c.Exchanges["service"].Name},
		{n.PartitionQueue("svc", 3), queue("partition")}, {n.InstanceQueue("svc", "i1"), queue("instance")},
		{n.InteractionsQueue("svc"), queue("interactions")}, {n.ControlQueue(), queue("control")},
		{ControlKey, c.Routing.Control.Key},
	} {
		if x.got != fill(x.spec) {
			t.Errorf("name %s, spec says %s", x.got, fill(x.spec))
		}
	}
	// The exchange types too.
	for _, ex := range append(BotExchanges(n), ControlExchange(n)) {
		found := false
		for _, se := range c.Exchanges {
			if fill(se.Name) == ex.Name {
				found = true
				if se.Type != ex.Kind {
					t.Errorf("%s is %s, spec says %s", ex.Name, ex.Kind, se.Type)
				}
			}
		}
		if !found {
			t.Errorf("exchange %s not in spec/amqp.json", ex.Name)
		}
	}
	for _, ex := range c.Routing.Event.Examples {
		parts := strings.Split(ex, ".")
		id, _ := strconv.ParseUint(parts[3], 10, 64)
		var r Route
		switch parts[1] {
		case "guild":
			r = RouteEvent(parts[0], id, 0, 0)
		case "dm":
			r = RouteEvent(parts[0], 0, id, 0)
		default:
			r = RouteEvent(parts[0], 0, 0, 0)
		}
		if got := RoutingKey(parts[0], r); got != ex {
			t.Errorf("routing key %s, spec example %s", got, ex)
		}
	}
}
