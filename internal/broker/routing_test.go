package broker

import "testing"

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
