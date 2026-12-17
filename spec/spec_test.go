package spec

import (
	"reflect"
	"testing"
)

func TestRequired(t *testing.T) {
	gm, _ := ByName("GUILD_MESSAGES")
	dm, _ := ByName("DIRECT_MESSAGES")
	g, _ := ByName("GUILDS")
	members, _ := ByName("GUILD_MEMBERS")

	cases := []struct {
		event string
		scope Scope
		want  uint64
	}{
		{"MESSAGE_CREATE", ScopeGuild, gm.Mask()},
		{"MESSAGE_CREATE", ScopeDM, dm.Mask()},
		{"MESSAGE_DELETE_BULK", ScopeDM, 0},
		{"THREAD_MEMBERS_UPDATE", ScopeGuild, g.Mask() | members.Mask()},
		{"INTERACTION_CREATE", ScopeGuild, 0},
		{"READY", ScopeGlobal, 0},
		{"SOME_FUTURE_EVENT", ScopeGuild, 0},
	}
	for _, c := range cases {
		if got := Required(c.event, c.scope); got != c.want {
			t.Errorf("Required(%s, %s) = %b, want %b", c.event, c.scope, got, c.want)
		}
	}
}

func TestAllowed(t *testing.T) {
	gm, _ := ByName("GUILD_MESSAGES")
	if Allowed("MESSAGE_CREATE", ScopeDM, gm.Mask()) {
		t.Error("GUILD_MESSAGES must not allow direct messages")
	}
	if !Allowed("MESSAGE_CREATE", ScopeGuild, gm.Mask()) {
		t.Error("GUILD_MESSAGES must allow guild messages")
	}
	if !Allowed("UNKNOWN_EVENT", ScopeGuild, 0) {
		t.Error("unknown events pass through")
	}
}

func TestMasks(t *testing.T) {
	if got := Privileged(); got != 1<<1|1<<8|1<<15 {
		t.Errorf("Privileged() = %b", got)
	}
	mask, err := ParseNames([]string{"guilds", "GUILD_MESSAGES", "MESSAGE_CONTENT"})
	if err != nil || mask != 1|1<<9|1<<15 {
		t.Fatalf("ParseNames = %b, %v", mask, err)
	}
	if _, err := ParseNames([]string{"NOPE"}); err == nil {
		t.Error("unknown name must fail")
	}
	names := Names(mask | 1<<40)
	if len(names) != 3 || names[0] != "GUILDS" || names[2] != "MESSAGE_CONTENT" {
		t.Errorf("Names = %v", names)
	}
	if Known()&(1<<40) != 0 {
		t.Error("bit 40 is not a known intent")
	}
}

func TestBindings(t *testing.T) {
	gm, _ := ParseNames([]string{"GUILD_MESSAGES"})
	dm, _ := ParseNames([]string{"DIRECT_MESSAGES"})
	got := Bindings(gm|dm, []string{"MESSAGE_CREATE", "INTERACTION_CREATE", "NEW_THING", "MESSAGE_CREATE"})
	want := []Binding{{"INTERACTION_CREATE", AnyScope}, {"MESSAGE_CREATE", ScopeDM}, {"MESSAGE_CREATE", ScopeGuild}, {"NEW_THING", AnyScope}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v", got)
	}
	// Only GUILD_MESSAGES: no direct messages.
	for _, b := range Bindings(gm, nil) {
		if b.Scope == ScopeDM {
			t.Fatalf("dm binding %v", b)
		}
		if b.Event == "GUILD_CREATE" {
			t.Fatal("GUILD_CREATE needs GUILDS")
		}
	}
	all := map[string]bool{}
	for _, b := range Bindings(gm, nil) {
		all[b.Event] = true
	}
	for _, ev := range []string{"MESSAGE_CREATE", "INTERACTION_CREATE", "USER_UPDATE", "MESSAGE_DELETE_BULK"} {
		if !all[ev] {
			t.Errorf("missing %s", ev)
		}
	}
}

func TestUncovered(t *testing.T) {
	gm, _ := ParseNames([]string{"GUILD_MESSAGES"})
	got := Uncovered(gm, []string{"MESSAGE_CREATE", "GUILD_MEMBER_ADD", "INTERACTION_CREATE", "NEW_THING"})
	if !reflect.DeepEqual(got, []string{"GUILD_MEMBER_ADD"}) {
		t.Fatalf("got %v", got)
	}
}
