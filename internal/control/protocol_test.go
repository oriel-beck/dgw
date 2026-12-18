package control

import (
	"reflect"
	"testing"
)

func TestDecode(t *testing.T) {
	for _, tc := range []struct {
		body, code string
	}{
		{`nope`, CodeBadRequest},
		{`{"type":"register","v":2,"service":"a","instanceId":"i"}`, CodeUnsupportedVersion},
		{`{"type":"dance","v":1,"service":"a","instanceId":"i"}`, CodeBadRequest},
		{`{"type":"heartbeat","v":1,"service":"Bad.Name","instanceId":"i"}`, CodeBadRequest},
		{`{"type":"heartbeat","v":1,"service":"a","instanceId":"has space"}`, CodeBadRequest},
		{`{"type":"heartbeat","v":1,"service":"a","instanceId":"0b0f-12"}`, ""},
	} {
		_, rej := decode([]byte(tc.body))
		got := ""
		if rej != nil {
			got = rej.code
		}
		if got != tc.code {
			t.Errorf("%s: code %q, want %q", tc.body, got, tc.code)
		}
	}
}

func TestValidateRegister(t *testing.T) {
	base := func(json string) Request {
		r, rej := decode([]byte(`{"type":"register","v":1,"service":"mod","instanceId":"i1",` + json + `}`))
		if rej != nil {
			t.Fatalf("%s: %v", json, rej)
		}
		return r
	}
	g, rej := validateRegister(base(`"intents":["GUILD_MESSAGES","MESSAGE_CONTENT"],"events":["MESSAGE_CREATE"]`))
	if rej != nil {
		t.Fatal(rej)
	}
	if g.intents != 1<<9|1<<15 || g.mode != ModeShared || g.ordering != OrderingGuild || g.partitions != 1 ||
		g.ttlMs != 600000 || g.maxBytes != 1<<30 {
		t.Fatalf("defaults: %+v", g)
	}
	g, rej = validateRegister(base(`"intents":512,"partitions":8,"ordering":"none","queue":{"messageTtlSeconds":60,"maxBytes":1000}`))
	if rej != nil || g.intents != 512 || g.partitions != 8 || g.ttlMs != 60000 || g.maxBytes != 1000 {
		t.Fatalf("%+v %v", g, rej)
	}
	for _, tc := range []struct{ json, code string }{
		{`"events":["MESSAGE_CREATE"]`, CodeBadRequest}, // no intents
		{`"intents":["NOPE"]`, CodeBadRequest},
		{`"intents":"GUILDS"`, CodeBadRequest},
		{`"intents":[],"mode":"fanout"`, CodeBadRequest},
		{`"intents":[],"ordering":"strict"`, CodeBadRequest},
		{`"intents":[],"partitions":65`, CodeBadRequest},
		{`"intents":[],"partitions":-1`, CodeBadRequest},
		{`"intents":[],"mode":"broadcast","partitions":2`, CodeBadRequest},
		{`"intents":[],"events":["message_create"]`, CodeBadRequest},
		{`"intents":["GUILD_MESSAGES"],"events":["GUILD_MEMBER_ADD"]`, CodeEventNotCovered},
		{`"intents":[],"events":["INTERACTION_CREATE","SOME_NEW_EVENT"]`, ""},
	} {
		_, rej := validateRegister(base(tc.json))
		got := ""
		if rej != nil {
			got = rej.code
		}
		if got != tc.code {
			t.Errorf("%s: code %q, want %q (%v)", tc.json, got, tc.code, rej)
		}
	}
}

func TestPartitionsFor(t *testing.T) {
	sv := &service{Mode: ModeShared, Ordering: OrderingGuild, Partitions: 8, Instances: map[string]*instance{
		"b": {Registered: 2}, "a": {Registered: 2}, "c": {Registered: 1},
	}}
	// Oldest first, then by ID: c, a, b.
	want := map[string][]int{"c": {0, 3, 6}, "a": {1, 4, 7}, "b": {2, 5}}
	for id, w := range want {
		if got := sv.partitionsFor(id); !reflect.DeepEqual(got, w) {
			t.Errorf("%s: %v, want %v", id, got, w)
		}
	}
	if got := sv.partitionsFor("gone"); len(got) != 0 {
		t.Errorf("unknown instance: %v", got)
	}
	sv.Ordering = OrderingNone
	if got := sv.partitionsFor("b"); len(got) != 8 {
		t.Errorf("no ordering: %v", got)
	}
	sv.Partitions, sv.Ordering = 2, OrderingGuild
	if got := sv.partitionsFor("b"); len(got) != 0 {
		t.Errorf("more instances than partitions: %v", got)
	}
}

func TestWanted(t *testing.T) {
	sv := &service{Instances: map[string]*instance{}}
	if _, _, ok := sv.wanted(); ok {
		t.Fatal("no instances must keep the bindings")
	}
	sv.Instances["a"] = &instance{Intents: 1 << 9, Events: []string{"MESSAGE_CREATE", "INTERACTION_CREATE"}}
	sv.Instances["b"] = &instance{Intents: 1<<9 | 1<<12, Events: []string{"MESSAGE_DELETE"}}
	keys, inter, ok := sv.wanted()
	want := []string{"MESSAGE_CREATE.guild.#", "MESSAGE_DELETE.dm.#", "MESSAGE_DELETE.guild.#"}
	if !ok || !inter || !reflect.DeepEqual(keys, want) {
		t.Fatalf("%v %v %v", keys, inter, ok)
	}
}
