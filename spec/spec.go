// Package spec holds the machine-readable parts of the protocol: the Gateway
// intents and the events each one enables. The data lives in intents.json so
// that clients in other languages can use the same map.
package spec

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// Scope says where an event happened. It is part of the routing key.
type Scope string

const (
	ScopeGuild  Scope = "guild"
	ScopeDM     Scope = "dm"
	ScopeGlobal Scope = "global"
)

// Intent is one Gateway intent.
type Intent struct {
	Name       string
	Bit        uint
	Privileged bool
	// Events lists the events this intent enables, per scope.
	Events map[Scope][]string
}

// Mask returns the intent's bit as a bitfield.
func (i Intent) Mask() uint64 { return 1 << i.Bit }

//go:embed intents.json
var intentsJSON []byte

var (
	intents    []Intent
	byName     = map[string]Intent{}
	required   = map[Scope]map[string]uint64{}
	privileged uint64
	known      uint64
	always     = map[string]bool{}
)

func init() {
	var doc struct {
		Intents []struct {
			Name       string             `json:"name"`
			Bit        uint               `json:"bit"`
			Privileged bool               `json:"privileged"`
			Scopes     map[Scope][]string `json:"scopes"`
		} `json:"intents"`
		Always []string `json:"always"`
	}
	if err := json.Unmarshal(intentsJSON, &doc); err != nil {
		panic("spec: bad intents.json: " + err.Error())
	}
	for _, ev := range doc.Always {
		always[ev] = true
	}
	for _, d := range doc.Intents {
		in := Intent{Name: d.Name, Bit: d.Bit, Privileged: d.Privileged, Events: d.Scopes}
		intents = append(intents, in)
		byName[in.Name] = in
		known |= in.Mask()
		if in.Privileged {
			privileged |= in.Mask()
		}
		for scope, events := range d.Scopes {
			if required[scope] == nil {
				required[scope] = map[string]uint64{}
			}
			for _, ev := range events {
				required[scope][ev] |= in.Mask()
			}
		}
	}
}

// Intents returns every known intent, ordered by bit.
func Intents() []Intent {
	out := append([]Intent(nil), intents...)
	sort.Slice(out, func(a, b int) bool { return out[a].Bit < out[b].Bit })
	return out
}

// Known is the bitfield of every intent in the map.
func Known() uint64 { return known }

// Privileged is the bitfield of the privileged intents.
func Privileged() uint64 { return privileged }

// Required returns the intents that enable event in scope. Any one of them is
// enough. Zero means the event needs no intent and is always sent.
func Required(event string, scope Scope) uint64 { return required[scope][event] }

// Allowed reports whether a session with the given intents receives event in
// scope.
func Allowed(event string, scope Scope, intents uint64) bool {
	m := Required(event, scope)
	return m == 0 || intents&m != 0
}

// ByName returns the intent with the given name, such as "GUILD_MESSAGES".
func ByName(name string) (Intent, bool) {
	in, ok := byName[name]
	return in, ok
}

// ParseNames turns intent names into a bitfield.
func ParseNames(names []string) (uint64, error) {
	var mask uint64
	for _, n := range names {
		in, ok := byName[strings.ToUpper(n)]
		if !ok {
			return 0, fmt.Errorf("unknown intent %q", n)
		}
		mask |= in.Mask()
	}
	return mask, nil
}

// Names returns the names of the known intents in mask, ordered by bit.
// Unknown bits are left out.
func Names(mask uint64) []string {
	var out []string
	for _, in := range Intents() {
		if mask&in.Mask() != 0 {
			out = append(out, in.Name)
		}
	}
	return out
}

// Always reports whether event is sent without any intent, in any scope.
func Always(event string) bool { return always[event] }

// KnownEvent reports whether event is in the spec, under an intent or as an
// always-sent event.
func KnownEvent(event string) bool {
	if always[event] {
		return true
	}
	for _, m := range required {
		if m[event] != 0 {
			return true
		}
	}
	return false
}

// AnyScope in a Binding means the event is wanted in every scope.
const AnyScope Scope = "*"

// Binding is one event in one scope that a service receives.
type Binding struct {
	Event string
	Scope Scope
}

// Bindings returns the events and scopes a service with the given intents
// receives. With no events it is everything the intents allow, plus the
// always-sent events. Listed events narrow that; an event unknown to the
// spec passes through in every scope, so new Discord events need no
// release. The result is sorted.
func Bindings(intents uint64, events []string) []Binding {
	var out []Binding
	add := func(ev string) {
		if always[ev] || !KnownEvent(ev) {
			out = append(out, Binding{ev, AnyScope})
			return
		}
		for _, scope := range []Scope{ScopeGuild, ScopeDM, ScopeGlobal} {
			if m := required[scope][ev]; m != 0 && intents&m != 0 {
				out = append(out, Binding{ev, scope})
			}
		}
	}
	if len(events) == 0 {
		seen := map[string]bool{}
		for ev := range always {
			seen[ev] = true
		}
		for _, m := range required {
			for ev := range m {
				seen[ev] = true
			}
		}
		for ev := range seen {
			add(ev)
		}
	} else {
		seen := map[string]bool{}
		for _, ev := range events {
			if !seen[ev] {
				seen[ev] = true
				add(ev)
			}
		}
	}
	sort.Slice(out, func(a, b int) bool {
		if out[a].Event != out[b].Event {
			return out[a].Event < out[b].Event
		}
		return out[a].Scope < out[b].Scope
	})
	return out
}

// Uncovered returns the listed events that the intents never deliver: known
// events whose intents are all missing.
func Uncovered(intents uint64, events []string) []string {
	var out []string
	for _, ev := range events {
		if always[ev] || !KnownEvent(ev) {
			continue
		}
		covered := false
		for _, m := range required {
			if m[ev]&intents != 0 {
				covered = true
			}
		}
		if !covered {
			out = append(out, ev)
		}
	}
	return out
}
