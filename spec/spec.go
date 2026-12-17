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
)

func init() {
	var doc struct {
		Intents []struct {
			Name       string             `json:"name"`
			Bit        uint               `json:"bit"`
			Privileged bool               `json:"privileged"`
			Scopes     map[Scope][]string `json:"scopes"`
		} `json:"intents"`
	}
	if err := json.Unmarshal(intentsJSON, &doc); err != nil {
		panic("spec: bad intents.json: " + err.Error())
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
