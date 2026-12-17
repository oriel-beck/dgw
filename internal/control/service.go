package control

import (
	"encoding/json"
	"slices"
	"sort"
	"time"

	"github.com/oriel-beck/dgw/spec"
)

// service is a registered service and its live instances. It is saved as
// JSON in the store.
type service struct {
	Name       string `json:"name"`
	Mode       string `json:"mode"`
	Ordering   string `json:"ordering"`
	Partitions int    `json:"partitions"`
	TTLMs      int64  `json:"messageTtlMs"`
	MaxBytes   int64  `json:"maxBytes"`
	// Intents is the union of the instances' intents; it stays when the
	// last instance leaves, until the service expires.
	Intents uint64 `json:"intents"`
	// Instances by ID.
	Instances map[string]*instance `json:"instances"`
	// EmptySince is when the last instance left (Unix ms), or 0.
	EmptySince int64 `json:"emptySince,omitempty"`
	// Bound are the routing keys bound from the events exchange to the
	// service exchange; Interactions says whether the interactions queue
	// is bound. Saved so that a restart can remove keys nobody wants.
	Bound        []string `json:"bound"`
	Interactions bool     `json:"interactions"`
}

// instance is one process of a service.
type instance struct {
	Intents    uint64   `json:"intents"`
	Events     []string `json:"events,omitempty"`
	Registered int64    `json:"registered"` // Unix ms
	lastSeen   time.Time
}

func newService(g registration) *service {
	return &service{Name: g.service, Mode: g.mode, Ordering: g.ordering, Partitions: g.partitions,
		TTLMs: g.ttlMs, MaxBytes: g.maxBytes, Instances: map[string]*instance{}}
}

// conflicts reports whether a registration asks for other queue settings.
func (s *service) conflicts(g registration) bool {
	return s.Mode != g.mode || s.Ordering != g.ordering || s.Partitions != g.partitions ||
		s.TTLMs != g.ttlMs || s.MaxBytes != g.maxBytes
}

// wanted returns the routing keys the live instances need from the events
// exchange (interactions excluded) and whether any wants interactions. The
// union covers every instance; with none live, it returns ok=false and the
// bindings stay as they are.
func (s *service) wanted() (keys []string, interactions, ok bool) {
	if len(s.Instances) == 0 {
		return nil, false, false
	}
	set := map[string]bool{}
	for _, in := range s.Instances {
		for _, b := range spec.Bindings(in.Intents, in.Events) {
			if b.Event == "INTERACTION_CREATE" {
				interactions = true
				continue
			}
			set[bindingKey(b)] = true
		}
	}
	for k := range set {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys, interactions, true
}

// bindingKey is the events-exchange key for one binding:
// MESSAGE_CREATE.guild.# or USER_UPDATE.#.
func bindingKey(b spec.Binding) string {
	if b.Scope == spec.AnyScope {
		return b.Event + ".#"
	}
	return b.Event + "." + string(b.Scope) + ".#"
}

// instanceIDs returns the live instances, oldest registration first.
func (s *service) instanceIDs() []string {
	ids := make([]string, 0, len(s.Instances))
	for id := range s.Instances {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(a, b int) bool {
		ia, ib := s.Instances[ids[a]], s.Instances[ids[b]]
		if ia.Registered != ib.Registered {
			return ia.Registered < ib.Registered
		}
		return ids[a] < ids[b]
	})
	return ids
}

// partitionsFor returns the partitions an instance consumes. With guild
// ordering each partition has one owner, spread round-robin over the
// instances by age; without ordering every instance consumes all of them.
func (s *service) partitionsFor(id string) []int {
	if s.Mode == ModeBroadcast {
		return []int{}
	}
	out := []int{}
	if s.Ordering == OrderingNone {
		for p := 0; p < s.Partitions; p++ {
			out = append(out, p)
		}
		return out
	}
	ids := s.instanceIDs()
	i := slices.Index(ids, id)
	if i < 0 {
		return out
	}
	for p := i; p < s.Partitions; p += len(ids) {
		out = append(out, p)
	}
	return out
}

func (s *service) marshal() []byte {
	b, _ := json.Marshal(s)
	return b
}

func unmarshalService(b []byte, now time.Time) (*service, error) {
	var s service
	if err := json.Unmarshal(b, &s); err != nil {
		return nil, err
	}
	if s.Instances == nil {
		s.Instances = map[string]*instance{}
	}
	// Instances get a full timeout to send their next heartbeat.
	for _, in := range s.Instances {
		in.lastSeen = now
	}
	return &s, nil
}

// updateIntents recomputes the service's intents from its live instances.
func (s *service) updateIntents() {
	if len(s.Instances) == 0 {
		return
	}
	var u uint64
	for _, in := range s.Instances {
		u |= in.Intents
	}
	s.Intents = u
}
