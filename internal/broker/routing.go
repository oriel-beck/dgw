// Package broker owns the RabbitMQ side: exchange and queue names, routing
// keys, and a publisher with confirms that reconnects on its own.
package broker

import (
	"strconv"

	"github.com/oriel-beck/dgw/spec"
)

// Slots is the number of routing slots. A guild always maps to one slot, so
// a service can split its traffic over several queues while each guild stays
// in one queue.
const Slots = 64

// Slot returns the routing slot of a snowflake ID: (id >> 22) % 64.
func Slot(id uint64) int { return int((id >> 22) % Slots) }

// Route says where an event belongs.
type Route struct {
	Scope spec.Scope
	// ID is the guild ID, the channel ID for direct messages, or 0.
	ID   uint64
	Slot int
}

// RouteEvent works out an event's scope and ID from its routing IDs (the
// top-level guild_id, channel_id and id of its payload):
//
//   - with a guild_id, or for GUILD_CREATE/UPDATE/DELETE (keyed by the
//     guild's own id), it is a guild event;
//   - with only a channel_id it is a direct-message event;
//   - otherwise it is global, with ID 0.
func RouteEvent(name string, guildID, channelID, id uint64) Route {
	switch {
	case guildID != 0:
		return Route{Scope: spec.ScopeGuild, ID: guildID, Slot: Slot(guildID)}
	case id != 0 && (name == "GUILD_CREATE" || name == "GUILD_UPDATE" || name == "GUILD_DELETE"):
		return Route{Scope: spec.ScopeGuild, ID: id, Slot: Slot(id)}
	case channelID != 0:
		return Route{Scope: spec.ScopeDM, ID: channelID, Slot: Slot(channelID)}
	default:
		return Route{Scope: spec.ScopeGlobal}
	}
}

// RoutingKey returns {EVENT}.{scope}.{slot}.{id}.
func RoutingKey(name string, r Route) string {
	b := make([]byte, 0, len(name)+32)
	b = append(b, name...)
	b = append(b, '.')
	b = append(b, r.Scope...)
	b = append(b, '.')
	b = strconv.AppendInt(b, int64(r.Slot), 10)
	b = append(b, '.')
	b = strconv.AppendUint(b, r.ID, 10)
	return string(b)
}

// Endpoint is where one bot's events, queues and status messages live: a
// RabbitMQ URL (its vhost and user) and the names in it: with
// ISOLATION=vhost the bot's own vhost and NAMESPACE, with ISOLATION=prefix
// AMQP_URL and the namespace <NAMESPACE>-<app>.
type Endpoint struct {
	URL   string
	Names Names
}

// Names are the exchange and queue names under one namespace.
type Names struct {
	Namespace string
}

// Events is the topic exchange for Discord events.
func (n Names) Events() string { return n.Namespace + ".events" }

// Control is the direct exchange for requests from instances.
func (n Names) Control() string { return n.Namespace + ".control" }

// Status is the topic exchange for status announcements.
func (n Names) Status() string { return n.Namespace + ".status" }

// ControlQueue holds requests sent to the control exchange with
// ControlKey.
func (n Names) ControlQueue() string { return n.Namespace + ".control.requests" }

// ControlKey is the routing key for requests on the control exchange.
const ControlKey = "request"

// ServiceExchange is a service's own topic exchange. The events exchange
// feeds it the events the service wants; it splits them over the
// service's queues by slot. INTERACTION_CREATE bypasses it.
func (n Names) ServiceExchange(service string) string { return n.Namespace + ".s." + service }

// PartitionQueue is partition p of a service.
func (n Names) PartitionQueue(service string, p int) string {
	return n.Namespace + ".q." + service + "." + strconv.Itoa(p)
}

// InteractionsQueue holds a service's interactions only.
func (n Names) InteractionsQueue(service string) string {
	return n.Namespace + ".q." + service + ".interactions"
}

// InstanceQueue is one instance's queue in broadcast mode.
func (n Names) InstanceQueue(service, instanceID string) string {
	return n.Namespace + ".q." + service + ".i." + instanceID
}

// SlotKeys returns the binding keys that send partition p of n its share
// of the 64 slots: slot s goes to partition s % n.
func SlotKeys(p, n int) []string {
	if n <= 1 {
		return []string{"#"}
	}
	var keys []string
	for s := p; s < Slots; s += n {
		keys = append(keys, "*.*."+strconv.Itoa(s)+".*")
	}
	return keys
}
