package cluster

import "encoding/json"

// Calls from the active control process to a worker (key: the worker's
// ID).
const (
	// TypeShards asks for the worker's shards of a bot.
	TypeShards = "shards" // AppRequest -> ShardsReply
	// TypeHandover changes a shard's intents without a gap.
	TypeHandover = "handover" // HandoverRequest -> nothing
	// TypeSend sends a gateway command on a shard's session.
	TypeSend = "send" // SendRequest -> nothing
	// TypeEnd closes a bot's sessions for good (code 1000): it left.
	TypeEnd = "end" // AppRequest -> nothing
	// TypeSplit replaces a shard of N with shards p and p+N of 2N on the
	// same worker, without a gap (the shard count doubles). It answers
	// once the successors publish and are saved.
	TypeSplit = "split" // ShardRequest -> nothing
)

// Calls and notifications from a worker to control (key ControlKey).
const (
	// TypePermit asks for a login permit; answered once one is free (or
	// with Retry, to ask again: calls are bounded).
	TypePermit = "permit" // PermitRequest -> PermitReply
	// TypeIdentified tells control the permitted identify was sent.
	TypeIdentified = "identified" // IdentifiedNote, no reply
	// TypeChunk passes a GUILD_MEMBERS_CHUNK for a command control sent.
	TypeChunk = "chunk" // ChunkNote, no reply
	// TypeShardFailed reports a shard Discord refused (a fatal close).
	TypeShardFailed = "shard.failed" // ShardFailedNote, no reply
)

// AppRequest names a bot.
type AppRequest struct {
	App uint64 `json:"app"`
}

// ShardInfo is one shard on a worker.
type ShardInfo struct {
	Count     int    `json:"count"`
	Intents   uint64 `json:"intents"`
	Connected bool   `json:"connected"`
	Guilds    int    `json:"guilds"`
}

// ShardsReply lists the worker's shards of a bot, by shard ID. A split's
// successors are left out until they take over, and the old shard after.
type ShardsReply struct {
	Shards map[int]ShardInfo `json:"shards"`
}

// ShardRequest names one shard of a bot: shard Shard of Count.
type ShardRequest struct {
	App   uint64 `json:"app"`
	Shard int    `json:"shard"`
	Count int    `json:"count"`
}

// HandoverRequest moves a shard to a session with Intents.
type HandoverRequest struct {
	App     uint64 `json:"app"`
	Shard   int    `json:"shard"`
	Count   int    `json:"count"`
	Intents uint64 `json:"intents"`
}

// SendRequest sends opcode Op with D on a shard. The chunks answering a
// member request with a dgw nonce go back to control (TypeChunk).
type SendRequest struct {
	App   uint64          `json:"app"`
	Shard int             `json:"shard"`
	Count int             `json:"count"`
	Op    int             `json:"op"`
	D     json.RawMessage `json:"d"`
}

// PermitRequest asks for a login for a shard.
type PermitRequest struct {
	App   uint64 `json:"app"`
	Shard int    `json:"shard"`
}

// PermitReply grants a login (ID: report it with TypeIdentified) or asks
// to call again (Retry).
type PermitReply struct {
	ID    string `json:"id,omitempty"`
	Retry bool   `json:"retry,omitempty"`
}

// IdentifiedNote reports a permitted identify as sent (or abandoned).
type IdentifiedNote struct {
	ID string `json:"id"`
}

// ChunkNote is a GUILD_MEMBERS_CHUNK for a command control sent.
type ChunkNote struct {
	App   uint64          `json:"app"`
	Shard int             `json:"shard"`
	Data  json.RawMessage `json:"data"`
}

// ShardFailedNote reports a shard ended by a fatal close (4004: the token
// was rejected).
type ShardFailedNote struct {
	App     uint64 `json:"app"`
	Shard   int    `json:"shard"`
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// KeyBotInfo is the stored value (per application) with what workers
// need to run a bot's shards; control writes it.
const KeyBotInfo = "cluster.bot"

// BotInfo is KeyBotInfo's value.
type BotInfo struct {
	GatewayURL string `json:"gatewayUrl"`
	Shards     int    `json:"shards"`
	// Intents are the desired intents, for new logins.
	Intents uint64 `json:"intents"`
}
