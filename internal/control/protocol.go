// Package control handles registrations: instances ask for events, and
// control creates their queues and bindings, assigns partitions and expires
// instances and services that go quiet.
package control

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/oriel-beck/dgw/spec"
)

// Version is the protocol version, "v" in every request.
const Version = 1

// SupportedVersions are the versions dgw accepts: the current major
// version and the previous one, once there is one.
var SupportedVersions = []int{Version}

// Request types.
const (
	TypeRegister   = "register"
	TypeHeartbeat  = "heartbeat"
	TypeUnregister = "unregister"
	// TypeCommand sends a gateway command (opcode 3 or 8).
	TypeCommand = "command"
	// TypeRotateCredentials gives the bot a new RabbitMQ user and password
	// and a new bot key (answered by the bot manager, not by a bot's
	// control server).
	TypeRotateCredentials = "rotate_credentials"
	// TypeReshard asks dgw to double the bot's shard count, without a
	// gap, as "dgw shards double" does.
	TypeReshard = "reshard"
)

// Reply statuses.
const (
	StatusActive         = "active"
	StatusPending        = "pending"
	StatusApprovalNeeded = "approval_needed"
	StatusRejected       = "rejected"
	StatusRemoved        = "removed"
	// StatusOK answers a command that was sent.
	StatusOK = "ok"
)

// Rejection codes.
const (
	CodeIntentNotAllowed    = "INTENT_NOT_ALLOWED"
	CodeEventNotCovered     = "EVENT_NOT_COVERED"
	CodeQueueConfigConflict = "QUEUE_CONFIG_CONFLICT"
	CodeBadRequest          = "BAD_REQUEST"
	// CodeUnknownInstance answers a heartbeat from an instance control does
	// not know (it expired, or the service was removed). The instance
	// registers again.
	CodeUnknownInstance = "UNKNOWN_INSTANCE"
	// CodeRateLimited: the shard has sent CommandsPerMinute commands in the
	// last minute. RetryAfterMs says when to retry.
	CodeRateLimited = "RATE_LIMITED"
	// CodeNotConnected: the shard's session is not connected right now.
	CodeNotConnected = "SHARD_NOT_CONNECTED"
	// CodeUnsupportedVersion: "v" is not in SupportedVersions, listed in
	// the reply's supportedVersions.
	CodeUnsupportedVersion = "UNSUPPORTED_VERSION"
	// CodeJoinKeyInvalid: register or rotate_credentials without the
	// correct join key.
	CodeJoinKeyInvalid = "JOIN_KEY_INVALID"
	// CodeJoinRateLimited: too many wrong join keys from this reply
	// address; retry after retryAfterMs.
	CodeJoinRateLimited = "JOIN_RATE_LIMITED"
	// CodeBotTokenInvalid: Discord rejected the bot token.
	CodeBotTokenInvalid = "BOT_TOKEN_INVALID"
	// CodeBotKeyInvalid: bot.key is not a current bot key (it was replaced
	// by a new token or rotate_credentials, or the bot left).
	CodeBotKeyInvalid = "BOT_KEY_INVALID"
	// CodeInsecureTransport: tokens and join keys are refused over this
	// broker connection (plain AMQP to a public address).
	CodeInsecureTransport = "INSECURE_TRANSPORT"
	// CodeUnavailable: dgw cannot answer for this bot right now (it is
	// being set up, restarting or leaving); retry after retryAfterMs.
	CodeUnavailable = "UNAVAILABLE"
	// CodeReshardRefused: the shard count cannot double (SHARDS is set,
	// or Discord refused the doubled count until dgw restarts).
	CodeReshardRefused = "RESHARD_REFUSED"
)

// Modes and orderings.
const (
	ModeShared     = "shared"
	ModeBroadcast  = "broadcast"
	OrderingGuild  = "guild"
	OrderingNone   = "none"
	MaxPartitions  = 64
	defaultTTLSecs = 600
	defaultMaxSize = 1 << 30
)

// Request is a message on the control exchange.
type Request struct {
	Type          string          `json:"type"`
	V             int             `json:"v"`
	Service       string          `json:"service"`
	InstanceID    string          `json:"instanceId"`
	Intents       json.RawMessage `json:"intents,omitempty"`
	Events        []string        `json:"events,omitempty"`
	Mode          string          `json:"mode,omitempty"`
	Ordering      string          `json:"ordering,omitempty"`
	Partitions    int             `json:"partitions,omitempty"`
	Queue         *QueueOptions   `json:"queue,omitempty"`
	RemoveService bool            `json:"removeService,omitempty"`
	// RemoveBot (unregister) makes the bot leave at once.
	RemoveBot bool `json:"removeBot,omitempty"`
	// Bot identifies the bot: its token (register and rotate_credentials
	// only, with JoinKey) or its bot key (every request). None of them is
	// ever logged.
	Bot     *BotAuth `json:"bot,omitempty"`
	JoinKey string   `json:"joinKey,omitempty"`
	// Op and D are a command's opcode and payload.
	Op int             `json:"op,omitempty"`
	D  json.RawMessage `json:"d,omitempty"`
}

// BotAuth identifies the bot: exactly one of Token and Key.
type BotAuth struct {
	Token string `json:"token,omitempty"`
	// Key is the bot key from a register reply.
	Key string `json:"key,omitempty"`
}

// LogValue keeps the token and key out of logs.
func (b *BotAuth) LogValue() string { return "[hidden]" }

// BrokerLogin is the bot's own RabbitMQ login, in a register or
// rotate_credentials reply.
type BrokerLogin struct {
	Vhost    string `json:"vhost"`
	Username string `json:"username"`
	Password string `json:"password"`
}

// QueueOptions change a service's queue limits.
type QueueOptions struct {
	MessageTTLSeconds int64 `json:"messageTtlSeconds,omitempty"`
	MaxBytes          int64 `json:"maxBytes,omitempty"`
}

// Reply answers a request.
type Reply struct {
	Status  string `json:"status"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
	// Queues are the event queues this instance consumes now.
	Queues []string `json:"queues"`
	// Partitions are the partition numbers behind Queues (shared mode).
	Partitions []int `json:"partitions"`
	// InteractionsQueue, if set, holds the service's interactions; every
	// instance consumes it.
	InteractionsQueue string `json:"interactionsQueue,omitempty"`
	// MissingIntents are not active on every shard yet.
	MissingIntents []string `json:"missingIntents"`
	// BlockedIntents were refused by Discord and will not arrive.
	BlockedIntents   []string `json:"blockedIntents"`
	ShardsReady      string   `json:"shardsReady,omitempty"`
	HeartbeatSeconds int      `json:"heartbeatSeconds,omitempty"`
	// GatewayLatencyMs is how long Discord took to acknowledge each shard's
	// last heartbeat, by shard ID; nil is not known. Absent in a cluster.
	GatewayLatencyMs []*int64 `json:"gatewayLatencyMs,omitempty"`
	RestURL          string   `json:"restUrl,omitempty"`
	// RestSecret is the bot's REST proxy secret (each bot has its own).
	// Instances send "Authorization: Bot <secret>".
	RestSecret string `json:"restSecret,omitempty"`
	// Nonce is the nonce dgw gave a request guild members command. Its
	// chunks follow on the reply queue with the same correlation ID and
	// type GUILD_MEMBERS_CHUNK.
	Nonce string `json:"nonce,omitempty"`
	// RetryAfterMs comes with RATE_LIMITED.
	RetryAfterMs int64 `json:"retryAfterMs,omitempty"`
	// SupportedVersions comes with UNSUPPORTED_VERSION.
	SupportedVersions []int `json:"supportedVersions,omitempty"`
	// ApplicationID and Broker come with register and rotate_credentials
	// replies from the bot manager. Broker is absent with ISOLATION=prefix:
	// the instance keeps using its connection.
	ApplicationID string       `json:"applicationId,omitempty"`
	Broker        *BrokerLogin `json:"broker,omitempty"`
	// BotKey (register and rotate_credentials) identifies the bot in
	// later requests, as bot.key, instead of its token.
	BotKey string `json:"botKey,omitempty"`
	// Reshard answers a reshard request.
	Reshard *ReshardResult `json:"reshard,omitempty"`
}

// ReshardResult answers a reshard request: the shard count doubles From
// To, starting within a minute. Doubling: it runs already.
type ReshardResult struct {
	From     int  `json:"from"`
	To       int  `json:"to"`
	Doubling bool `json:"doubling"`
}

// ReshardRefused is the error Config.Reshard returns when the shard count
// cannot double.
type ReshardRefused struct{ Reason string }

func (e *ReshardRefused) Error() string { return e.Reason }

// Reject returns a rejected reply.
func Reject(code string, retryAfter time.Duration, format string, args ...any) Reply {
	r := reject(code, format, args...)
	r.retryAfter = retryAfter
	return r.reply()
}

// rejection is a request control refuses.
type rejection struct {
	code       string
	msg        string
	missing    []string
	retryAfter time.Duration
}

func (r *rejection) Error() string { return r.code + ": " + r.msg }

func reject(code, format string, args ...any) *rejection {
	return &rejection{code: code, msg: fmt.Sprintf(format, args...)}
}

func (r *rejection) reply() Reply {
	rep := Reply{Status: StatusRejected, Code: r.code, Message: r.msg, Queues: []string{},
		Partitions: []int{}, MissingIntents: orEmpty(r.missing), BlockedIntents: []string{},
		RetryAfterMs: r.retryAfter.Milliseconds()}
	if r.code == CodeUnsupportedVersion {
		rep.SupportedVersions = SupportedVersions
	}
	return rep
}

func orEmpty[T any](s []T) []T {
	if s == nil {
		return []T{}
	}
	return s
}

var (
	serviceRe  = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,62}$`)
	instanceRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	eventRe    = regexp.MustCompile(`^[A-Z0-9_]{1,64}$`)
)

// registration is a validated register request.
type registration struct {
	service    string
	instance   string
	intents    uint64
	events     []string
	mode       string
	ordering   string
	partitions int
	ttlMs      int64
	maxBytes   int64
}

// decode parses and checks a request's common fields.
func decode(body []byte) (Request, *rejection) {
	var r Request
	if err := json.Unmarshal(body, &r); err != nil {
		return r, reject(CodeBadRequest, "not a JSON request: %v", err)
	}
	if !slices.Contains(SupportedVersions, r.V) {
		return r, reject(CodeUnsupportedVersion, "protocol version %d is not supported; use one of %v", r.V, SupportedVersions)
	}
	switch r.Type {
	case TypeRegister, TypeHeartbeat, TypeUnregister, TypeCommand, TypeReshard:
	default:
		return r, reject(CodeBadRequest, "unknown request type %q", r.Type)
	}
	if !serviceRe.MatchString(r.Service) {
		return r, reject(CodeBadRequest, "service %q: use 1-63 lowercase letters, digits, '-' and '_'", r.Service)
	}
	if !instanceRe.MatchString(r.InstanceID) {
		return r, reject(CodeBadRequest, "instanceId %q: use 1-64 letters, digits, '-' and '_'", r.InstanceID)
	}
	return r, nil
}

// validateRegister checks a register request and fills in defaults.
func validateRegister(r Request) (registration, *rejection) {
	g := registration{service: r.Service, instance: r.InstanceID, events: r.Events,
		mode: r.Mode, ordering: r.Ordering, partitions: r.Partitions,
		ttlMs: defaultTTLSecs * 1000, maxBytes: defaultMaxSize}
	intents, err := parseIntents(r.Intents)
	if err != nil {
		return g, reject(CodeBadRequest, "intents: %v", err)
	}
	g.intents = intents
	for _, ev := range r.Events {
		if !eventRe.MatchString(ev) {
			return g, reject(CodeBadRequest, "event %q: use Discord's event names, like MESSAGE_CREATE", ev)
		}
	}
	if g.mode == "" {
		g.mode = ModeShared
	}
	if g.mode != ModeShared && g.mode != ModeBroadcast {
		return g, reject(CodeBadRequest, "mode %q: want shared or broadcast", g.mode)
	}
	if g.ordering == "" {
		g.ordering = OrderingGuild
	}
	if g.ordering != OrderingGuild && g.ordering != OrderingNone {
		return g, reject(CodeBadRequest, "ordering %q: want guild or none", g.ordering)
	}
	if g.partitions == 0 {
		g.partitions = 1
	}
	if g.partitions < 1 || g.partitions > MaxPartitions {
		return g, reject(CodeBadRequest, "partitions %d: want 1 to %d", g.partitions, MaxPartitions)
	}
	if g.mode == ModeBroadcast && g.partitions != 1 {
		return g, reject(CodeBadRequest, "broadcast mode has no partitions")
	}
	if q := r.Queue; q != nil {
		if q.MessageTTLSeconds < 0 || q.MaxBytes < 0 {
			return g, reject(CodeBadRequest, "queue limits must be positive")
		}
		if q.MessageTTLSeconds > 0 {
			g.ttlMs = q.MessageTTLSeconds * 1000
		}
		if q.MaxBytes > 0 {
			g.maxBytes = q.MaxBytes
		}
	}
	if missing := spec.Uncovered(g.intents, g.events); len(missing) > 0 {
		return g, reject(CodeEventNotCovered, "the intents never deliver %s", strings.Join(missing, ", "))
	}
	return g, nil
}

// parseIntents accepts a list of names or a bitfield.
func parseIntents(raw json.RawMessage) (uint64, error) {
	if len(raw) == 0 || string(raw) == "null" {
		return 0, errors.New("required: a list of names or a bitfield")
	}
	var n uint64
	if err := json.Unmarshal(raw, &n); err == nil {
		return n, nil
	}
	var names []string
	if err := json.Unmarshal(raw, &names); err != nil {
		return 0, errors.New("want a list of names or a bitfield")
	}
	return spec.ParseNames(names)
}
