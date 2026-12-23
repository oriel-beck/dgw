package control

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Commander sends gateway commands on the shards' sessions.
type Commander interface {
	// ShardIDs returns the IDs of the running shards.
	ShardIDs() []int
	// GuildShard returns the ID of the shard that gets a guild's events.
	// While the shard count doubles, shards of both counts run.
	GuildShard(guild uint64) int
	// Send sends opcode op with payload d on shard id's session.
	Send(ctx context.Context, id, op int, d json.RawMessage) error
}

// Command limits. Discord closes a session that sends more than 120
// payloads in 60 seconds; heartbeats need some of those.
const (
	CommandsPerMinute = 60
	commandWindow     = time.Minute
	// chunkTTL forgets a member request whose chunks stopped coming.
	chunkTTL = 2 * time.Minute
	// noncePrefix marks nonces dgw made (Discord allows 32 bytes).
	noncePrefix = "dgw"
)

// Opcodes a command may use.
const (
	OpPresenceUpdate      = 3
	OpRequestGuildMembers = 8
)

// commandLimiter allows CommandsPerMinute per shard in any minute. It is
// used on the control goroutine only.
type commandLimiter struct {
	sent map[int][]time.Time
}

// wait returns how long until every shard in ids has room (0: now).
func (l *commandLimiter) wait(ids []int, now time.Time) time.Duration {
	var wait time.Duration
	for _, id := range ids {
		ts := l.trim(id, now)
		if len(ts) >= CommandsPerMinute {
			wait = max(wait, ts[0].Add(commandWindow).Sub(now))
		}
	}
	return wait
}

func (l *commandLimiter) trim(id int, now time.Time) []time.Time {
	ts := l.sent[id]
	i := 0
	for i < len(ts) && now.Sub(ts[i]) >= commandWindow {
		i++
	}
	ts = ts[i:]
	l.sent[id] = ts
	return ts
}

func (l *commandLimiter) add(id int, now time.Time) {
	l.sent[id] = append(l.sent[id], now)
}

// chunkTarget is where the chunks of one member request go.
type chunkTarget struct {
	replyTo, correlationID string
	expires                time.Time
}

// chunk is a GUILD_MEMBERS_CHUNK on its way to its requester.
type chunk struct {
	to   chunkTarget
	data json.RawMessage
}

// chunkRouter matches member chunks to requests by nonce. It is used from
// the shards' goroutines and the control goroutine.
type chunkRouter struct {
	mu      sync.Mutex
	pending map[string]chunkTarget
	out     chan *chunk // pointers: every bot has one of these buffers
	now     func() time.Time
}

func newChunkRouter(now func() time.Time) *chunkRouter {
	return &chunkRouter{pending: map[string]chunkTarget{}, out: make(chan *chunk, 1024), now: now}
}

func (r *chunkRouter) add(nonce string, to chunkTarget) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	for n, t := range r.pending {
		if now.After(t.expires) {
			delete(r.pending, n)
		}
	}
	to.expires = now.Add(chunkTTL)
	r.pending[nonce] = to
}

func (r *chunkRouter) forget(nonce string) {
	r.mu.Lock()
	delete(r.pending, nonce)
	r.mu.Unlock()
}

// route takes a chunk for a request dgw sent; it returns false for others,
// which are published like any event.
func (r *chunkRouter) route(data json.RawMessage) bool {
	var c struct {
		Nonce      string `json:"nonce"`
		ChunkIndex int    `json:"chunk_index"`
		ChunkCount int    `json:"chunk_count"`
	}
	if json.Unmarshal(data, &c) != nil || !CommandNonce(c.Nonce) {
		return false
	}
	r.mu.Lock()
	to, ok := r.pending[c.Nonce]
	if ok {
		to.expires = r.now().Add(chunkTTL)
		r.pending[c.Nonce] = to
		if c.ChunkIndex >= c.ChunkCount-1 {
			delete(r.pending, c.Nonce)
		}
	}
	r.mu.Unlock()
	if ok {
		select {
		case r.out <- &chunk{to: to, data: append(json.RawMessage(nil), data...)}:
		default:
			// The control goroutine is far behind (RabbitMQ down): the
			// requester times out.
		}
	}
	// A chunk with dgw's nonce is never published, even late.
	return true
}

// CommandNonce reports whether nonce is one dgw gave a command it sent:
// the chunks answering it are never published.
func CommandNonce(nonce string) bool {
	return strings.HasPrefix(nonce, noncePrefix) && len(nonce) == len(noncePrefix)+24
}

func newNonce() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return noncePrefix + hex.EncodeToString(b)
}

// OnChunk takes a GUILD_MEMBERS_CHUNK from a shard (see shard.Config). It
// returns true if it answers a command sent through control.
func (s *Server) OnChunk(data json.RawMessage) bool { return s.chunks.route(data) }

// command sends a gateway command for an instance. replyTo and
// correlationID address the member chunks of opcode 8.
func (s *Server) command(ctx context.Context, r Request, replyTo, correlationID string) (Reply, *rejection) {
	if s.cfg.Commands == nil {
		return Reply{}, reject(CodeBadRequest, "commands are not available")
	}
	var shards []int
	d := r.D
	nonce := ""
	switch r.Op {
	case OpPresenceUpdate:
		var p map[string]json.RawMessage
		if err := json.Unmarshal(d, &p); err != nil || p == nil {
			return Reply{}, reject(CodeBadRequest, "d: want a presence object")
		}
		shards = s.cfg.Commands.ShardIDs()
	case OpRequestGuildMembers:
		var p map[string]json.RawMessage
		if err := json.Unmarshal(d, &p); err != nil || p == nil {
			return Reply{}, reject(CodeBadRequest, "d: want a request guild members object")
		}
		var gid string
		if err := json.Unmarshal(p["guild_id"], &gid); err != nil {
			return Reply{}, reject(CodeBadRequest, "d.guild_id: want one guild ID")
		}
		id, err := strconv.ParseUint(gid, 10, 64)
		if err != nil {
			return Reply{}, reject(CodeBadRequest, "d.guild_id %q is not a snowflake", gid)
		}
		if p["query"] == nil && p["user_ids"] == nil {
			return Reply{}, reject(CodeBadRequest, "d: set query or user_ids")
		}
		if replyTo == "" {
			return Reply{}, reject(CodeBadRequest, "opcode 8 needs reply_to for its chunks")
		}
		shards = []int{s.cfg.Commands.GuildShard(id)}
		nonce = newNonce()
		p["nonce"], _ = json.Marshal(nonce)
		d, _ = json.Marshal(p)
	default:
		return Reply{}, reject(CodeBadRequest, "opcode %d: commands may use 3 (presence update) or 8 (request guild members)", r.Op)
	}
	now := s.now()
	if wait := s.limiter.wait(shards, now); wait > 0 {
		rej := reject(CodeRateLimited, "more than %d commands a minute on a shard; retry in %s", CommandsPerMinute, wait.Round(time.Millisecond))
		rej.retryAfter = wait
		return Reply{}, rej
	}
	if nonce != "" {
		s.chunks.add(nonce, chunkTarget{replyTo: replyTo, correlationID: correlationID})
	}
	sctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	sent := 0
	var firstErr error
	for _, id := range shards {
		if err := s.cfg.Commands.Send(sctx, id, r.Op, d); err != nil {
			s.log.Warn("command not sent", "op", r.Op, "shard", id, "err", err)
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		s.limiter.add(id, now)
		sent++
	}
	if sent == 0 {
		if nonce != "" {
			s.chunks.forget(nonce)
		}
		return Reply{}, reject(CodeNotConnected, "the shard is not connected; retry shortly (%v)", firstErr)
	}
	reply := Reply{Status: StatusOK, Nonce: nonce, Queues: []string{}, Partitions: []int{},
		MissingIntents: []string{}, BlockedIntents: []string{}}
	if sent < len(shards) {
		reply.Message = "sent on " + strconv.Itoa(sent) + " of " + strconv.Itoa(len(shards)) + " shards"
	}
	return reply, nil
}
