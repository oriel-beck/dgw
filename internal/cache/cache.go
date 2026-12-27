// Package cache keeps the state of the bot's guilds: the guilds
// themselves, their channels, roles and active threads, each with the
// position of the event that last changed it. Instances that join late
// fetch it over HTTP. It must survive a restart that resumes the sessions,
// since Discord sends no GUILD_CREATE burst after a resume.
package cache

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// Pos is an event's position: the session's epoch and the event's
// sequence (the x-dgw-pos header).
type Pos struct{ Epoch, Seq int64 }

// Less reports whether p is before q.
func (p Pos) Less(q Pos) bool {
	return p.Epoch < q.Epoch || p.Epoch == q.Epoch && p.Seq < q.Seq
}

// String formats p like the x-dgw-pos header.
func (p Pos) String() string {
	return strconv.FormatInt(p.Epoch, 10) + "-" + strconv.FormatInt(p.Seq, 10)
}

// MarshalJSON writes p as its string.
func (p Pos) MarshalJSON() ([]byte, error) { return json.Marshal(p.String()) }

// ParsePos reads "epoch-seq".
func ParsePos(s string) (Pos, error) {
	e, q, ok := strings.Cut(s, "-")
	epoch, err1 := strconv.ParseInt(e, 10, 64)
	seq, err2 := strconv.ParseInt(q, 10, 64)
	if !ok || err1 != nil || err2 != nil {
		return Pos{}, fmt.Errorf("position %q: want epoch-seq", s)
	}
	return Pos{epoch, seq}, nil
}

// UnmarshalJSON reads p from its string.
func (p *Pos) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := ParsePos(s)
	*p = v
	return err
}

// Cache is the guild state, behind one interface so the backend can
// change: Memory (memory plus a snapshot in the store) for standalone mode,
// a shared Redis/Valkey backend for cluster mode.
//
// Writes come from the shards, in publish order, and are saved in batches
// by Flush. Every saved object carries the writer epoch of the process
// that wrote it and the position of the event that last changed it, so a
// shared backend can refuse writes from a writer that lost its shards (a
// lower writer epoch) and clients can merge by position.
type Cache interface {
	// Load reads the saved state. Call it before the first Apply.
	Load(ctx context.Context) error
	// Ready records the bot user and application from shard shardID's
	// READY and forgets that shard's guilds READY does not list.
	Ready(shardID, count int, data json.RawMessage)
	// Apply applies an event at its position.
	Apply(name string, data json.RawMessage, pos Pos)
	// SetVoices records who is in voice from a GUILD_CREATE of a session
	// with GUILD_VOICE_STATES; DropVoices forgets it for a shard.
	SetVoices(data json.RawMessage, pos Pos)
	DropVoices(shardID, count int)
	// Flush saves every change applied so far, in one batch. After it
	// returns nil, a restart that resumes after those events finds them.
	Flush(ctx context.Context) error

	// Enabled is false with CACHE=off: only Self is kept.
	Enabled() bool
	// Guild returns one guild.
	Guild(ctx context.Context, id uint64) (Guild, bool, error)
	// GuildIDs returns the IDs of the cached guilds keep accepts (nil: all).
	GuildIDs(ctx context.Context, keep func(id uint64) bool) ([]uint64, error)
	// Self returns {"user", "application"} from the last READY, or nil.
	Self(ctx context.Context) (json.RawMessage, error)
}

// Entry is a cached object with the position of its last change.
type Entry struct {
	Pos  Pos             `json:"pos"`
	Data json.RawMessage `json:"data"`
}

// Guild is one guild as served over HTTP.
type Guild struct {
	ID          string `json:"id"`
	Unavailable bool   `json:"unavailable,omitempty"`
	// AsOf is the position of the last event applied to the guild: an
	// object missing here whose position is at most AsOf is gone.
	AsOf     Pos     `json:"asOf"`
	Guild    Entry   `json:"guild"`
	Channels []Entry `json:"channels"`
	Roles    []Entry `json:"roles"`
	Threads  []Entry `json:"threads"`
	// VoiceStates is who is in voice, or nil if that isn't known (see
	// Memory.SetVoices). Redis never has it.
	VoiceStates *[]Entry `json:"voiceStates,omitempty"`
}
