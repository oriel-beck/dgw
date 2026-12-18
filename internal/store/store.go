// Package store holds dgw's saved state behind one interface. Standalone
// mode uses SQLite; cluster mode will use PostgreSQL.
package store

import (
	"context"
	"time"
)

// ShardState is what a shard needs to resume after a restart.
type ShardState struct {
	ShardID    int
	ShardCount int
	SessionID  string
	ResumeURL  string
	// Seq is the confirmed sequence: every event up to it is confirmed by
	// RabbitMQ or deliberately skipped.
	Seq int64
	// Intents the session logged in with. A resume cannot change them.
	Intents uint64
	// Epoch of the session's positions (x-dgw-pos).
	Epoch     int64
	UpdatedAt time.Time
}

// Service is a registered service. Data is owned by the control package
// (JSON); the store only keeps it.
type Service struct {
	Name      string
	Data      []byte
	UpdatedAt time.Time
}

// CacheRow is one object of the guild cache: a guild, channel, role or
// active thread, with the writer epoch of the process that wrote it and the
// position (epoch, seq) of the event that last changed it.
type CacheRow struct {
	Kind    string // CacheGuild, CacheChannel, CacheRole, CacheThread or CacheStatus
	GuildID uint64
	ID      uint64
	// Writer is the writer epoch (from NextEpoch) of the process that
	// wrote the row. A write or delete never replaces a row of a higher
	// writer epoch: a process that lost its shards cannot undo the
	// newer owner's writes.
	Writer int64
	Epoch  int64
	Seq    int64
	// Data is the object's JSON. Nil deletes the row; a deleted guild
	// deletes every row of the guild.
	Data []byte
}

// Cache row kinds.
const (
	CacheGuild   = "guild"
	CacheChannel = "channel"
	CacheRole    = "role"
	CacheThread  = "thread"
	// CacheStatus is {"unavailable":true} while the guild is in an outage
	// (ID = the guild ID); there is no row otherwise.
	CacheStatus = "status"
)

// Store is the saved state.
type Store interface {
	// LoadShards returns every saved shard session.
	LoadShards(ctx context.Context) ([]ShardState, error)
	// SaveShards writes the states in one batch, replacing saved ones with
	// the same shard ID and count.
	SaveShards(ctx context.Context, states []ShardState) error
	// DeleteShard forgets a shard's session.
	DeleteShard(ctx context.Context, shardID, shardCount int) error
	// NextEpoch returns a number higher than every earlier result, from one
	// sequence shared by every process using the store.
	NextEpoch(ctx context.Context) (int64, error)
	// LoadServices returns every saved service, ordered by name.
	LoadServices(ctx context.Context) ([]Service, error)
	// SaveService writes a service, replacing one with the same name.
	SaveService(ctx context.Context, name string, data []byte) error
	// DeleteService forgets a service.
	DeleteService(ctx context.Context, name string) error
	// LoadValue returns a small saved value (approvals, the login budget).
	// ok is false if it was never saved.
	LoadValue(ctx context.Context, key string) (data []byte, ok bool, err error)
	// SaveValue writes a small value.
	SaveValue(ctx context.Context, key string, data []byte) error
	// LoadCache returns every saved guild cache row.
	LoadCache(ctx context.Context) ([]CacheRow, error)
	// SaveCache writes the rows in one batch, in order (see CacheRow.Data
	// and CacheRow.Writer).
	SaveCache(ctx context.Context, rows []CacheRow) error
	// App returns the store of one application (bot): shard sessions,
	// services, values and cache rows are kept apart per application.
	// NextEpoch is shared. Closing it does nothing.
	App(appID uint64) Store
	// Apps lists the applications with saved state.
	Apps(ctx context.Context) ([]uint64, error)
	// DeleteApp deletes everything saved for an application, in one
	// transaction.
	DeleteApp(ctx context.Context, appID uint64) error

	Close() error
}
