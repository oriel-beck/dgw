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

// Cluster is the coordination state of cluster mode, kept in PostgreSQL
// only (*Postgres implements it). Times come from the database's clock,
// so processes on hosts with skewed clocks agree.
type Cluster interface {
	// AcquireLease takes or renews lease name for holder, valid for ttl.
	// It succeeds when the lease is free, expired or already holder's. A
	// new holder gets a new epoch from the NextEpoch sequence; a renewal
	// keeps it. info is stored with the lease (an address, say).
	AcquireLease(ctx context.Context, name, holder string, ttl time.Duration, info []byte) (Lease, bool, error)
	// ReleaseLease ends holder's lease at once, so another process may
	// take it without waiting for it to expire.
	ReleaseLease(ctx context.Context, name, holder string) error
	// Leases returns the leases whose names start with prefix, with
	// Valid set for those not expired.
	Leases(ctx context.Context, prefix string) ([]Lease, error)

	// SaveWorker records that worker id is alive and can hold capacity
	// shards; DeleteWorker removes it (a clean shutdown).
	SaveWorker(ctx context.Context, id string, capacity int, info []byte) error
	DeleteWorker(ctx context.Context, id string) error
	// Workers returns every recorded worker with the time since it last
	// called SaveWorker.
	Workers(ctx context.Context) ([]Worker, error)

	// SaveAssignments replaces the application's shard assignments: shard
	// -> worker ID. While the shard count doubles, shards of both counts
	// are assigned.
	SaveAssignments(ctx context.Context, app uint64, owners map[ShardKey]string) error
	// DeleteAssignments removes every assignment of the application.
	DeleteAssignments(ctx context.Context, app uint64) error
	// Assignments returns every assignment.
	Assignments(ctx context.Context) ([]Assignment, error)
}

// Lease is a time-limited right: to be the active control or rest
// process, or to run a shard.
type Lease struct {
	Name, Holder string
	Epoch        int64
	// Left is how long the lease had left when it was read.
	Left  time.Duration
	Valid bool
	Info  []byte
}

// Worker is a gateway process.
type Worker struct {
	ID       string
	Capacity int
	Info     []byte
	// Age is the time since the worker last reported.
	Age time.Duration
}

// ShardKey names one shard of a shard count.
type ShardKey struct{ Shard, Count int }

// Assignment says which worker runs a shard.
type Assignment struct {
	App          uint64
	Count, Shard int
	Worker       string
}
