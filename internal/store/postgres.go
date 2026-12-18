package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Postgres is the cluster store: one database shared by every dgw process.
// OpenPostgres returns the view of application 0; App returns other
// applications' views of the same database.
type Postgres struct {
	pool *pgxpool.Pool
	app  int64
	root bool // closes the pool
}

// pgMigrations[i] moves the schema from version i to i+1. The tables live
// in the first schema of the connection's search_path.
var pgMigrations = []string{
	`CREATE TABLE shard_sessions (
		app_id      BIGINT      NOT NULL,
		shard_id    INTEGER     NOT NULL,
		shard_count INTEGER     NOT NULL,
		session_id  TEXT        NOT NULL,
		resume_url  TEXT        NOT NULL,
		seq         BIGINT      NOT NULL,
		intents     BIGINT      NOT NULL,
		epoch       BIGINT      NOT NULL,
		updated_at  TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (app_id, shard_id, shard_count)
	);
	CREATE TABLE services (
		app_id     BIGINT      NOT NULL,
		name       TEXT        NOT NULL,
		data       BYTEA       NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (app_id, name)
	);
	CREATE TABLE kv (
		app_id     BIGINT      NOT NULL,
		key        TEXT        NOT NULL,
		data       BYTEA       NOT NULL,
		updated_at TIMESTAMPTZ NOT NULL,
		PRIMARY KEY (app_id, key)
	);
	CREATE TABLE cache_objects (
		app_id   BIGINT NOT NULL,
		kind     TEXT   NOT NULL,
		id       BIGINT NOT NULL,
		guild_id BIGINT NOT NULL,
		writer   BIGINT NOT NULL,
		epoch    BIGINT NOT NULL,
		seq      BIGINT NOT NULL,
		data     BYTEA  NOT NULL,
		PRIMARY KEY (app_id, kind, id)
	);
	CREATE INDEX cache_objects_guild ON cache_objects (app_id, guild_id);
	-- Epochs start at the current time in milliseconds, so they stay above
	-- those of an earlier (deleted) database or SQLite file.
	CREATE SEQUENCE dgw_epoch;
	SELECT setval('dgw_epoch', (extract(epoch FROM clock_timestamp()) * 1000)::bigint, false);`,
	// Cluster mode: leases (control, rest, shards), the gateway workers and
	// which worker runs which shard. Times are the database's clock in ms.
	`CREATE TABLE leases (
		name       TEXT   PRIMARY KEY,
		holder     TEXT   NOT NULL,
		epoch      BIGINT NOT NULL,
		expires_ms BIGINT NOT NULL,
		info       BYTEA  NOT NULL
	);
	CREATE TABLE workers (
		id       TEXT    PRIMARY KEY,
		capacity INTEGER NOT NULL,
		info     BYTEA   NOT NULL,
		seen_ms  BIGINT  NOT NULL
	);
	CREATE TABLE shard_assignments (
		app_id      BIGINT  NOT NULL,
		shard_count INTEGER NOT NULL,
		shard_id    INTEGER NOT NULL,
		worker      TEXT    NOT NULL,
		PRIMARY KEY (app_id, shard_count, shard_id)
	);`,
}

// OpenPostgres connects to the database at url (a postgres:// URL or a
// key=value connection string) and brings its schema up to date.
func OpenPostgres(ctx context.Context, url string) (*Postgres, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	s := &Postgres{pool: pool, root: true}
	if err := s.migrate(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return s, nil
}

// migrate runs the missing migrations in one transaction, holding an
// advisory lock so that processes starting together migrate once.
func (s *Postgres) migrate(ctx context.Context) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext(current_schema() || '.dgw_schema'))`); err != nil {
		return fmt.Errorf("postgres: lock schema: %w", err)
	}
	if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS dgw_schema (version INTEGER NOT NULL)`); err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	var version int
	err = tx.QueryRow(ctx, `SELECT version FROM dgw_schema`).Scan(&version)
	if errors.Is(err, pgx.ErrNoRows) {
		_, err = tx.Exec(ctx, `INSERT INTO dgw_schema (version) VALUES (0)`)
	}
	if err != nil {
		return fmt.Errorf("postgres: read schema version: %w", err)
	}
	if version > len(pgMigrations) {
		return fmt.Errorf("postgres: the database has schema version %d; this dgw knows up to %d (downgrade not supported)", version, len(pgMigrations))
	}
	for v := version; v < len(pgMigrations); v++ {
		if _, err := tx.Exec(ctx, pgMigrations[v]); err != nil {
			return fmt.Errorf("postgres: migration %d: %w", v+1, err)
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE dgw_schema SET version = $1`, len(pgMigrations)); err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	return tx.Commit(ctx)
}

// App implements Store.
func (s *Postgres) App(appID uint64) Store { return &Postgres{pool: s.pool, app: int64(appID)} }

// Apps implements Store.
func (s *Postgres) Apps(ctx context.Context) ([]uint64, error) {
	rows, err := s.pool.Query(ctx, `SELECT app_id FROM shard_sessions UNION SELECT app_id FROM services
		UNION SELECT app_id FROM kv UNION SELECT app_id FROM cache_objects ORDER BY 1`)
	if err != nil {
		return nil, fmt.Errorf("postgres: list applications: %w", err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return nil, fmt.Errorf("postgres: list applications: %w", err)
	}
	var out []uint64
	for _, id := range ids {
		if id != 0 {
			out = append(out, uint64(id))
		}
	}
	return out, nil
}

// DeleteApp implements Store.
func (s *Postgres) DeleteApp(ctx context.Context, appID uint64) error {
	var b pgx.Batch
	for _, table := range []string{"shard_sessions", "services", "kv", "cache_objects"} {
		b.Queue("DELETE FROM "+table+" WHERE app_id = $1", int64(appID))
	}
	b.Queue("DELETE FROM shard_assignments WHERE app_id = $1", int64(appID))
	b.Queue("DELETE FROM leases WHERE starts_with(name, $1)", ShardLeasePrefix(appID))
	if err := s.sendTx(ctx, &b); err != nil {
		return fmt.Errorf("postgres: delete application: %w", err)
	}
	return nil
}

// LoadShards implements Store.
func (s *Postgres) LoadShards(ctx context.Context) ([]ShardState, error) {
	rows, err := s.pool.Query(ctx, `SELECT shard_id, shard_count, session_id, resume_url, seq, intents, epoch, updated_at
		FROM shard_sessions WHERE app_id = $1 ORDER BY shard_count, shard_id`, s.app)
	if err != nil {
		return nil, fmt.Errorf("postgres: load shards: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (ShardState, error) {
		var st ShardState
		var intents int64
		err := r.Scan(&st.ShardID, &st.ShardCount, &st.SessionID, &st.ResumeURL, &st.Seq, &intents, &st.Epoch, &st.UpdatedAt)
		st.Intents = uint64(intents)
		return st, err
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: load shards: %w", err)
	}
	return out, nil
}

// SaveShards implements Store.
func (s *Postgres) SaveShards(ctx context.Context, states []ShardState) error {
	if len(states) == 0 {
		return nil
	}
	now := time.Now()
	var b pgx.Batch
	for _, st := range states {
		b.Queue(`INSERT INTO shard_sessions
			(app_id, shard_id, shard_count, session_id, resume_url, seq, intents, epoch, updated_at)
			VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
			ON CONFLICT (app_id, shard_id, shard_count) DO UPDATE SET
				session_id = excluded.session_id, resume_url = excluded.resume_url, seq = excluded.seq,
				intents = excluded.intents, epoch = excluded.epoch, updated_at = excluded.updated_at`,
			s.app, st.ShardID, st.ShardCount, st.SessionID, st.ResumeURL, st.Seq, int64(st.Intents), st.Epoch, now)
	}
	if err := s.sendTx(ctx, &b); err != nil {
		return fmt.Errorf("postgres: save shards: %w", err)
	}
	return nil
}

// sendTx runs a batch in one transaction.
func (s *Postgres) sendTx(ctx context.Context, b *pgx.Batch) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		return tx.SendBatch(ctx, b).Close()
	})
}

// DeleteShard implements Store.
func (s *Postgres) DeleteShard(ctx context.Context, shardID, shardCount int) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM shard_sessions WHERE app_id = $1 AND shard_id = $2 AND shard_count = $3`,
		s.app, shardID, shardCount)
	if err != nil {
		return fmt.Errorf("postgres: delete shard %d: %w", shardID, err)
	}
	return nil
}

// NextEpoch implements Store. The sequence is shared by every process and
// every application.
func (s *Postgres) NextEpoch(ctx context.Context) (int64, error) {
	var v int64
	if err := s.pool.QueryRow(ctx, `SELECT nextval('dgw_epoch')`).Scan(&v); err != nil {
		return 0, fmt.Errorf("postgres: next epoch: %w", err)
	}
	return v, nil
}

// LoadServices implements Store.
func (s *Postgres) LoadServices(ctx context.Context) ([]Service, error) {
	rows, err := s.pool.Query(ctx, `SELECT name, data, updated_at FROM services WHERE app_id = $1 ORDER BY name`, s.app)
	if err != nil {
		return nil, fmt.Errorf("postgres: load services: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Service, error) {
		var sv Service
		err := r.Scan(&sv.Name, &sv.Data, &sv.UpdatedAt)
		return sv, err
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: load services: %w", err)
	}
	return out, nil
}

// SaveService implements Store.
func (s *Postgres) SaveService(ctx context.Context, name string, data []byte) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO services (app_id, name, data, updated_at) VALUES ($1, $2, $3, $4)
		ON CONFLICT (app_id, name) DO UPDATE SET data = excluded.data, updated_at = excluded.updated_at`,
		s.app, name, data, time.Now())
	if err != nil {
		return fmt.Errorf("postgres: save service %s: %w", name, err)
	}
	return nil
}

// DeleteService implements Store.
func (s *Postgres) DeleteService(ctx context.Context, name string) error {
	if _, err := s.pool.Exec(ctx, `DELETE FROM services WHERE app_id = $1 AND name = $2`, s.app, name); err != nil {
		return fmt.Errorf("postgres: delete service %s: %w", name, err)
	}
	return nil
}

// LoadValue implements Store.
func (s *Postgres) LoadValue(ctx context.Context, key string) ([]byte, bool, error) {
	var data []byte
	err := s.pool.QueryRow(ctx, `SELECT data FROM kv WHERE app_id = $1 AND key = $2`, s.app, key).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("postgres: load %s: %w", key, err)
	}
	return data, true, nil
}

// SaveValue implements Store.
func (s *Postgres) SaveValue(ctx context.Context, key string, data []byte) error {
	_, err := s.pool.Exec(ctx, `INSERT INTO kv (app_id, key, data, updated_at) VALUES ($1, $2, $3, $4)
		ON CONFLICT (app_id, key) DO UPDATE SET data = excluded.data, updated_at = excluded.updated_at`,
		s.app, key, data, time.Now())
	if err != nil {
		return fmt.Errorf("postgres: save %s: %w", key, err)
	}
	return nil
}

// LoadCache implements Store.
func (s *Postgres) LoadCache(ctx context.Context) ([]CacheRow, error) {
	rows, err := s.pool.Query(ctx, `SELECT kind, guild_id, id, writer, epoch, seq, data FROM cache_objects WHERE app_id = $1`, s.app)
	if err != nil {
		return nil, fmt.Errorf("postgres: load cache: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (CacheRow, error) {
		var c CacheRow
		var gid, id int64
		err := r.Scan(&c.Kind, &gid, &id, &c.Writer, &c.Epoch, &c.Seq, &c.Data)
		c.GuildID, c.ID = uint64(gid), uint64(id)
		return c, err
	})
	if err != nil {
		return nil, fmt.Errorf("postgres: load cache: %w", err)
	}
	return out, nil
}

// SaveCache implements Store.
func (s *Postgres) SaveCache(ctx context.Context, rows []CacheRow) error {
	if len(rows) == 0 {
		return nil
	}
	var b pgx.Batch
	for _, r := range rows {
		switch {
		case r.Data != nil:
			b.Queue(`INSERT INTO cache_objects (app_id, kind, id, guild_id, writer, epoch, seq, data)
				VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
				ON CONFLICT (app_id, kind, id) DO UPDATE SET
					guild_id = excluded.guild_id, writer = excluded.writer, epoch = excluded.epoch,
					seq = excluded.seq, data = excluded.data
				WHERE excluded.writer >= cache_objects.writer`,
				s.app, r.Kind, int64(r.ID), int64(r.GuildID), r.Writer, r.Epoch, r.Seq, r.Data)
		case r.Kind == CacheGuild:
			b.Queue(`DELETE FROM cache_objects WHERE app_id = $1 AND guild_id = $2 AND writer <= $3`,
				s.app, int64(r.ID), r.Writer)
		default:
			b.Queue(`DELETE FROM cache_objects WHERE app_id = $1 AND kind = $2 AND id = $3 AND writer <= $4`,
				s.app, r.Kind, int64(r.ID), r.Writer)
		}
	}
	if err := s.sendTx(ctx, &b); err != nil {
		return fmt.Errorf("postgres: save cache: %w", err)
	}
	return nil
}

// Close implements Store. Closing an application's view does nothing; the
// pool closes with the view OpenPostgres returned.
func (s *Postgres) Close() error {
	if s.root {
		s.pool.Close()
	}
	return nil
}
