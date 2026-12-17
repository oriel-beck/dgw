package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite" // database/sql driver "sqlite"
)

// SQLite is the standalone store: one file, one process.
type SQLite struct {
	db *sql.DB
}

// migrations[i] moves the schema from version i to i+1.
var migrations = []string{
	`CREATE TABLE shard_sessions (
		shard_id    INTEGER NOT NULL,
		shard_count INTEGER NOT NULL,
		session_id  TEXT    NOT NULL,
		resume_url  TEXT    NOT NULL,
		seq         INTEGER NOT NULL,
		intents     INTEGER NOT NULL,
		epoch       INTEGER NOT NULL,
		updated_at  INTEGER NOT NULL,
		PRIMARY KEY (shard_id, shard_count)
	);
	CREATE TABLE counters (
		name  TEXT PRIMARY KEY,
		value INTEGER NOT NULL
	);`,
	`CREATE TABLE services (
		name       TEXT PRIMARY KEY,
		data       BLOB    NOT NULL,
		updated_at INTEGER NOT NULL
	);`,
	`CREATE TABLE kv (
		key        TEXT PRIMARY KEY,
		data       BLOB    NOT NULL,
		updated_at INTEGER NOT NULL
	);`,
	`CREATE TABLE cache_objects (
		kind     TEXT    NOT NULL,
		id       INTEGER NOT NULL,
		guild_id INTEGER NOT NULL,
		epoch    INTEGER NOT NULL,
		seq      INTEGER NOT NULL,
		data     BLOB    NOT NULL,
		PRIMARY KEY (kind, id)
	);
	CREATE INDEX cache_objects_guild ON cache_objects (guild_id);`,
	`ALTER TABLE cache_objects ADD COLUMN writer INTEGER NOT NULL DEFAULT 0;`,
}

// OpenSQLite opens (and creates) the database file at path.
func OpenSQLite(path string) (*SQLite, error) {
	if dir := filepath.Dir(path); dir != "." {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("sqlite: %w", err)
		}
	}
	// WAL with synchronous=NORMAL survives a process crash (kill -9); a
	// power cut may lose the last fraction of a second, which only means
	// a slightly older resume point.
	dsn := "file:" + path + "?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("sqlite: %w", err)
	}
	// One writer at a time; SQLite serialises writes anyway.
	db.SetMaxOpenConns(1)
	s := &SQLite{db: db}
	if err := s.migrate(context.Background()); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *SQLite) migrate(ctx context.Context) error {
	var version int
	if err := s.db.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return fmt.Errorf("sqlite: read schema version: %w", err)
	}
	if version > len(migrations) {
		return fmt.Errorf("sqlite: the state file has schema version %d; this dgw knows up to %d (downgrade not supported)", version, len(migrations))
	}
	for v := version; v < len(migrations); v++ {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, migrations[v]); err != nil {
			tx.Rollback()
			return fmt.Errorf("sqlite: migration %d: %w", v+1, err)
		}
		if _, err := tx.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", v+1)); err != nil {
			tx.Rollback()
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	return nil
}

// LoadShards implements Store.
func (s *SQLite) LoadShards(ctx context.Context) ([]ShardState, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT shard_id, shard_count, session_id, resume_url, seq, intents, epoch, updated_at
		FROM shard_sessions ORDER BY shard_count, shard_id`)
	if err != nil {
		return nil, fmt.Errorf("sqlite: load shards: %w", err)
	}
	defer rows.Close()
	var out []ShardState
	for rows.Next() {
		var st ShardState
		var intents, updated int64
		if err := rows.Scan(&st.ShardID, &st.ShardCount, &st.SessionID, &st.ResumeURL, &st.Seq, &intents, &st.Epoch, &updated); err != nil {
			return nil, err
		}
		st.Intents = uint64(intents)
		st.UpdatedAt = time.UnixMilli(updated)
		out = append(out, st)
	}
	return out, rows.Err()
}

// SaveShards implements Store.
func (s *SQLite) SaveShards(ctx context.Context, states []ShardState) error {
	if len(states) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sqlite: save shards: %w", err)
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO shard_sessions
		(shard_id, shard_count, session_id, resume_url, seq, intents, epoch, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (shard_id, shard_count) DO UPDATE SET
			session_id = excluded.session_id, resume_url = excluded.resume_url, seq = excluded.seq,
			intents = excluded.intents, epoch = excluded.epoch, updated_at = excluded.updated_at`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	now := time.Now().UnixMilli()
	for _, st := range states {
		if _, err := stmt.ExecContext(ctx, st.ShardID, st.ShardCount, st.SessionID, st.ResumeURL, st.Seq,
			int64(st.Intents), st.Epoch, now); err != nil {
			return fmt.Errorf("sqlite: save shard %d: %w", st.ShardID, err)
		}
	}
	return tx.Commit()
}

// DeleteShard implements Store.
func (s *SQLite) DeleteShard(ctx context.Context, shardID, shardCount int) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM shard_sessions WHERE shard_id = ? AND shard_count = ?`, shardID, shardCount)
	return err
}

// NextEpoch implements Store. A new file starts at the current time in
// milliseconds, so epochs stay above those of a deleted earlier file.
func (s *SQLite) NextEpoch(ctx context.Context) (int64, error) {
	var v int64
	err := s.db.QueryRowContext(ctx, `INSERT INTO counters (name, value) VALUES ('epoch', ?)
		ON CONFLICT (name) DO UPDATE SET value = value + 1
		RETURNING value`, time.Now().UnixMilli()).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, errors.New("sqlite: epoch counter missing")
	}
	return v, err
}

// LoadServices implements Store.
func (s *SQLite) LoadServices(ctx context.Context) ([]Service, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT name, data, updated_at FROM services ORDER BY name`)
	if err != nil {
		return nil, fmt.Errorf("sqlite: load services: %w", err)
	}
	defer rows.Close()
	var out []Service
	for rows.Next() {
		var sv Service
		var updated int64
		if err := rows.Scan(&sv.Name, &sv.Data, &updated); err != nil {
			return nil, err
		}
		sv.UpdatedAt = time.UnixMilli(updated)
		out = append(out, sv)
	}
	return out, rows.Err()
}

// SaveService implements Store.
func (s *SQLite) SaveService(ctx context.Context, name string, data []byte) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO services (name, data, updated_at) VALUES (?, ?, ?)
		ON CONFLICT (name) DO UPDATE SET data = excluded.data, updated_at = excluded.updated_at`,
		name, data, time.Now().UnixMilli())
	if err != nil {
		return fmt.Errorf("sqlite: save service %s: %w", name, err)
	}
	return nil
}

// DeleteService implements Store.
func (s *SQLite) DeleteService(ctx context.Context, name string) error {
	_, err := s.db.ExecContext(ctx, `DELETE FROM services WHERE name = ?`, name)
	return err
}

// LoadValue implements Store.
func (s *SQLite) LoadValue(ctx context.Context, key string) ([]byte, bool, error) {
	var data []byte
	err := s.db.QueryRowContext(ctx, `SELECT data FROM kv WHERE key = ?`, key).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("sqlite: load %s: %w", key, err)
	}
	return data, true, nil
}

// SaveValue implements Store.
func (s *SQLite) SaveValue(ctx context.Context, key string, data []byte) error {
	_, err := s.db.ExecContext(ctx, `INSERT INTO kv (key, data, updated_at) VALUES (?, ?, ?)
		ON CONFLICT (key) DO UPDATE SET data = excluded.data, updated_at = excluded.updated_at`,
		key, data, time.Now().UnixMilli())
	if err != nil {
		return fmt.Errorf("sqlite: save %s: %w", key, err)
	}
	return nil
}

// LoadCache implements Store.
func (s *SQLite) LoadCache(ctx context.Context) ([]CacheRow, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT kind, guild_id, id, writer, epoch, seq, data FROM cache_objects`)
	if err != nil {
		return nil, fmt.Errorf("sqlite: load cache: %w", err)
	}
	defer rows.Close()
	var out []CacheRow
	for rows.Next() {
		var r CacheRow
		var gid, id int64
		if err := rows.Scan(&r.Kind, &gid, &id, &r.Writer, &r.Epoch, &r.Seq, &r.Data); err != nil {
			return nil, err
		}
		r.GuildID, r.ID = uint64(gid), uint64(id)
		out = append(out, r)
	}
	return out, rows.Err()
}

// SaveCache implements Store.
func (s *SQLite) SaveCache(ctx context.Context, rows []CacheRow) error {
	if len(rows) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("sqlite: save cache: %w", err)
	}
	defer tx.Rollback()
	up, err := tx.PrepareContext(ctx, `INSERT INTO cache_objects (kind, id, guild_id, writer, epoch, seq, data)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT (kind, id) DO UPDATE SET
			guild_id = excluded.guild_id, writer = excluded.writer, epoch = excluded.epoch, seq = excluded.seq,
			data = excluded.data
		WHERE excluded.writer >= cache_objects.writer`)
	if err != nil {
		return err
	}
	defer up.Close()
	del, err := tx.PrepareContext(ctx, `DELETE FROM cache_objects WHERE kind = ? AND id = ? AND writer <= ?`)
	if err != nil {
		return err
	}
	defer del.Close()
	delGuild, err := tx.PrepareContext(ctx, `DELETE FROM cache_objects WHERE guild_id = ? AND writer <= ?`)
	if err != nil {
		return err
	}
	defer delGuild.Close()
	for _, r := range rows {
		switch {
		case r.Data != nil:
			_, err = up.ExecContext(ctx, r.Kind, int64(r.ID), int64(r.GuildID), r.Writer, r.Epoch, r.Seq, r.Data)
		case r.Kind == CacheGuild:
			_, err = delGuild.ExecContext(ctx, int64(r.ID), r.Writer)
		default:
			_, err = del.ExecContext(ctx, r.Kind, int64(r.ID), r.Writer)
		}
		if err != nil {
			return fmt.Errorf("sqlite: save cache %s %d: %w", r.Kind, r.ID, err)
		}
	}
	return tx.Commit()
}

// Close implements Store.
func (s *SQLite) Close() error { return s.db.Close() }
