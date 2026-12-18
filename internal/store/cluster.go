package store

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// nowMS is the database's clock in milliseconds.
const nowMS = `(extract(epoch FROM clock_timestamp()) * 1000)::bigint`

var _ Cluster = (*Postgres)(nil)

// ShardLease is the name of the lease to run shard id of count.
func ShardLease(app uint64, count, id int) string {
	return ShardLeasePrefix(app) + strconv.Itoa(count) + ":" + strconv.Itoa(id)
}

// ShardLeasePrefix starts the names of every shard lease of app.
func ShardLeasePrefix(app uint64) string { return "shard:" + strconv.FormatUint(app, 10) + ":" }

// AcquireLease implements Cluster.
func (s *Postgres) AcquireLease(ctx context.Context, name, holder string, ttl time.Duration, info []byte) (Lease, bool, error) {
	if info == nil {
		info = []byte{}
	}
	var l Lease
	var left int64
	err := s.pool.QueryRow(ctx, `INSERT INTO leases (name, holder, epoch, expires_ms, info)
		VALUES ($1, $2, nextval('dgw_epoch'), `+nowMS+` + $3, $4)
		ON CONFLICT (name) DO UPDATE SET
			holder = excluded.holder,
			epoch = CASE WHEN leases.holder = excluded.holder THEN leases.epoch ELSE excluded.epoch END,
			expires_ms = excluded.expires_ms, info = excluded.info
		WHERE leases.holder = excluded.holder OR leases.expires_ms <= `+nowMS+`
		RETURNING epoch, expires_ms - `+nowMS,
		name, holder, ttl.Milliseconds(), info).Scan(&l.Epoch, &left)
	if err == pgx.ErrNoRows {
		return Lease{}, false, nil
	}
	if err != nil {
		return Lease{}, false, fmt.Errorf("postgres: lease %s: %w", name, err)
	}
	l.Name, l.Holder, l.Left, l.Valid, l.Info = name, holder, time.Duration(left)*time.Millisecond, true, info
	return l, true, nil
}

// ReleaseLease implements Cluster.
func (s *Postgres) ReleaseLease(ctx context.Context, name, holder string) error {
	if _, err := s.pool.Exec(ctx, `DELETE FROM leases WHERE name = $1 AND holder = $2`, name, holder); err != nil {
		return fmt.Errorf("postgres: release lease %s: %w", name, err)
	}
	return nil
}

// Leases implements Cluster.
func (s *Postgres) Leases(ctx context.Context, prefix string) ([]Lease, error) {
	rows, err := s.pool.Query(ctx, `SELECT name, holder, epoch, expires_ms - `+nowMS+`, info FROM leases
		WHERE starts_with(name, $1) ORDER BY name`, prefix)
	if err != nil {
		return nil, fmt.Errorf("postgres: leases: %w", err)
	}
	var out []Lease
	for rows.Next() {
		var l Lease
		var left int64
		if err := rows.Scan(&l.Name, &l.Holder, &l.Epoch, &left, &l.Info); err != nil {
			return nil, fmt.Errorf("postgres: leases: %w", err)
		}
		l.Left, l.Valid = time.Duration(left)*time.Millisecond, left > 0
		out = append(out, l)
	}
	return out, rows.Err()
}

// SaveWorker implements Cluster.
func (s *Postgres) SaveWorker(ctx context.Context, id string, capacity int, info []byte) error {
	if info == nil {
		info = []byte{}
	}
	_, err := s.pool.Exec(ctx, `INSERT INTO workers (id, capacity, info, seen_ms) VALUES ($1, $2, $3, `+nowMS+`)
		ON CONFLICT (id) DO UPDATE SET capacity = excluded.capacity, info = excluded.info, seen_ms = excluded.seen_ms`,
		id, capacity, info)
	if err != nil {
		return fmt.Errorf("postgres: save worker: %w", err)
	}
	return nil
}

// DeleteWorker implements Cluster.
func (s *Postgres) DeleteWorker(ctx context.Context, id string) error {
	if _, err := s.pool.Exec(ctx, `DELETE FROM workers WHERE id = $1`, id); err != nil {
		return fmt.Errorf("postgres: delete worker: %w", err)
	}
	return nil
}

// Workers implements Cluster.
func (s *Postgres) Workers(ctx context.Context) ([]Worker, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, capacity, info, `+nowMS+` - seen_ms FROM workers ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("postgres: workers: %w", err)
	}
	var out []Worker
	for rows.Next() {
		var w Worker
		var age int64
		if err := rows.Scan(&w.ID, &w.Capacity, &w.Info, &age); err != nil {
			return nil, fmt.Errorf("postgres: workers: %w", err)
		}
		w.Age = time.Duration(age) * time.Millisecond
		out = append(out, w)
	}
	return out, rows.Err()
}

// SaveAssignments implements Cluster.
func (s *Postgres) SaveAssignments(ctx context.Context, app uint64, count int, owners map[int]string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("postgres: save assignments: %w", err)
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `DELETE FROM shard_assignments WHERE app_id = $1`, int64(app)); err != nil {
		return fmt.Errorf("postgres: save assignments: %w", err)
	}
	var b pgx.Batch
	for shard, w := range owners {
		b.Queue(`INSERT INTO shard_assignments (app_id, shard_count, shard_id, worker) VALUES ($1, $2, $3, $4)`,
			int64(app), count, shard, w)
	}
	if err := tx.SendBatch(ctx, &b).Close(); err != nil {
		return fmt.Errorf("postgres: save assignments: %w", err)
	}
	return tx.Commit(ctx)
}

// DeleteAssignments implements Cluster.
func (s *Postgres) DeleteAssignments(ctx context.Context, app uint64) error {
	if _, err := s.pool.Exec(ctx, `DELETE FROM shard_assignments WHERE app_id = $1`, int64(app)); err != nil {
		return fmt.Errorf("postgres: delete assignments: %w", err)
	}
	return nil
}

// Assignments implements Cluster.
func (s *Postgres) Assignments(ctx context.Context) ([]Assignment, error) {
	rows, err := s.pool.Query(ctx, `SELECT app_id, shard_count, shard_id, worker FROM shard_assignments
		ORDER BY app_id, shard_count, shard_id`)
	if err != nil {
		return nil, fmt.Errorf("postgres: assignments: %w", err)
	}
	var out []Assignment
	for rows.Next() {
		var a Assignment
		var app int64
		if err := rows.Scan(&app, &a.Count, &a.Shard, &a.Worker); err != nil {
			return nil, fmt.Errorf("postgres: assignments: %w", err)
		}
		a.App = uint64(app)
		out = append(out, a)
	}
	return out, rows.Err()
}

// Pool is the connection pool (tests and tools).
func (s *Postgres) Pool() *pgxpool.Pool { return s.pool }
