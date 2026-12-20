package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
)

// A file from an older dgw is migrated; its rows stay under application 0.
func TestSQLiteMigratesOldFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.db")
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{migrations[0], "PRAGMA user_version = 1",
		`INSERT INTO shard_sessions VALUES (0, 1, 'sess', 'wss://r', 7, 513, 1, 0)`} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	db.Close()

	s, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()
	if got, err := s.LoadShards(ctx); err != nil || len(got) != 1 || got[0].SessionID != "sess" {
		t.Fatalf("shards: %+v %v", got, err)
	}
	if got, _ := s.App(5).LoadShards(ctx); len(got) != 0 {
		t.Fatalf("application 5 sees the old rows: %+v", got)
	}
	if err := s.SaveService(ctx, "svc", []byte("{}")); err != nil {
		t.Fatal(err)
	}
}

// A file from just before application IDs keeps every table's rows under
// application 0.
func TestSQLiteMigratesToApplications(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v5.db")
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	qs := append([]string{}, migrations[:5]...)
	qs = append(qs, "PRAGMA user_version = 5",
		`INSERT INTO shard_sessions VALUES (0, 1, 'sess', 'wss://r', 7, 513, 1, 0)`,
		`INSERT INTO services VALUES ('svc', x'7b7d', 0)`,
		`INSERT INTO kv VALUES ('k', x'31', 0)`,
		`INSERT INTO cache_objects (kind, id, guild_id, epoch, seq, data, writer) VALUES ('guild', 9, 9, 1, 2, x'7b7d', 3)`)
	for _, q := range qs {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(q, err)
		}
	}
	db.Close()

	s, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	ctx := context.Background()
	sh, _ := s.LoadShards(ctx)
	sv, _ := s.LoadServices(ctx)
	_, ok, _ := s.LoadValue(ctx, "k")
	c, _ := s.LoadCache(ctx)
	if len(sh) != 1 || len(sv) != 1 || !ok || len(c) != 1 || c[0].Writer != 3 || c[0].Seq != 2 {
		t.Fatalf("after the migration: %+v %+v %v %+v", sh, sv, ok, c)
	}
	if apps, _ := s.Apps(ctx); len(apps) != 0 {
		t.Fatalf("apps %v", apps)
	}
}

func TestSQLiteRefusesDowngrade(t *testing.T) {
	path := filepath.Join(t.TempDir(), "future.db")
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("PRAGMA user_version = 999"); err != nil {
		t.Fatal(err)
	}
	db.Close()

	_, err = OpenSQLite(path)
	if err == nil || !strings.Contains(err.Error(), "downgrade not supported") {
		t.Fatalf("OpenSQLite on future schema: got %v, want downgrade error", err)
	}
}
