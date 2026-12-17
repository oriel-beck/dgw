package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

// A file from an older dgw is migrated and keeps its sessions.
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
	if err := s.SaveService(ctx, "svc", []byte("{}")); err != nil {
		t.Fatal(err)
	}
}
