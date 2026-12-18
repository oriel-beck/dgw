package main

import (
	"context"
	"fmt"
	"os"
	"strings"

	"github.com/oriel-beck/dgw/internal/config"
	"github.com/oriel-beck/dgw/internal/store"
)

// openState opens dgw's state: PostgreSQL when DATABASE_URL is set,
// otherwise the SQLite file. mustExist refuses a missing SQLite file (the
// commands that only read state). where names it for messages, without
// a password.
func openState(ctx context.Context, databaseURL, sqlitePath string, mustExist bool) (st store.Store, where string, err error) {
	if databaseURL != "" {
		where = config.RedactURL(databaseURL)
		pg, err := store.OpenPostgres(ctx, databaseURL)
		if err != nil {
			return nil, where, err
		}
		return pg, where, nil
	}
	if sqlitePath == "" {
		sqlitePath = "dgw.db"
	}
	if mustExist {
		if _, err := os.Stat(sqlitePath); err != nil {
			return nil, sqlitePath, fmt.Errorf("no state file (set SQLITE_PATH, or DATABASE_URL in a cluster): %w", err)
		}
	}
	sq, err := store.OpenSQLite(sqlitePath)
	if err != nil {
		return nil, sqlitePath, err
	}
	return sq, sqlitePath, nil
}

// stateFromEnv opens the state the running dgw uses, from DATABASE_URL or
// SQLITE_PATH, for the commands that need no other settings.
func stateFromEnv(ctx context.Context) (store.Store, string, error) {
	return openState(ctx, strings.TrimSpace(os.Getenv("DATABASE_URL")), strings.TrimSpace(os.Getenv("SQLITE_PATH")), true)
}
