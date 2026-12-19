package testutil

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"

	"github.com/oriel-beck/dgw/internal/store"
)

// PostgresImage is the PostgreSQL image used by the tests.
const PostgresImage = "postgres:18-alpine"

var pg struct {
	once sync.Once
	url  string
	c    *postgres.PostgresContainer
	err  error
	n    atomic.Int64
}

// PostgresURL returns the URL of a PostgreSQL container shared by the
// package's tests, starting it on first use. It skips the test with -short.
// StopServices removes it.
func PostgresURL(t testing.TB) string {
	t.Helper()
	if testing.Short() {
		t.Skip("needs PostgreSQL (Docker); skipped with -short")
	}
	pg.once.Do(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		c, err := postgres.Run(ctx, PostgresImage, postgres.WithDatabase("dgw"), postgres.WithUsername("dgw"),
			postgres.WithPassword("dgw"), postgres.BasicWaitStrategies(),
			testcontainers.WithCmdArgs("-c", "max_connections=300"))
		if err != nil {
			pg.err = fmt.Errorf("start PostgreSQL: %w", err)
			return
		}
		pg.c = c
		pg.url, pg.err = c.ConnectionString(ctx, "sslmode=disable")
	})
	if pg.err != nil {
		t.Fatal(pg.err)
	}
	return pg.url
}

// StopServices removes the containers started on first use.
func StopServices() {
	if pg.c != nil {
		_ = testcontainers.TerminateContainer(pg.c)
	}
	if rd.c != nil {
		_ = testcontainers.TerminateContainer(rd.c)
	}
}

// StoreDB is one empty database of either kind. Open returns a new handle
// to it each time, so a test can close and reopen its state as a restart
// would.
type StoreDB struct {
	Kind string // "sqlite" or "postgres"
	path string // SQLite file
	url  string // PostgreSQL URL with the database's search_path
}

// Path is the SQLite database's file.
func (d StoreDB) Path() string { return d.path }

// URL is the PostgreSQL database's URL.
func (d StoreDB) URL() string { return d.url }

// Open opens a handle, closed when the test ends.
func (d StoreDB) Open(t testing.TB) store.Store {
	t.Helper()
	var st store.Store
	var err error
	if d.Kind == "postgres" {
		st, err = store.OpenPostgres(context.Background(), d.url)
	} else {
		st, err = store.OpenSQLite(d.path)
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

// NewSQLiteDB returns an empty SQLite database in the test's directory.
func NewSQLiteDB(t testing.TB) StoreDB {
	return StoreDB{Kind: "sqlite", path: filepath.Join(t.TempDir(), "dgw.db")}
}

// NewPostgresDB returns an empty PostgreSQL schema in the shared container.
func NewPostgresDB(t testing.TB) StoreDB {
	t.Helper()
	base := PostgresURL(t)
	schema := fmt.Sprintf("t%d", pg.n.Add(1))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	return StoreDB{Kind: "postgres", url: u.String()}
}

// NewStoreDB returns an empty database of the package's default kind:
// SQLite, or PostgreSQL when DGW_TEST_STORE=postgres.
func NewStoreDB(t testing.TB) StoreDB {
	if strings.EqualFold(os.Getenv("DGW_TEST_STORE"), "postgres") {
		return NewPostgresDB(t)
	}
	return NewSQLiteDB(t)
}

// EachStore runs f as a subtest with an empty database of each kind.
func EachStore(t *testing.T, f func(t *testing.T, db StoreDB)) {
	t.Run("sqlite", func(t *testing.T) { f(t, NewSQLiteDB(t)) })
	t.Run("postgres", func(t *testing.T) { f(t, NewPostgresDB(t)) })
}
