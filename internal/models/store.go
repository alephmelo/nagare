package models

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/mattn/go-sqlite3"
)

// nagareDriverName is the name under which our custom SQLite driver is
// registered.  It sets PRAGMA busy_timeout on every new connection so that
// concurrent writers wait instead of returning SQLITE_BUSY immediately.
const nagareDriverName = "sqlite3_nagare"

var registerDriverOnce sync.Once

// registerDriver registers a custom sqlite3 driver that applies our desired
// PRAGMAs to every connection.  Called lazily on first NewStore invocation.
func registerDriver() {
	registerDriverOnce.Do(func() {
		sql.Register(nagareDriverName, &sqlite3.SQLiteDriver{
			ConnectHook: func(conn *sqlite3.SQLiteConn) error {
				for _, setting := range []string{"busy_timeout=5000", "foreign_keys=ON", "synchronous=NORMAL"} {
					if _, err := conn.Exec("PRAGMA "+setting, nil); err != nil {
						return fmt.Errorf("set SQLite %s: %w", setting, err)
					}
				}
				return nil
			},
		})
	})
}

// Store handles all database operations for the scheduler
type Store struct {
	db *sql.DB
}

// NewStore initializes an SQLite database and creates necessary tables
func NewStore(dbPath string) (*Store, error) {
	registerDriver()

	db, err := sql.Open(nagareDriverName, dbPath)
	if err != nil {
		return nil, err
	}

	// Non-shared memory databases must reuse their original connection.
	if dbPath == ":memory:" || (strings.Contains(dbPath, "mode=memory") && !strings.Contains(dbPath, "cache=shared")) {
		db.SetMaxOpenConns(1)
	} else {
		db.SetMaxOpenConns(16)
	}

	// Enable WAL journal mode so concurrent writers serialise gracefully.
	// WAL is a database-level property that persists on disk; setting it once
	// is enough (unlike busy_timeout which is per-connection, handled in the
	// ConnectHook above).
	if _, err := db.Exec(`PRAGMA journal_mode=WAL`); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("set WAL mode: %w", err)
	}

	store := &Store{db: db}

	if err := store.InitSchema(); err != nil {
		_ = db.Close()
		return nil, err
	}

	return store, nil
}

// Close closes the database connection
func (s *Store) Close() error {
	return s.db.Close()
}

type contextExecer interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

type immediateConn interface {
	ExecContext(context.Context, string, ...any) (sql.Result, error)
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s *Store) beginImmediate() (*sql.Conn, func(*error), error) {
	conn, err := s.db.Conn(context.Background())
	if err != nil {
		return nil, nil, err
	}
	if _, err = conn.ExecContext(context.Background(), `BEGIN IMMEDIATE`); err != nil {
		_ = conn.Close()
		return nil, nil, err
	}
	finish := func(operationErr *error) {
		panicValue := recover()
		defer conn.Close()
		if panicValue == nil && *operationErr == nil {
			_, *operationErr = conn.ExecContext(context.Background(), `COMMIT`)
			if *operationErr == nil {
				return
			}
		}
		if _, rollbackErr := conn.ExecContext(context.Background(), `ROLLBACK`); rollbackErr != nil {
			*operationErr = errors.Join(*operationErr, rollbackErr)
			// A connection whose rollback failed cannot safely be reused.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
		if panicValue != nil {
			panic(panicValue)
		}
	}
	return conn, finish, nil
}

func utcTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	value := t.UTC()
	return &value
}
