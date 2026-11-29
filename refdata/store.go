package refdata

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"

	"github.com/alpacahq/marketstore/v4/utils/log"
)

// Store is an open connection to the reference data.
type Store struct {
	pool    *pgxpool.Pool
	replica bool

	universe  universeState
	refreshMu sync.Mutex // one Refresh at a time
}

// connectTimeout bounds the first connection and the migration at startup.
const connectTimeout = 2 * time.Minute

// Open connects to the reference data at dsn.
//
// On the master (replica false) it applies pending migrations first, and any
// failure is returned: a master without its reference data would ingest the
// wrong universe. A replica never migrates. When the database's schema is
// older than this binary's, it logs an error naming both versions and goes on
// with what is there.
func Open(ctx context.Context, dsn string, replica bool) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse sql.dsn: %w", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect to the reference data: %w", err)
	}
	s := &Store{pool: pool, replica: replica}

	startCtx, cancel := context.WithTimeout(ctx, connectTimeout)
	defer cancel()
	if err := pool.Ping(startCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("connect to the reference data: %w", err)
	}

	db := s.sqlDB()
	defer db.Close()
	if replica {
		if err := CheckVersion(startCtx, db); err != nil {
			log.Error("[refdata] %v", err)
		}
		log.Info("[refdata] connected as a reader")
		return s, nil
	}
	applied, err := Migrate(startCtx, db)
	if err != nil {
		pool.Close()
		return nil, err
	}
	if len(applied) > 0 {
		log.Info("[refdata] applied migrations %v to schema %s", applied, Schema)
	} else {
		log.Info("[refdata] schema %s is up to date", Schema)
	}
	return s, nil
}

// Close closes the connections.
func (s *Store) Close() { s.pool.Close() }

// Pool is the connection pool, for the reference-data sync.
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// IsReplica reports whether s was opened by a replica, which only reads.
func (s *Store) IsReplica() bool { return s.replica }

// sqlDB is a database/sql view of the pool, for goose. Closing it does not
// close the pool.
func (s *Store) sqlDB() *sql.DB { return stdlib.OpenDBFromPool(s.pool) }

// CheckVersion returns an error when the database's market schema is older
// than this binary's. Tools that only read and record coverage call it after
// opening as a reader, and refuse to run on an older schema.
func (s *Store) CheckVersion(ctx context.Context) error {
	db := s.sqlDB()
	defer db.Close()
	return CheckVersion(ctx, db)
}

// CheckVersion returns an error when db's market schema is older than the
// newest migration this binary carries. It only reads.
func CheckVersion(ctx context.Context, db *sql.DB) error {
	want := latestVersion()
	var have sql.NullInt64
	err := db.QueryRowContext(ctx,
		"SELECT max(version_id) FROM "+versionTable+" WHERE is_applied").Scan(&have)
	if err != nil {
		return fmt.Errorf("read the version of schema %s (has the master migrated it?): %w", Schema, err)
	}
	if have.Int64 < want {
		return fmt.Errorf("schema %s is at version %d, older than this binary's %d: upgrade the master first",
			Schema, have.Int64, want)
	}
	return nil
}

func latestVersion() int64 {
	var latest int64 = 1 // 00001_adopt, the Go migration
	versions, err := versionsIn(Migrations())
	if err != nil {
		panic(err) // the migrations are embedded at build time
	}
	for _, v := range versions {
		if v > latest {
			latest = v
		}
	}
	return latest
}

var defaultStore atomic.Pointer[Store]

// Default returns the process-wide store that startup opened, or nil when
// reference data is disabled (no sql: section). Plugins use it: a plugin
// shares the host's package state, so this is the host's instance.
func Default() *Store { return defaultStore.Load() }

// SetDefault makes s the process-wide store. Startup calls it before any
// plugin starts.
func SetDefault(s *Store) { defaultStore.Store(s) }
