// Package refdata is marketstore's reference data in Postgres: the schema
// `market` (securities, listings, classifications, index memberships, vendor
// coverage), its migrations, and typed access to it.
//
// The master owns the schema and migrates it; replicas and tools only read it.
// See openspec/changes/refdata-postgres-schemas for the design.
package refdata

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/pressly/goose/v3"
	"github.com/pressly/goose/v3/lock"
)

// Schema is the Postgres schema that holds the reference data.
const Schema = "market"

// versionTable records the applied migrations, inside the schema it describes.
const versionTable = Schema + ".goose_db_version"

//go:embed migrations
var embedded embed.FS

// Migrations is the history of the market schema, in goose's SQL format.
func Migrations() fs.FS {
	sub, err := fs.Sub(embedded, "migrations")
	if err != nil {
		panic(err) // the directory is embedded at build time
	}
	return sub
}

// Version is one migration and whether the database has it.
type Version struct {
	Version int64
	Name    string
	Applied bool
	// AppliedAt is the database server's wall-clock time: goose records it
	// in a timestamp without a time zone, so its Location means nothing.
	AppliedAt time.Time
}

// Migrate applies every pending migration to db and returns the versions it
// applied. It holds a Postgres advisory lock while it runs, so concurrent
// callers apply each version once.
func Migrate(ctx context.Context, db *sql.DB) ([]int64, error) {
	return migrate(ctx, db, Migrations(), adoptMigration())
}

// Status lists every known migration and whether db has applied it. It never
// changes the database.
func Status(ctx context.Context, db *sql.DB) ([]Version, error) {
	return status(ctx, db, Migrations(), adoptMigration())
}

func migrate(ctx context.Context, db *sql.DB, fsys fs.FS, gos ...*goose.Migration) ([]int64, error) {
	if err := ensureSchema(ctx, db); err != nil {
		return nil, err
	}
	if err := checkOwner(ctx, db); err != nil {
		return nil, err
	}
	p, err := newProvider(db, fsys, gos...)
	if errors.Is(err, goose.ErrNoMigrations) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	results, err := p.Up(ctx)
	if err != nil {
		return nil, fmt.Errorf("migrate schema %s: %w", Schema, err)
	}
	applied := make([]int64, 0, len(results))
	for _, r := range results {
		applied = append(applied, r.Source.Version)
	}
	return applied, nil
}

func status(ctx context.Context, db *sql.DB, fsys fs.FS, gos ...*goose.Migration) ([]Version, error) {
	p, err := newProvider(db, fsys, gos...)
	if errors.Is(err, goose.ErrNoMigrations) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	exists, err := schemaExists(ctx, db)
	if err != nil {
		return nil, err
	}
	if !exists {
		// Nothing applied yet. Asking goose would create its version table.
		var versions []Version
		for _, s := range p.ListSources() {
			versions = append(versions, Version{Version: s.Version, Name: baseName(s.Path)})
		}
		return versions, nil
	}
	st, err := p.Status(ctx)
	if err != nil {
		return nil, fmt.Errorf("status of schema %s: %w", Schema, err)
	}
	versions := make([]Version, 0, len(st))
	for _, s := range st {
		versions = append(versions, Version{
			Version:   s.Source.Version,
			Name:      baseName(s.Source.Path),
			Applied:   s.State == goose.StateApplied,
			AppliedAt: s.AppliedAt,
		})
	}
	return versions, nil
}

func newProvider(db *sql.DB, fsys fs.FS, gos ...*goose.Migration) (*goose.Provider, error) {
	locker, err := lock.NewPostgresSessionLocker()
	if err != nil {
		return nil, fmt.Errorf("migration lock: %w", err)
	}
	return goose.NewProvider(goose.DialectPostgres, db, fsys,
		goose.WithTableName(versionTable),
		goose.WithSessionLocker(locker),
		goose.WithDisableGlobalRegistry(true),
		goose.WithLogger(goose.NopLogger()),
		goose.WithGoMigrations(gos...),
	)
}

// checkOwner refuses to migrate as any role but the schema's owner. Tables a
// migration creates belong to the role that runs it, and the default
// privileges (00001_adopt) cover only the owner's tables: a superuser run
// would leave tables that marketstore cannot alter and readers cannot see.
func checkOwner(ctx context.Context, db *sql.DB) error {
	var owner, current string
	err := db.QueryRowContext(ctx,
		"SELECT pg_get_userbyid(nspowner), current_user FROM pg_namespace WHERE nspname = $1", Schema).
		Scan(&owner, &current)
	if err != nil {
		return fmt.Errorf("look up the owner of schema %s: %w", Schema, err)
	}
	if owner != current {
		return fmt.Errorf("migrate schema %s as its owner %s, not as %s", Schema, owner, current)
	}
	return nil
}

// ensureSchema creates the schema if it is missing. The existence check comes
// first: CREATE SCHEMA IF NOT EXISTS checks the database's CREATE privilege
// even when the schema exists, and on a production database the bootstrap
// creates the schema for a role that does not have that privilege.
//
// The check and the create run under a transaction-scoped advisory lock:
// goose's own lock is taken only after this, and two concurrent CREATE SCHEMA
// IF NOT EXISTS statements collide on the catalog's unique index.
func ensureSchema(ctx context.Context, db *sql.DB) error {
	exists, err := schemaExists(ctx, db)
	if err != nil || exists {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("create schema %s: %w", Schema, err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", schemaLockID); err != nil {
		return fmt.Errorf("create schema %s: lock: %w", Schema, err)
	}
	// A query on pg_namespace, not to_regnamespace: the latter reads the
	// catalog cache, which taking an advisory lock does not refresh, so it
	// can miss a schema another session created while this one waited.
	var created bool
	if err := tx.QueryRowContext(ctx, namespaceExists, Schema).Scan(&created); err != nil {
		return fmt.Errorf("look up schema %s: %w", Schema, err)
	}
	if !created {
		if _, err := tx.ExecContext(ctx, "CREATE SCHEMA "+Schema); err != nil {
			return fmt.Errorf("create schema %s: %w", Schema, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("create schema %s: %w", Schema, err)
	}
	return nil
}

// schemaLockID is the advisory lock taken while creating the schema. Any
// constant works, as long as no other code in this database uses it.
const schemaLockID int64 = 0x6d61726b6574 // "market"

const namespaceExists = "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)"

func schemaExists(ctx context.Context, db *sql.DB) (bool, error) {
	var exists bool
	err := db.QueryRowContext(ctx, namespaceExists, Schema).Scan(&exists)
	if err != nil {
		return false, fmt.Errorf("look up schema %s: %w", Schema, err)
	}
	return exists, nil
}

func baseName(path string) string {
	for i := len(path) - 1; i >= 0; i-- {
		if path[i] == '/' {
			return path[i+1:]
		}
	}
	return path
}

// versionsIn lists the versions of the SQL migrations in fsys, from their
// NNNNN_ file name prefixes.
func versionsIn(fsys fs.FS) ([]int64, error) {
	names, err := fs.Glob(fsys, "*.sql")
	if err != nil {
		return nil, err
	}
	versions := make([]int64, 0, len(names))
	for _, name := range names {
		v, err := goose.NumericComponent(name)
		if err != nil {
			return nil, fmt.Errorf("migration %s: %w", name, err)
		}
		versions = append(versions, v)
	}
	return versions, nil
}
