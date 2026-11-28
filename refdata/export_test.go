package refdata

import (
	"context"
	"database/sql"
	"io/fs"
	"testing/fstest"
)

// MigrateFS and StatusFS run against a given migration history instead of the
// embedded one.
var (
	MigrateFS = migrate
	StatusFS  = status
)

// MigrateWith applies the embedded history plus extra migrations, as a later
// release would.
func MigrateWith(ctx context.Context, db *sql.DB, extra fstest.MapFS) ([]int64, error) {
	all := fstest.MapFS{}
	err := fs.WalkDir(Migrations(), ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := fs.ReadFile(Migrations(), path)
		all[path] = &fstest.MapFile{Data: data}
		return err
	})
	if err != nil {
		return nil, err
	}
	for k, v := range extra {
		all[k] = v
	}
	return migrate(ctx, db, all, adoptMigration())
}

// MigrateUpTo applies the embedded history up to and including version max,
// leaving the database as an older release did.
func MigrateUpTo(ctx context.Context, db *sql.DB, max int64) ([]int64, error) {
	older := fstest.MapFS{}
	err := fs.WalkDir(Migrations(), ".", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		if v, verr := versionsIn(fstest.MapFS{path: {}}); verr == nil && len(v) == 1 && v[0] > max {
			return nil
		}
		data, err := fs.ReadFile(Migrations(), path)
		older[path] = &fstest.MapFile{Data: data}
		return err
	})
	if err != nil {
		return nil, err
	}
	return migrate(ctx, db, older, adoptMigration())
}

// LatestVersion is the newest migration this binary carries.
var LatestVersion = latestVersion
