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
