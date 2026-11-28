package refdata_test

import (
	"context"
	"sync"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alpacahq/marketstore/v4/refdata"
	"github.com/alpacahq/marketstore/v4/refdata/refdatatest"
)

// history returns migrations 1..n. Each creates a table, so applying one twice
// fails.
func history(n int) fstest.MapFS {
	all := []struct{ name, sql string }{
		{"00001_one.sql", "-- +goose Up\nCREATE TABLE market.one (id int);\n"},
		{"00002_two.sql", "-- +goose Up\nCREATE TABLE market.two (id int);\n"},
		{"00003_three.sql", "-- +goose Up\nCREATE TABLE market.three (id int);\n"},
	}
	fsys := fstest.MapFS{}
	for _, m := range all[:n] {
		fsys[m.name] = &fstest.MapFile{Data: []byte(m.sql)}
	}
	return fsys
}

func TestConcurrentMigrationsApplyEachVersionOnce(t *testing.T) {
	dsn := refdatatest.NewDatabase(t)
	ctx := context.Background()

	const runs = 4
	var wg sync.WaitGroup
	errs := make([]error, runs)
	for i := 0; i < runs; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			// A connection each, as separate processes would have.
			_, errs[i] = refdata.MigrateFS(ctx, refdatatest.Open(t, dsn), history(2))
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		assert.NoError(t, err, "run %d", i)
	}

	db := refdatatest.Open(t, dsn)
	rows, err := db.QueryContext(ctx,
		"SELECT version_id, count(*) FROM market.goose_db_version WHERE version_id > 0 GROUP BY 1 ORDER BY 1")
	require.NoError(t, err)
	defer rows.Close()
	got := map[int64]int{}
	for rows.Next() {
		var v int64
		var n int
		require.NoError(t, rows.Scan(&v, &n))
		got[v] = n
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, map[int64]int{1: 1, 2: 1}, got)
}

func TestStatusListsAppliedAndPending(t *testing.T) {
	dsn := refdatatest.NewDatabase(t)
	db := refdatatest.Open(t, dsn)
	ctx := context.Background()

	// Before anything is applied, status changes nothing.
	versions, err := refdata.StatusFS(ctx, db, history(2))
	require.NoError(t, err)
	assert.Len(t, versions, 2)
	for _, v := range versions {
		assert.False(t, v.Applied, v.Name)
	}
	var schemaExists bool
	require.NoError(t, db.QueryRowContext(ctx, "SELECT to_regnamespace('market') IS NOT NULL").Scan(&schemaExists))
	assert.False(t, schemaExists, "status must not create the schema")

	applied, err := refdata.MigrateFS(ctx, db, history(2))
	require.NoError(t, err)
	assert.Equal(t, []int64{1, 2}, applied)

	// A newer binary knows a third migration.
	versions, err = refdata.StatusFS(ctx, db, history(3))
	require.NoError(t, err)
	require.Len(t, versions, 3)
	assert.True(t, versions[0].Applied)
	assert.True(t, versions[1].Applied)
	assert.False(t, versions[2].Applied)
	assert.Equal(t, "00003_three.sql", versions[2].Name)
	assert.False(t, versions[0].AppliedAt.IsZero())

	applied, err = refdata.MigrateFS(ctx, db, history(3))
	require.NoError(t, err)
	assert.Equal(t, []int64{3}, applied, "only the pending version is applied")
}

func TestMigrateUsesAnExistingSchema(t *testing.T) {
	// On production the bootstrap creates the schema; migrate must not try to.
	dsn := refdatatest.NewDatabase(t)
	db := refdatatest.Open(t, dsn)
	ctx := context.Background()
	_, err := db.ExecContext(ctx, "CREATE SCHEMA market")
	require.NoError(t, err)

	applied, err := refdata.MigrateFS(ctx, db, history(1))
	require.NoError(t, err)
	assert.Equal(t, []int64{1}, applied)
}

func TestEmbeddedHistoryIsValid(t *testing.T) {
	dsn := refdatatest.NewDatabase(t)
	db := refdatatest.Open(t, dsn)
	ctx := context.Background()
	roles(t, db)
	_, err := refdata.Migrate(ctx, db)
	require.NoError(t, err)
	versions, err := refdata.Status(ctx, db)
	require.NoError(t, err)
	for _, v := range versions {
		assert.True(t, v.Applied, v.Name)
	}
}
