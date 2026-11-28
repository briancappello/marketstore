package refdata_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alpacahq/marketstore/v4/refdata"
	"github.com/alpacahq/marketstore/v4/refdata/refdatatest"
)

func dbVersion(t *testing.T, db *sql.DB) int64 {
	t.Helper()
	var v sql.NullInt64
	require.NoError(t, db.QueryRow("SELECT max(version_id) FROM market.goose_db_version WHERE is_applied").Scan(&v))
	return v.Int64
}

func TestOpenOnTheMasterMigrates(t *testing.T) {
	dsn := refdatatest.NewDatabase(t)
	db := refdatatest.Open(t, dsn)
	roles(t, db)
	_, err := db.Exec(refdata.BootstrapSQL)
	require.NoError(t, err)

	s, err := refdata.Open(context.Background(), refdatatest.AsRole(t, dsn, refdata.OwnerRole), false)
	require.NoError(t, err)
	defer s.Close()
	assert.False(t, s.IsReplica())
	assert.Equal(t, refdata.LatestVersion(), dbVersion(t, db))
}

func TestOpenOnAReplicaNeverMigrates(t *testing.T) {
	dsn := refdatatest.NewDatabase(t)
	db := refdatatest.Open(t, dsn)
	roles(t, db)
	_, err := db.Exec(refdata.BootstrapSQL)
	require.NoError(t, err)
	owner := refdatatest.Open(t, refdatatest.AsRole(t, dsn, refdata.OwnerRole))
	older := refdata.LatestVersion() - 1
	_, err = refdata.MigrateUpTo(context.Background(), owner, older)
	require.NoError(t, err)

	reader := refdatatest.AsRole(t, dsn, refdata.ReaderRole)
	s, err := refdata.Open(context.Background(), reader, true)
	require.NoError(t, err, "a replica starts against an older schema")
	defer s.Close()
	assert.True(t, s.IsReplica())
	assert.Equal(t, older, dbVersion(t, db), "and leaves it as it is")

	err = refdata.CheckVersion(context.Background(), refdatatest.Open(t, reader))
	require.Error(t, err)
	assert.Contains(t, err.Error(),
		fmt.Sprintf("is at version %d, older than this binary's %d", older, refdata.LatestVersion()))
}

func TestCheckVersionPassesAtTheLatestVersion(t *testing.T) {
	dsn := refdatatest.NewDatabase(t)
	roles(t, refdatatest.Open(t, dsn))
	require.NoError(t, bootstrapAndMigrate(t, dsn))
	assert.NoError(t, refdata.CheckVersion(context.Background(),
		refdatatest.Open(t, refdatatest.AsRole(t, dsn, refdata.ReaderRole))))
}

func TestOpenOnTheMasterFailsWithoutTheDatabase(t *testing.T) {
	_, err := refdata.Open(context.Background(), "postgres://marketstore@127.0.0.1:1/none?connect_timeout=2", false)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "connect to the reference data")
}
