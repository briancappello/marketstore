package di_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alpacahq/marketstore/v4/internal/di"
	"github.com/alpacahq/marketstore/v4/refdata"
	"github.com/alpacahq/marketstore/v4/refdata/refdatatest"
	"github.com/alpacahq/marketstore/v4/utils"
)

func TestWithoutSQLReferenceDataIsDisabled(t *testing.T) {
	cfg := utils.NewDefaultConfig(t.TempDir())
	s, err := di.NewContainer(cfg).OpenRefdata(context.Background())
	require.NoError(t, err)
	assert.Nil(t, s)
	assert.Nil(t, refdata.Default())
}

func TestTheMasterOpensAndPublishesTheReferenceData(t *testing.T) {
	dsn := refdatatest.NewDatabase(t)
	db := refdatatest.Open(t, dsn)
	for _, r := range []string{refdata.OwnerRole, refdata.ReaderRole, refdata.AppRole} {
		refdatatest.EnsureRole(t, db, r)
	}
	_, err := db.Exec(refdata.BootstrapSQL)
	require.NoError(t, err)

	cfg := utils.NewDefaultConfig(t.TempDir())
	cfg.SQL = &utils.SQLSetting{DSN: refdatatest.AsRole(t, dsn, refdata.OwnerRole)}
	s, err := di.NewContainer(cfg).OpenRefdata(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { refdata.SetDefault(nil); s.Close() })
	assert.Same(t, s, refdata.Default())
	assert.False(t, s.IsReplica())
	assert.NoError(t, refdata.CheckVersion(context.Background(), db), "the master migrated")
}

func TestAReplicaOpensAsAReader(t *testing.T) {
	dsn := refdatatest.NewDatabase(t)
	db := refdatatest.Open(t, dsn)
	for _, r := range []string{refdata.OwnerRole, refdata.ReaderRole, refdata.AppRole} {
		refdatatest.EnsureRole(t, db, r)
	}
	_, err := db.Exec(refdata.BootstrapSQL)
	require.NoError(t, err)
	_, err = refdata.Migrate(context.Background(), refdatatest.Open(t, refdatatest.AsRole(t, dsn, refdata.OwnerRole)))
	require.NoError(t, err)

	cfg := utils.NewDefaultConfig(t.TempDir())
	cfg.Replication.MasterHost = "master:5996"
	cfg.SQL = &utils.SQLSetting{DSN: refdatatest.AsRole(t, dsn, refdata.ReaderRole)}
	s, err := di.NewContainer(cfg).OpenRefdata(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { refdata.SetDefault(nil); s.Close() })
	assert.True(t, s.IsReplica())
}
