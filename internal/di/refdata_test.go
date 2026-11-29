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
	err := refdatatest.Bootstrap(t, db)
	require.NoError(t, err)

	cfg := utils.NewDefaultConfig(t.TempDir())
	cfg.SQL = &utils.SQLSetting{DSN: refdatatest.AsRole(t, dsn, refdata.OwnerRole)}
	s, err := di.NewContainer(cfg).OpenRefdata(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { refdata.SetDefault(nil); s.Close() })
	assert.Same(t, s, refdata.Default())
	assert.NoError(t, refdata.CheckVersion(context.Background(), db), "the master migrated")
}

func TestAReplicaOpensAsAReader(t *testing.T) {
	dsn := refdatatest.NewDatabase(t)
	db := refdatatest.Open(t, dsn)
	for _, r := range []string{refdata.OwnerRole, refdata.ReaderRole, refdata.AppRole} {
		refdatatest.EnsureRole(t, db, r)
	}
	err := refdatatest.Bootstrap(t, db)
	require.NoError(t, err)
	_, err = refdata.Migrate(context.Background(), refdatatest.Open(t, refdatatest.AsRole(t, dsn, refdata.OwnerRole)))
	require.NoError(t, err)

	cfg := utils.NewDefaultConfig(t.TempDir())
	cfg.Replication.MasterHost = "master:5996"
	cfg.SQL = &utils.SQLSetting{DSN: refdatatest.AsRole(t, dsn, refdata.ReaderRole)}
	s, err := di.NewContainer(cfg).OpenRefdata(context.Background())
	require.NoError(t, err)
	// No error is the proof: the reader role is not the schema's owner, and
	// migrating as it is refused.
	t.Cleanup(func() { refdata.SetDefault(nil); s.Close() })
}

func TestOnlyAMasterWithSyncEnabledSyncs(t *testing.T) {
	dsn := refdatatest.NewMigratedDatabase(t)
	sync := utils.SQLSyncSetting{Enabled: true, Time: "01:30", MinVendorFraction: 0.9,
		MassiveAPIKey: "m", AlpacaAPIKey: "a", AlpacaAPISecret: "s"}
	for name, tc := range map[string]struct {
		replica, enabled bool
		want             bool
	}{
		"master":          {false, true, true},
		"master disabled": {false, false, false},
		"replica":         {true, true, false},
	} {
		cfg := utils.NewDefaultConfig(t.TempDir())
		s := sync
		s.Enabled = tc.enabled
		cfg.SQL = &utils.SQLSetting{DSN: dsn, Sync: s}
		if tc.replica {
			cfg.Replication.MasterHost = "master:5996"
		}
		c := di.NewContainer(cfg)
		store, err := c.OpenRefdata(context.Background())
		require.NoError(t, err, name)
		assert.Equal(t, tc.want, c.NewRefdataSync() != nil, name)
		refdata.SetDefault(nil)
		store.Close()
	}
}
