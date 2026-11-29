package di

import (
	"context"

	"github.com/alpacahq/marketstore/v4/refdata"
	"github.com/alpacahq/marketstore/v4/refdata/refsync"
	"github.com/alpacahq/marketstore/v4/utils/log"
)

// OpenRefdata opens the reference data configured in the sql: section and
// makes it refdata.Default(), for plugins. Call it before any plugin starts.
// Without a sql: section it returns nil, and reference data stays disabled.
// The master migrates the schema; a replica (replication.master_host set)
// only reads.
func (c *Container) OpenRefdata(ctx context.Context) (*refdata.Store, error) {
	if c.refdata != nil || c.mktsConfig.SQL == nil {
		return c.refdata, nil
	}
	open := refdata.OpenAndMigrate
	if c.mktsConfig.Replication.IsReplica() {
		open = refdata.Open
	}
	s, err := open(ctx, c.mktsConfig.SQL.DSN)
	if err != nil {
		return nil, err
	}
	refdata.SetDefault(s)
	c.refdata = s
	return s, nil
}

// NewRefdataSync returns the reference-data sync of the sql: section, or nil
// when it must not run here: no reference data, sync disabled, or a replica
// (only the master writes the reference data).
func (c *Container) NewRefdataSync() *refsync.Runner {
	cfg := c.mktsConfig.SQL
	if c.refdata == nil || cfg == nil || !cfg.Sync.Enabled || c.mktsConfig.Replication.IsReplica() {
		return nil
	}
	s := cfg.Sync
	r := refsync.NewRunner(c.refdata.Pool(), s.MassiveAPIKey, s.AlpacaAPIKey, s.AlpacaAPISecret,
		s.OpenFIGIAPIKey, s.MinVendorFraction)
	store := c.refdata
	r.UniverseChanged = func(ctx context.Context) {
		if _, err := store.Refresh(ctx); err != nil {
			log.Warn("[refsync] publish the universe change: %v", err)
		}
	}
	return r
}
