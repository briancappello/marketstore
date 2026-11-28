package di

import (
	"context"

	"github.com/alpacahq/marketstore/v4/refdata"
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
	s, err := refdata.Open(ctx, c.mktsConfig.SQL.DSN, c.mktsConfig.Replication.IsReplica())
	if err != nil {
		return nil, err
	}
	refdata.SetDefault(s)
	c.refdata = s
	return s, nil
}
