package massiveconfig

import (
	"context"
	"fmt"

	"github.com/alpacahq/marketstore/v4/refdata"
	"github.com/alpacahq/marketstore/v4/utils"
)

// CoverageVendor is the massive plugin's data vendor key in the reference
// data: the key its backfill coverage is recorded under.
const CoverageVendor = "massive"

// OpenRefdata opens the reference data of cfg's sql: section for a backfill
// tool, or returns nil without one. A tool never migrates the schema, and it
// refuses to run on a schema older than its own, because it reads the
// universe from it and may write coverage into it.
func OpenRefdata(ctx context.Context, cfg *utils.MktsConfig) (*refdata.Store, error) {
	if cfg.SQL == nil {
		return nil, nil
	}
	s, err := refdata.Open(ctx, cfg.SQL.DSN)
	if err != nil {
		return nil, fmt.Errorf("open the reference data (sql.dsn): %w", err)
	}
	if err := s.CheckVersion(ctx); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

// UniverseSymbols reads the universe as the plugin's symbol list.
func UniverseSymbols(store *refdata.Store) ([]SymbolInfo, error) {
	ctx, cancel := context.WithTimeout(context.Background(), DBQueryTimeout)
	defer cancel()
	u, err := store.Universe(ctx)
	if err != nil {
		return nil, err
	}
	return SymbolInfosFromUniverse(u), nil
}
