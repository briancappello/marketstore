package main

import (
	"context"
	"os"

	"github.com/alpacahq/marketstore/v4/contrib/massive/massiveconfig"
	"github.com/alpacahq/marketstore/v4/refdata"
	"github.com/alpacahq/marketstore/v4/utils"
	"github.com/alpacahq/marketstore/v4/utils/log"
)

// refStore is the reference data from the sql: section of mkts.yml, or nil
// without one. It supplies the universe.
var refStore *refdata.Store

// openRefdata opens the reference data of cfg, if it has a sql: section. This
// command never migrates: it exits when the schema is older than its own.
func openRefdata(cfg *utils.MktsConfig) {
	if cfg.SQL == nil || refStore != nil {
		return
	}
	ctx := context.Background()
	s, err := refdata.Open(ctx, cfg.SQL.DSN, true)
	if err != nil {
		log.Error("[massive] open the reference data (sql.dsn): %v", err)
		os.Exit(1)
	}
	if err := s.CheckVersion(ctx); err != nil {
		log.Error("[massive] %v", err)
		os.Exit(1)
	}
	refStore = s
}

// universeSymbols returns the universe as symbol infos.
func universeSymbols() []massiveconfig.SymbolInfo {
	ctx, cancel := context.WithTimeout(context.Background(), massiveconfig.DBQueryTimeout)
	defer cancel()
	u, err := refStore.Universe(ctx)
	if err != nil {
		log.Error("[massive] read the universe: %v", err)
		os.Exit(1)
	}
	return massiveconfig.SymbolInfosFromUniverse(u)
}
