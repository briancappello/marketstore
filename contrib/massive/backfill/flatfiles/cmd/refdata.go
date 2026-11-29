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
// without one (massiveconfig.OpenRefdata).
var refStore *refdata.Store

// openRefdata opens refStore once, and exits when it cannot be used.
func openRefdata(cfg *utils.MktsConfig) {
	if refStore != nil {
		return
	}
	s, err := massiveconfig.OpenRefdata(context.Background(), cfg)
	if err != nil {
		log.Error("[flatfiles] %v", err)
		os.Exit(1)
	}
	refStore = s
}

// universeSymbols returns the universe as symbol infos.
func universeSymbols() []massiveconfig.SymbolInfo {
	infos, err := massiveconfig.UniverseSymbols(refStore)
	if err != nil {
		log.Error("[flatfiles] read the universe: %v", err)
		os.Exit(1)
	}
	return infos
}
