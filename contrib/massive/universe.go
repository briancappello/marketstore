package main

import (
	"sort"
	"time"

	"github.com/alpacahq/marketstore/v4/contrib/massive/massiveconfig"
	"github.com/alpacahq/marketstore/v4/refdata"
	"github.com/alpacahq/marketstore/v4/utils"
	"github.com/alpacahq/marketstore/v4/utils/log"
)

// symbolInfos returns the current symbols. The slice is never modified in
// place, so the caller may keep it.
func (mf *MassiveFetcher) symbolInfos() []massiveconfig.SymbolInfo {
	mf.symMu.RLock()
	defer mf.symMu.RUnlock()
	return mf.config.SymbolInfos
}

// symbolSnapshot returns the current symbols and their tickers together.
func (mf *MassiveFetcher) symbolSnapshot() ([]massiveconfig.SymbolInfo, []string) {
	mf.symMu.RLock()
	defer mf.symMu.RUnlock()
	return mf.config.SymbolInfos, mf.config.Symbols
}

// streamTickers returns the tickers the static topics subscribe.
func (mf *MassiveFetcher) streamTickers() []string {
	mf.symMu.RLock()
	defer mf.symMu.RUnlock()
	return mf.streamTickersLocked()
}

// streamTickersLocked is streamTickers for a caller holding symMu. No symbols
// means every ticker.
func (mf *MassiveFetcher) streamTickersLocked() []string {
	if len(mf.config.Symbols) == 0 {
		return []string{"*"}
	}
	return mf.config.Symbols
}

// subscribeRetry is the wait before another try to subscribe to the universe.
var subscribeRetry = 30 * time.Second

// followUniverse applies every change of the reference data's universe until
// shutdown. Without reference data the symbols are static and it does nothing.
//
// The symbols were read when the plugin was built (NewBgWorker). The
// subscription returns the universe it starts from, and the difference
// between the two is applied first: a change in between is not lost.
func (mf *MassiveFetcher) followUniverse() {
	store := refdata.Default()
	if store == nil || mf.coverage == nil {
		return
	}
	mf.wg.Add(1)
	go func() {
		defer mf.wg.Done()
		var changes <-chan refdata.UniverseDelta
		for {
			current, ch, unsubscribe, err := store.SubscribeUniverse(mf.ctx)
			if err == nil {
				defer unsubscribe()
				changes = ch
				mf.applyUniverseDelta(refdata.DiffUniverse(mf.builtWith, current))
				break
			}
			log.Warn("[massive] follow the universe: %v (trying again in %v)", err, subscribeRetry)
			select {
			case <-mf.ctx.Done():
				return
			case <-time.After(subscribeRetry):
			}
		}
		for {
			select {
			case <-mf.ctx.Done():
				return
			case delta := <-changes:
				mf.applyUniverseDelta(delta)
			}
		}
	}()
}

// applyUniverseDelta changes the symbols: the next backfill and the next
// connect use the new set. A live connection subscribes the added tickers and
// unsubscribes the removed ones at once. Added symbols get their history from
// a full backfill, which skips the symbols already covered. Removed symbols
// keep their stored data.
func (mf *MassiveFetcher) applyUniverseDelta(delta refdata.UniverseDelta) {
	if delta.Empty() {
		return
	}
	added := tickersOf(delta.Added)
	removed := tickersOf(delta.Removed)

	mf.symMu.Lock()
	gone := make(map[string]bool, len(removed))
	for _, t := range removed {
		gone[t] = true
	}
	infos := make([]massiveconfig.SymbolInfo, 0, len(mf.config.SymbolInfos)+len(delta.Added))
	for _, si := range mf.config.SymbolInfos {
		if !gone[si.Symbol] {
			infos = append(infos, si)
		}
	}
	infos = append(infos, massiveconfig.SymbolInfosFromUniverse(delta.Added)...)
	sort.Slice(infos, func(i, j int) bool { return infos[i].Symbol < infos[j].Symbol })
	symbols := make([]string, len(infos))
	for i, si := range infos {
		symbols[i] = si.Symbol
	}
	mf.config.SymbolInfos = infos
	mf.config.Symbols = symbols

	// Still under the lock: wsConnect holds the read lock until it registers
	// its client, so this sees any client subscribed with the old tickers.
	if client := mf.liveClient.Load(); client != nil {
		for _, topic := range mf.staticTopics {
			if len(added) > 0 {
				if err := client.AddTickers(topic, added...); err != nil {
					log.Warn("[massive] subscribe %d new symbols on %s: %v (the next connect subscribes them)",
						len(added), topic, err)
				}
			}
			if len(removed) > 0 {
				if err := client.RemoveTickers(topic, removed...); err != nil {
					log.Warn("[massive] unsubscribe %d symbols on %s: %v", len(removed), topic, err)
				}
			}
		}
	}
	mf.symMu.Unlock()

	log.Info("[massive] universe changed: %d added, %d removed (%d symbols now)", len(added), len(removed), len(infos))
	if len(added) > 0 && len(mf.config.QueryStart) > 0 && !utils.InstanceConfig.NoBackfill && mf.backfills != nil {
		mf.backfills.submit(backfillRequest{full: true})
	}
}

func tickersOf(secs []refdata.Security) []string {
	out := make([]string, len(secs))
	for i, s := range secs {
		out[i] = s.Ticker
	}
	return out
}
