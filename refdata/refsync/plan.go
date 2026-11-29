// Package refsync is marketstore's reference-data sync: the universe from
// Massive and Alpaca, security identity, classification and index
// memberships (design D5–D7). This file plans the universe phase as a pure
// function of the vendors' lists and the current state.
package refsync

import (
	"fmt"
	"sort"
	"time"

	"github.com/alpacahq/marketstore/v4/refdata/vendors"
)

// Known is a security the database has.
type Known struct {
	ID            int64
	CompositeFIGI string
	CIK           string
	InUniverse    bool
	// OpenTicker is the ticker of its open listing; empty when delisted.
	OpenTicker string
	// LastTicker is a delisted security's last ticker, and LastEnded the
	// date that listing ended (zero when unknown).
	LastTicker string
	LastEnded  time.Time
}

// legacyReturnWindow is how long after its delisting a legacy security (one
// without a FIGI) may come back under its last ticker. Such a security never
// gets a FIGI, because the vendors no longer list it. Without a limit, any
// company that takes the ticker years later would revive it, which is the
// ticker reuse this model exists to prevent (design D5).
const legacyReturnWindow = 365 * 24 * time.Hour

// NewSecurity is a security to create, with an open listing for Ticker.
type NewSecurity struct {
	Ticker, Name, Kind  string
	CompositeFIGI, CIK  string
	ShareClassFIGI, MIC string
	AlpacaExchange      string
}

// Rename moves a security's open listing to another ticker. From is empty
// when the security had no open listing (a returning security).
type Rename struct {
	ID       int64
	From, To string
}

// Identity records a FIGI or CIK found for a security that had none.
type Identity struct {
	ID                 int64
	CompositeFIGI, CIK string
}

// Plan is the universe phase's changes. Aborted is set, and nothing else, when
// a vendor list looks truncated (design D7).
type Plan struct {
	Aborted string

	New []NewSecurity
	// Close ends open listings: delistings, and tickers reused by another
	// security. Their securities also leave the universe.
	Close      []int64
	Rename     []Rename
	Identity   []Identity
	Deactivate []int64 // out of the universe, listing kept
	Reactivate []int64 // back in the universe

	Counts map[string]int
}

// Input is everything the plan depends on.
type Input struct {
	Known    []Known
	Massive  []vendors.MassiveTicker
	OpenFIGI map[string]string // ticker -> composite FIGI, for tickers without Massive's
	Alpaca   []vendors.AlpacaAsset
	// MinVendorFraction: a vendor list smaller than this share of the current
	// universe aborts the plan.
	MinVendorFraction float64
	// Today is the sync date, for legacyReturnWindow. Zero applies no window.
	Today time.Time
}

// Build plans the universe phase (design D5, D7; specs refdata/securities and
// refdata/universe-sync).
//
// Identity comes first, in two passes: a ticker whose FIGI a security has is
// that security (rule 1), and those matches win. The other tickers are decided
// by who holds them (rule 2 and the CIK rule) or are new securities (rule 3).
// Only then is it decided, per security, who leaves the universe.
func Build(in Input) Plan {
	counts := map[string]int{"massive": len(in.Massive), "alpaca": len(in.Alpaca)}
	universe := 0
	for _, k := range in.Known {
		if k.InUniverse && k.OpenTicker != "" {
			universe++
		}
	}
	if reason := truncated(len(in.Massive), len(in.Alpaca), universe, in.MinVendorFraction); reason != "" {
		return Plan{Aborted: reason, Counts: counts}
	}

	b := newPlanner(in, counts)
	unresolved := b.matchByFIGI()
	news := b.matchByTicker(unresolved)
	b.closeTakenTickers()
	b.planRenames()
	b.planNewSecurities(news)
	b.planDepartures()
	return b.finish()
}

// planner holds the state of one Build.
type planner struct {
	in     Input
	counts map[string]int
	plan   Plan

	byID     map[int64]*Known
	byFIGI   map[string]*Known
	byTicker map[string]*Known // by open ticker
	// legacyByLast: legacy securities (no FIGI) delisted within
	// legacyReturnWindow, by their last ticker; nil when several share one,
	// which is too ambiguous to match.
	legacyByLast map[string]*Known

	tradable map[string]bool   // Alpaca symbols that are tradable
	onAlpaca map[string]string // Alpaca symbol -> exchange

	massive []vendors.MassiveTicker // sorted by ticker, so the plan is deterministic
	figiOf  map[string]string       // ticker -> effective FIGI
	uses    map[string]int          // FIGI -> tickers it is effective for

	claimed map[int64]string // security -> the Massive ticker it now holds
	closed  map[int64]bool   // securities that lose their ticker to another
}

func newPlanner(in Input, counts map[string]int) *planner {
	b := &planner{
		in: in, counts: counts, plan: Plan{Counts: counts},
		byID: map[int64]*Known{}, byFIGI: map[string]*Known{}, byTicker: map[string]*Known{},
		legacyByLast: map[string]*Known{},
		tradable:     map[string]bool{}, onAlpaca: map[string]string{},
		figiOf: map[string]string{}, uses: map[string]int{},
		claimed: map[int64]string{}, closed: map[int64]bool{},
	}
	recent := func(k *Known) bool {
		return in.Today.IsZero() || k.LastEnded.IsZero() || in.Today.Sub(k.LastEnded) <= legacyReturnWindow
	}
	for i := range in.Known {
		k := &in.Known[i]
		if k.OpenTicker == "" && k.LastTicker != "" && k.CompositeFIGI == "" && recent(k) {
			if _, dup := b.legacyByLast[k.LastTicker]; dup {
				b.legacyByLast[k.LastTicker] = nil
			} else {
				b.legacyByLast[k.LastTicker] = k
			}
		}
		b.byID[k.ID] = k
		if k.CompositeFIGI != "" {
			b.byFIGI[k.CompositeFIGI] = k
		}
		if k.OpenTicker != "" {
			b.byTicker[k.OpenTicker] = k
		}
	}
	for _, a := range in.Alpaca {
		b.onAlpaca[a.Symbol] = a.Exchange
		if a.Tradable {
			b.tradable[a.Symbol] = true
		}
	}

	b.massive = append([]vendors.MassiveTicker(nil), in.Massive...)
	sort.Slice(b.massive, func(i, j int) bool { return b.massive[i].Ticker < b.massive[j].Ticker })
	for _, t := range b.massive {
		f := t.CompositeFIGI
		if f == "" {
			f = in.OpenFIGI[t.Ticker]
		}
		if f != "" {
			b.figiOf[t.Ticker] = f
			b.uses[f]++
		}
	}
	return b
}

// usableFIGI is the ticker's effective FIGI, unless the ticker has none or
// shares it with another ticker in this run (a collision).
func (b *planner) usableFIGI(ticker string) string {
	f := b.figiOf[ticker]
	if f == "" || b.uses[f] > 1 {
		return ""
	}
	return f
}

// matchByFIGI is pass 1 (rule 1): a ticker whose usable FIGI a security has
// is that security. It returns the tickers it did not match.
func (b *planner) matchByFIGI() (unresolved []vendors.MassiveTicker) {
	for _, t := range b.massive {
		if b.uses[b.figiOf[t.Ticker]] > 1 {
			b.counts["figi_collision"]++
		}
		f := b.usableFIGI(t.Ticker)
		k := b.byFIGI[f]
		if f == "" || k == nil || b.claimed[k.ID] != "" {
			unresolved = append(unresolved, t)
			continue
		}
		b.claimed[k.ID] = t.Ticker
		if k.CIK == "" && t.CIK != "" {
			b.plan.Identity = append(b.plan.Identity, Identity{ID: k.ID, CIK: t.CIK})
		}
	}
	return unresolved
}

// matchByTicker is pass 2: the tickers no FIGI matched, decided by the
// ticker's open listing (rule 2, the CIK rule). It returns the tickers that
// are new securities (rule 3).
func (b *planner) matchByTicker(unresolved []vendors.MassiveTicker) (news []vendors.MassiveTicker) {
	for _, t := range unresolved {
		f := b.usableFIGI(t.Ticker)
		if b.legacyReturns(t, f) {
			continue
		}
		holder := b.byTicker[t.Ticker]
		if holder != nil && b.claimed[holder.ID] != "" {
			holder = nil // already claimed by a FIGI under another ticker
		}
		cikDiffers := holder != nil && holder.CIK != "" && t.CIK != "" && holder.CIK != t.CIK

		switch {
		case f != "" && holder != nil && holder.CompositeFIGI == "" && !cikDiffers:
			// Rule 2: a legacy row without a FIGI; record it.
			b.claimed[holder.ID] = t.Ticker
			id := Identity{ID: holder.ID, CompositeFIGI: f}
			if holder.CIK == "" {
				id.CIK = t.CIK
			}
			b.plan.Identity = append(b.plan.Identity, id)
		case f == "" && holder != nil && !cikDiffers:
			// No usable FIGI: the same security as the open listing.
			b.claimed[holder.ID] = t.Ticker
			b.counts["identity_unverified"]++
			if holder.CIK == "" && t.CIK != "" {
				b.plan.Identity = append(b.plan.Identity, Identity{ID: holder.ID, CIK: t.CIK})
			}
		default:
			// Rule 3 or a CIK change: a new security. A holder of the
			// ticker loses it: ticker reuse.
			if holder != nil {
				b.closed[holder.ID] = true
				b.counts["reused"]++
			}
			// A changed CIK is evidence of a different company: that new
			// security is verified. Any other one without a FIGI is not.
			if f == "" && !cikDiffers {
				b.counts["identity_unverified"]++
			}
			news = append(news, t)
		}
	}
	return news
}

// legacyReturns handles a ticker that no security holds open: a recently
// delisted legacy security (no FIGI, so rule 1 cannot find it) whose last
// ticker this is comes back, unless its CIK differs. fin sync matched such
// returns by ticker alone. f is the ticker's usable FIGI.
func (b *planner) legacyReturns(t vendors.MassiveTicker, f string) bool {
	returning := b.legacyByLast[t.Ticker]
	if b.byTicker[t.Ticker] != nil || returning == nil || b.claimed[returning.ID] != "" {
		return false
	}
	if returning.CIK != "" && t.CIK != "" && returning.CIK != t.CIK {
		return false
	}
	b.claimed[returning.ID] = t.Ticker
	id := Identity{ID: returning.ID, CompositeFIGI: f}
	if returning.CIK == "" {
		id.CIK = t.CIK
	}
	if id.CompositeFIGI != "" || id.CIK != "" {
		b.plan.Identity = append(b.plan.Identity, id)
	}
	if f == "" {
		b.counts["identity_unverified"]++
	}
	return true
}

// closeTakenTickers: a ticker claimed by one security cannot stay open for
// another. After a FIGI-matched rename to X, X's previous holder loses it.
func (b *planner) closeTakenTickers() {
	for id, ticker := range b.claimed {
		holder := b.byTicker[ticker]
		if holder != nil && holder.ID != id && b.claimed[holder.ID] == "" && !b.closed[holder.ID] {
			b.closed[holder.ID] = true
			b.counts["reused"]++
		}
	}
}

// planRenames: claimed securities whose open ticker differs are renamed, or
// return when they had none.
func (b *planner) planRenames() {
	for id, ticker := range b.claimed {
		k := b.byID[id]
		if k.OpenTicker == ticker {
			continue
		}
		b.plan.Rename = append(b.plan.Rename, Rename{ID: id, From: k.OpenTicker, To: ticker})
		if k.OpenTicker == "" {
			b.counts["returned"]++
		} else {
			b.counts["renamed"]++
		}
	}
}

// planNewSecurities creates only those in the target universe (fin sync's
// rule): on Massive and tradable on Alpaca.
func (b *planner) planNewSecurities(news []vendors.MassiveTicker) {
	for _, t := range news {
		if !b.tradable[t.Ticker] {
			continue
		}
		b.plan.New = append(b.plan.New, NewSecurity{
			Ticker: t.Ticker, Name: t.Name, Kind: vendors.KindOfType[t.Type],
			CompositeFIGI: b.usableFIGI(t.Ticker), CIK: t.CIK, ShareClassFIGI: t.ShareClassFIGI,
			MIC: t.PrimaryExchange, AlpacaExchange: b.onAlpaca[t.Ticker],
		})
	}
}

// planDepartures decides, per security and after identity, who is delisted,
// deactivated or reactivated.
func (b *planner) planDepartures() {
	p := &b.plan
	for i := range b.in.Known {
		k := &b.in.Known[i]
		if ticker, ok := b.claimed[k.ID]; ok {
			// On Massive: in the universe exactly when tradable on Alpaca.
			want := b.tradable[ticker]
			switch {
			case want && !k.InUniverse:
				p.Reactivate = append(p.Reactivate, k.ID)
			case !want && k.InUniverse:
				p.Deactivate = append(p.Deactivate, k.ID)
			}
			continue
		}
		if k.OpenTicker == "" {
			continue // already delisted, and not back
		}
		_, alpacaHas := b.onAlpaca[k.OpenTicker]
		if b.closed[k.ID] || !alpacaHas {
			// Gone from both vendors, or its ticker now belongs to another
			// security: the listing ends.
			p.Close = append(p.Close, k.ID)
			if !b.closed[k.ID] {
				b.counts["delisted"]++
			}
			continue
		}
		if k.InUniverse {
			p.Deactivate = append(p.Deactivate, k.ID) // on Alpaca only
		}
	}
}

// finish sorts the plan, so that it does not depend on map order, and totals
// the counts.
func (b *planner) finish() Plan {
	p := b.plan
	sortIDs(p.Close)
	sortIDs(p.Deactivate)
	sortIDs(p.Reactivate)
	sort.Slice(p.Rename, func(i, j int) bool { return p.Rename[i].To < p.Rename[j].To })
	sort.Slice(p.Identity, func(i, j int) bool { return p.Identity[i].ID < p.Identity[j].ID })
	b.counts["identity_recorded"] = len(p.Identity)
	b.counts["added"] = len(p.New)
	b.counts["deactivated"] = len(p.Deactivate)
	b.counts["reactivated"] = len(p.Reactivate)
	return p
}

// truncated is design D7's check: an empty vendor list, or one smaller than
// fraction of the current universe, is a truncated response.
func truncated(massive, alpaca, universe int, fraction float64) string {
	for _, v := range []struct {
		name string
		n    int
	}{{"Massive", massive}, {"Alpaca", alpaca}} {
		if v.n == 0 {
			return fmt.Sprintf("%s returned no tickers", v.name)
		}
		if float64(v.n) < fraction*float64(universe) {
			return fmt.Sprintf("%s returned %d tickers, fewer than %.0f%% of the universe's %d",
				v.name, v.n, fraction*100, universe)
		}
	}
	return ""
}

func sortIDs(ids []int64) { sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] }) }
