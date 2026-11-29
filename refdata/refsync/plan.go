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

	byID := map[int64]*Known{}
	byFIGI := map[string]*Known{}
	byTicker := map[string]*Known{}
	// Legacy securities (no FIGI) delisted within legacyReturnWindow, by
	// their last ticker; nil when several share one, which is too ambiguous
	// to match.
	legacyByLast := map[string]*Known{}
	recent := func(k *Known) bool {
		return in.Today.IsZero() || k.LastEnded.IsZero() || in.Today.Sub(k.LastEnded) <= legacyReturnWindow
	}
	for i := range in.Known {
		k := &in.Known[i]
		if k.OpenTicker == "" && k.LastTicker != "" && k.CompositeFIGI == "" && recent(k) {
			if _, dup := legacyByLast[k.LastTicker]; dup {
				legacyByLast[k.LastTicker] = nil
			} else {
				legacyByLast[k.LastTicker] = k
			}
		}
		byID[k.ID] = k
		if k.CompositeFIGI != "" {
			byFIGI[k.CompositeFIGI] = k
		}
		if k.OpenTicker != "" {
			byTicker[k.OpenTicker] = k
		}
	}
	tradable := map[string]bool{}
	onAlpaca := map[string]string{} // symbol -> exchange
	for _, a := range in.Alpaca {
		onAlpaca[a.Symbol] = a.Exchange
		if a.Tradable {
			tradable[a.Symbol] = true
		}
	}

	massive := append([]vendors.MassiveTicker(nil), in.Massive...)
	sort.Slice(massive, func(i, j int) bool { return massive[i].Ticker < massive[j].Ticker })

	// Effective FIGI, and FIGIs effective for more than one ticker.
	figiOf := map[string]string{}
	uses := map[string]int{}
	for _, t := range massive {
		f := t.CompositeFIGI
		if f == "" {
			f = in.OpenFIGI[t.Ticker]
		}
		if f != "" {
			figiOf[t.Ticker] = f
			uses[f]++
		}
	}
	usable := func(t string) string {
		f := figiOf[t]
		if f == "" || uses[f] > 1 {
			return ""
		}
		return f
	}

	p := Plan{Counts: counts}
	claimed := map[int64]string{} // security -> the Massive ticker it now holds
	closed := map[int64]bool{}
	var unresolved []vendors.MassiveTicker

	// Pass 1: FIGI matches (rule 1). They win over ticker matches.
	for _, t := range massive {
		if uses[figiOf[t.Ticker]] > 1 {
			counts["figi_collision"]++
		}
		f := usable(t.Ticker)
		k := byFIGI[f]
		if f == "" || k == nil || claimed[k.ID] != "" {
			unresolved = append(unresolved, t)
			continue
		}
		claimed[k.ID] = t.Ticker
		if k.CIK == "" && t.CIK != "" {
			p.Identity = append(p.Identity, Identity{ID: k.ID, CIK: t.CIK})
		}
	}

	// Pass 2: the rest, by the ticker's open listing (rule 2, the CIK rule)
	// or as new securities (rule 3).
	var news []vendors.MassiveTicker
	for _, t := range unresolved {
		f := usable(t.Ticker)
		holder := byTicker[t.Ticker]
		if holder != nil && claimed[holder.ID] != "" {
			holder = nil // already claimed by a FIGI under another ticker
		}
		// No open holder: a recently delisted legacy security (no FIGI, so
		// rule 1 cannot find it) whose last ticker this is comes back, unless
		// its CIK differs. fin sync matched such returns by ticker alone.
		if returning := legacyByLast[t.Ticker]; byTicker[t.Ticker] == nil && returning != nil &&
			claimed[returning.ID] == "" && !(returning.CIK != "" && t.CIK != "" && returning.CIK != t.CIK) {
			claimed[returning.ID] = t.Ticker
			id := Identity{ID: returning.ID, CompositeFIGI: f}
			if returning.CIK == "" {
				id.CIK = t.CIK
			}
			if id.CompositeFIGI != "" || id.CIK != "" {
				p.Identity = append(p.Identity, id)
			}
			if f == "" {
				counts["identity_unverified"]++
			}
			continue
		}
		cikDiffers := holder != nil && holder.CIK != "" && t.CIK != "" && holder.CIK != t.CIK

		switch {
		case f != "" && holder != nil && holder.CompositeFIGI == "" && !cikDiffers:
			// Rule 2: a legacy row without a FIGI; record it.
			claimed[holder.ID] = t.Ticker
			id := Identity{ID: holder.ID, CompositeFIGI: f}
			if holder.CIK == "" {
				id.CIK = t.CIK
			}
			p.Identity = append(p.Identity, id)
		case f == "" && holder != nil && !cikDiffers:
			// No usable FIGI: the same security as the open listing.
			claimed[holder.ID] = t.Ticker
			counts["identity_unverified"]++
			if holder.CIK == "" && t.CIK != "" {
				p.Identity = append(p.Identity, Identity{ID: holder.ID, CIK: t.CIK})
			}
		default:
			// Rule 3 or a CIK change: a new security. A holder of the
			// ticker loses it: ticker reuse.
			if holder != nil {
				closed[holder.ID] = true
				counts["reused"]++
			}
			// A changed CIK is evidence of a different company: that new
			// security is verified. Any other one without a FIGI is not.
			if f == "" && !cikDiffers {
				counts["identity_unverified"]++
			}
			news = append(news, t)
		}
	}

	// A ticker claimed by one security cannot stay open for another: after
	// a FIGI-matched rename to X, X's previous holder loses it.
	for id, ticker := range claimed {
		if holder := byTicker[ticker]; holder != nil && holder.ID != id && claimed[holder.ID] == "" && !closed[holder.ID] {
			closed[holder.ID] = true
			counts["reused"]++
		}
	}

	// Renames and returns: claimed securities whose open ticker differs.
	for id, ticker := range claimed {
		k := byID[id]
		if k.OpenTicker != ticker {
			p.Rename = append(p.Rename, Rename{ID: id, From: k.OpenTicker, To: ticker})
			if k.OpenTicker == "" {
				counts["returned"]++
			} else {
				counts["renamed"]++
			}
		}
	}

	// New securities: only those in the target universe (fin sync's rule).
	for _, t := range news {
		if !tradable[t.Ticker] {
			continue
		}
		f := usable(t.Ticker)
		p.New = append(p.New, NewSecurity{
			Ticker: t.Ticker, Name: t.Name, Kind: vendors.KindOfType[t.Type],
			CompositeFIGI: f, CIK: t.CIK, ShareClassFIGI: t.ShareClassFIGI,
			MIC: t.PrimaryExchange, AlpacaExchange: onAlpaca[t.Ticker],
		})
	}

	// Delisting and deactivation, per security, after identity.
	for i := range in.Known {
		k := &in.Known[i]
		if ticker, ok := claimed[k.ID]; ok {
			want := tradable[ticker]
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
		_, alpacaHas := onAlpaca[k.OpenTicker]
		if closed[k.ID] || !alpacaHas {
			// Gone from both vendors, or its ticker now belongs to another
			// security: the listing ends.
			p.Close = append(p.Close, k.ID)
			if !closed[k.ID] {
				counts["delisted"]++
			}
			continue
		}
		if k.InUniverse {
			p.Deactivate = append(p.Deactivate, k.ID) // on Alpaca only
		}
	}

	sortIDs(p.Close)
	sortIDs(p.Deactivate)
	sortIDs(p.Reactivate)
	sort.Slice(p.Rename, func(i, j int) bool { return p.Rename[i].To < p.Rename[j].To })
	sort.Slice(p.Identity, func(i, j int) bool { return p.Identity[i].ID < p.Identity[j].ID })
	counts["identity_recorded"] = len(p.Identity)
	counts["added"] = len(p.New)
	counts["deactivated"] = len(p.Deactivate)
	counts["reactivated"] = len(p.Reactivate)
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
