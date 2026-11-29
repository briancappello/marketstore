package refsync

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/alpacahq/marketstore/v4/refdata/vendors"
)

func mt(ticker, figi, cik string) vendors.MassiveTicker {
	return vendors.MassiveTicker{Ticker: ticker, Name: ticker + " Inc", Type: "CS", CompositeFIGI: figi, CIK: cik, Active: true}
}

func tradable(symbols ...string) []vendors.AlpacaAsset {
	out := make([]vendors.AlpacaAsset, len(symbols))
	for i, s := range symbols {
		out[i] = vendors.AlpacaAsset{Symbol: s, Exchange: "NASDAQ", Tradable: true}
	}
	return out
}

func build(known []Known, massive []vendors.MassiveTicker, alpaca []vendors.AlpacaAsset) Plan {
	return Build(Input{Known: known, Massive: massive, Alpaca: alpaca, MinVendorFraction: 0.5})
}

func newTickers(p Plan) []string {
	var out []string
	for _, n := range p.New {
		out = append(out, n.Ticker)
	}
	return out
}

// specs/refdata/universe-sync

func TestGoneFromBothVendorsIsDelisted(t *testing.T) {
	known := []Known{{ID: 1, CompositeFIGI: "F1", InUniverse: true, OpenTicker: "AAPL"},
		{ID: 2, CompositeFIGI: "F2", InUniverse: true, OpenTicker: "GONE"}}
	p := build(known, []vendors.MassiveTicker{mt("AAPL", "F1", "")}, tradable("AAPL"))
	assert.Equal(t, []int64{2}, p.Close)
	assert.Empty(t, p.Deactivate)
	assert.Equal(t, 1, p.Counts["delisted"])
}

func TestOnOneVendorOnlyIsDeactivated(t *testing.T) {
	known := []Known{{ID: 1, CompositeFIGI: "F1", InUniverse: true, OpenTicker: "AAPL"},
		{ID: 2, CompositeFIGI: "F2", InUniverse: true, OpenTicker: "MOFF"}, // Massive only
		{ID: 3, CompositeFIGI: "F3", InUniverse: true, OpenTicker: "AOFF"}} // Alpaca only
	alpaca := append(tradable("AAPL"), vendors.AlpacaAsset{Symbol: "AOFF", Tradable: true})
	p := build(known, []vendors.MassiveTicker{mt("AAPL", "F1", ""), mt("MOFF", "F2", "")}, alpaca)
	assert.Equal(t, []int64{2, 3}, p.Deactivate)
	assert.Empty(t, p.Close, "listings stay open")
}

func TestBackOnBothIsReactivated(t *testing.T) {
	known := []Known{{ID: 1, CompositeFIGI: "F1", InUniverse: false, OpenTicker: "BACK"}}
	p := build(known, []vendors.MassiveTicker{mt("BACK", "F1", "")}, tradable("BACK"))
	assert.Equal(t, []int64{1}, p.Reactivate)
}

func TestAnEmptyDatabaseGetsTheUniverse(t *testing.T) {
	massive := []vendors.MassiveTicker{mt("AAPL", "F1", ""), mt("MSFT", "F2", ""), mt("NOTRADE", "F3", "")}
	alpaca := append(tradable("AAPL", "MSFT"), vendors.AlpacaAsset{Symbol: "NOTRADE", Tradable: false})
	p := build(nil, massive, alpaca)
	assert.Equal(t, []string{"AAPL", "MSFT"}, newTickers(p), "Massive and tradable on Alpaca")
	assert.Equal(t, "equity", p.New[0].Kind)
	assert.Equal(t, "F1", p.New[0].CompositeFIGI)
}

func TestATruncatedListChangesNothing(t *testing.T) {
	var known []Known
	var massive []vendors.MassiveTicker
	for i := 0; i < 100; i++ {
		tk := fmt.Sprintf("T%03d", i)
		known = append(known, Known{ID: int64(i + 1), CompositeFIGI: "F" + tk, InUniverse: true, OpenTicker: tk})
		if i < 30 {
			massive = append(massive, mt(tk, "F"+tk, ""))
		}
	}
	p := Build(Input{Known: known, Massive: massive, Alpaca: tradable("T000"), MinVendorFraction: 0.9})
	assert.Contains(t, p.Aborted, "Massive returned 30 tickers")
	assert.Empty(t, p.New)
	assert.Empty(t, p.Close)
	assert.Empty(t, p.Deactivate)

	p = Build(Input{Known: known, Massive: nil, Alpaca: tradable("T000"), MinVendorFraction: 0.9})
	assert.Contains(t, p.Aborted, "Massive returned no tickers")
}

func TestALargeGenuineBacklogIsApplied(t *testing.T) {
	var known []Known
	var massive []vendors.MassiveTicker
	var alpaca []vendors.AlpacaAsset
	for i := 0; i < 1000; i++ {
		tk := fmt.Sprintf("T%04d", i)
		known = append(known, Known{ID: int64(i + 1), CompositeFIGI: "F" + tk, InUniverse: true, OpenTicker: tk})
		if i >= 351 { // 351 gone from both
			massive = append(massive, mt(tk, "F"+tk, ""))
			alpaca = append(alpaca, tradable(tk)...)
		}
	}
	// 649 of 1000 is above 0.5 of the universe; no percentage cap applies.
	p := build(known, massive, alpaca)
	assert.Empty(t, p.Aborted)
	assert.Len(t, p.Close, 351)
}

// specs/refdata/securities

func TestARecycledTicker(t *testing.T) {
	// PSNYW was A's (F1) and is now another security's (F2).
	known := []Known{{ID: 1, CompositeFIGI: "F1", InUniverse: false, OpenTicker: ""}, // delisted A
		{ID: 9, CompositeFIGI: "F9", InUniverse: true, OpenTicker: "AAPL"}}
	p := build(known, []vendors.MassiveTicker{mt("PSNYW", "F2", ""), mt("AAPL", "F9", "")}, tradable("PSNYW", "AAPL"))
	assert.Equal(t, []string{"PSNYW"}, newTickers(p))
	assert.Empty(t, p.Rename, "A is unchanged")
}

func TestARecycledTickerStillOpenForTheOldSecurity(t *testing.T) {
	known := []Known{{ID: 1, CompositeFIGI: "F1", InUniverse: true, OpenTicker: "XYZ"}}
	p := build(known, []vendors.MassiveTicker{mt("XYZ", "F2", "")}, tradable("XYZ"))
	assert.Equal(t, []int64{1}, p.Close, "the old security's listing ends first")
	assert.Equal(t, []string{"XYZ"}, newTickers(p))
	assert.Equal(t, 1, p.Counts["reused"])
}

func TestAReturningSecurity(t *testing.T) {
	known := []Known{{ID: 4837, CompositeFIGI: "BBG017H4W5K7", InUniverse: false, OpenTicker: ""}}
	p := build(known, []vendors.MassiveTicker{mt("PSNYW", "BBG017H4W5K7", "0001884082")}, tradable("PSNYW"))
	assert.Empty(t, p.New, "no new security")
	assert.Equal(t, []Rename{{ID: 4837, From: "", To: "PSNYW"}}, p.Rename, "a new open listing")
	assert.Equal(t, []int64{4837}, p.Reactivate)
	assert.Equal(t, 1, p.Counts["returned"])
}

func TestARenameIsNotADelisting(t *testing.T) {
	known := []Known{{ID: 1, CompositeFIGI: "F1", InUniverse: true, OpenTicker: "FB"}}
	p := build(known, []vendors.MassiveTicker{mt("META", "F1", "")}, tradable("META"))
	assert.Equal(t, []Rename{{ID: 1, From: "FB", To: "META"}}, p.Rename)
	assert.Empty(t, p.Close)
	assert.Empty(t, p.New)
	assert.Empty(t, p.Deactivate)
}

func TestARenameOntoATickerAnotherSecurityHolds(t *testing.T) {
	// S1 (F1) is now X; X was S2's, which Massive no longer lists.
	known := []Known{{ID: 1, CompositeFIGI: "F1", InUniverse: true, OpenTicker: "OLD"},
		{ID: 2, CompositeFIGI: "F2", InUniverse: true, OpenTicker: "X"}}
	p := build(known, []vendors.MassiveTicker{mt("X", "F1", "")}, tradable("X"))
	assert.Equal(t, []Rename{{ID: 1, From: "OLD", To: "X"}}, p.Rename)
	assert.Equal(t, []int64{2}, p.Close, "X cannot stay open for S2")
}

func TestFIGIFromOpenFIGI(t *testing.T) {
	known := []Known{{ID: 1, InUniverse: true, OpenTicker: "ACGL", CIK: "0000947484"}}
	p := Build(Input{Known: known, Massive: []vendors.MassiveTicker{mt("ACGL", "", "0000947484")},
		OpenFIGI: map[string]string{"ACGL": "BBG000HXNN20"}, Alpaca: tradable("ACGL"), MinVendorFraction: 0.5})
	assert.Equal(t, []Identity{{ID: 1, CompositeFIGI: "BBG000HXNN20"}}, p.Identity)
	assert.Empty(t, p.New)
	assert.Zero(t, p.Counts["identity_unverified"])
}

func TestAFIGIMissingForADay(t *testing.T) {
	known := []Known{{ID: 1, CompositeFIGI: "F1", CIK: "C1", InUniverse: true, OpenTicker: "XYZ"}}
	p := build(known, []vendors.MassiveTicker{mt("XYZ", "", "C1")}, tradable("XYZ"))
	assert.Empty(t, p.New)
	assert.Empty(t, p.Close)
	assert.Equal(t, 1, p.Counts["identity_unverified"])
}

func TestARecycledTickerWithoutAFIGI(t *testing.T) {
	known := []Known{{ID: 1, CIK: "C1", InUniverse: true, OpenTicker: "XYZ"}}
	p := build(known, []vendors.MassiveTicker{mt("XYZ", "", "C2")}, tradable("XYZ"))
	assert.Equal(t, []int64{1}, p.Close)
	assert.Equal(t, []string{"XYZ"}, newTickers(p))
	assert.Equal(t, "C2", p.New[0].CIK)
}

func TestOpenFIGIDownFallsBackToCIK(t *testing.T) {
	// No OpenFIGI answers at all: the legacy rows match by ticker and CIK.
	known := []Known{{ID: 1, CIK: "C1", InUniverse: true, OpenTicker: "AAA"},
		{ID: 2, CIK: "C2", InUniverse: true, OpenTicker: "BBB"}}
	p := build(known, []vendors.MassiveTicker{mt("AAA", "", "C1"), mt("BBB", "", "C3")}, tradable("AAA", "BBB"))
	assert.Equal(t, 1, p.Counts["identity_unverified"], "AAA only: BBB's changed CIK is evidence")
	assert.Equal(t, []int64{2}, p.Close, "BBB's CIK changed: reuse")
	assert.Equal(t, []string{"BBB"}, newTickers(p))
}

func TestAFIGICollision(t *testing.T) {
	known := []Known{{ID: 1, CompositeFIGI: "F1", InUniverse: true, OpenTicker: "ABC"},
		{ID: 2, InUniverse: true, OpenTicker: "ABCW"}}
	p := build(known, []vendors.MassiveTicker{mt("ABC", "F1", ""), mt("ABCW", "F1", "")}, tradable("ABC", "ABCW"))
	assert.Equal(t, 2, p.Counts["figi_collision"])
	assert.Empty(t, p.Rename, "no rename back and forth")
	assert.Empty(t, p.New)
	assert.Empty(t, p.Identity, "the colliding FIGI is not recorded")
}

func TestLegacyRowsGetTheirFIGIAndCIK(t *testing.T) {
	known := []Known{{ID: 1, InUniverse: true, OpenTicker: "AAPL"}}
	p := build(known, []vendors.MassiveTicker{mt("AAPL", "BBG000B9XRY4", "0000320193")}, tradable("AAPL"))
	assert.Equal(t, []Identity{{ID: 1, CompositeFIGI: "BBG000B9XRY4", CIK: "0000320193"}}, p.Identity)
}

func TestALegacyDelistedSecurityReturns(t *testing.T) {
	// taichi's PSNYW: delisted in August as security 4837, with no FIGI or
	// CIK recorded (a legacy row); Massive lists it again.
	known := []Known{{ID: 4837, InUniverse: false, LastTicker: "PSNYW"}}
	p := build(known, []vendors.MassiveTicker{mt("PSNYW", "BBG017H4W5K7", "0001884082")}, tradable("PSNYW"))
	assert.Empty(t, p.New, "no duplicate security")
	assert.Equal(t, []Rename{{ID: 4837, From: "", To: "PSNYW"}}, p.Rename)
	assert.Equal(t, []int64{4837}, p.Reactivate)
	assert.Equal(t, []Identity{{ID: 4837, CompositeFIGI: "BBG017H4W5K7", CIK: "0001884082"}}, p.Identity)
}

func TestALegacyDelistedTickerReusedByAnotherCompany(t *testing.T) {
	known := []Known{{ID: 1, CIK: "C1", LastTicker: "XYZ"}}
	p := build(known, []vendors.MassiveTicker{mt("XYZ", "F2", "C2")}, tradable("XYZ"))
	assert.Equal(t, []string{"XYZ"}, newTickers(p), "the CIK differs: a new security")
	assert.Empty(t, p.Rename)
}

func TestTwoLegacySecuritiesWithTheSameLastTickerAreAmbiguous(t *testing.T) {
	known := []Known{{ID: 1, LastTicker: "XYZ"}, {ID: 2, LastTicker: "XYZ"}}
	p := build(known, []vendors.MassiveTicker{mt("XYZ", "F2", "C2")}, tradable("XYZ"))
	assert.Equal(t, []string{"XYZ"}, newTickers(p))
	assert.Empty(t, p.Rename)
}

func TestADelistedSecurityWithAFIGIReturnsOnlyByItsFIGI(t *testing.T) {
	// Not legacy: it has a FIGI, and the ticker's new FIGI is another one.
	known := []Known{{ID: 1, CompositeFIGI: "F1", LastTicker: "XYZ"}}
	p := build(known, []vendors.MassiveTicker{mt("XYZ", "F2", "")}, tradable("XYZ"))
	assert.Equal(t, []string{"XYZ"}, newTickers(p))
}

// A legacy security never gets a FIGI, because the vendors no longer list it.
// Long after its delisting, its ticker belongs to whoever lists under it.
func TestALegacyReturnAfterAYearIsANewSecurity(t *testing.T) {
	today := time.Date(2028, 3, 1, 0, 0, 0, 0, time.UTC)
	massive := []vendors.MassiveTicker{mt("OLDCO", "F9", "C9")}
	plan := func(ended time.Time) Plan {
		return Build(Input{
			Known:   []Known{{ID: 7, LastTicker: "OLDCO", LastEnded: ended}},
			Massive: massive, Alpaca: tradable("OLDCO"), MinVendorFraction: 0.5, Today: today,
		})
	}

	p := plan(time.Date(2026, 8, 2, 0, 0, 0, 0, time.UTC)) // 19 months ago
	assert.Equal(t, []string{"OLDCO"}, newTickers(p), "a new security")
	assert.Empty(t, p.Rename, "the old one is not revived")
	assert.Empty(t, p.Identity)

	p = plan(time.Date(2027, 11, 28, 0, 0, 0, 0, time.UTC)) // 3 months ago
	assert.Empty(t, p.New)
	assert.Equal(t, []Rename{{ID: 7, From: "", To: "OLDCO"}}, p.Rename, "a recent delisting still returns")
}

func TestANewSecurityWithoutAFIGIIsUnverified(t *testing.T) {
	p := build(nil, []vendors.MassiveTicker{mt("NOFIGI", "", "C1")}, tradable("NOFIGI"))
	assert.Equal(t, []string{"NOFIGI"}, newTickers(p))
	assert.Equal(t, 1, p.Counts["identity_unverified"])
}
