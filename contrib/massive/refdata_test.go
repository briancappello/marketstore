package main

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alpacahq/marketstore/v4/refdata"
	"github.com/alpacahq/marketstore/v4/refdata/refdatatest"
)

// seedUniverse adds the massive data vendor and three securities: two in the
// universe (one with a listing date) and one delisted.
func seedUniverse(t *testing.T, dsn string) {
	t.Helper()
	_, err := refdatatest.Open(t, dsn).Exec(`
		INSERT INTO market.currency (id, iso_code, iso_name) VALUES (1, 'USD', 'United States dollar');
		INSERT INTO market.country (id, iso_code, iso_code3, iso_name, currency_id) VALUES (1, 'US', 'USA', 'United States', 1);
		INSERT INTO market.exchange (id, abbrev, name) VALUES (1, 'NYSE', 'New York Stock Exchange');
		INSERT INTO market.market (id, abbrev, name, country_id, exchange_id) VALUES (1, 'NYSE', 'NYSE', 1, 1);
		INSERT INTO market.data_vendor (id, key, name, priority) VALUES (1, 'massive', 'Massive', 1);
		INSERT INTO market.security (id, kind, name, in_universe, market_id, first_listed) VALUES
			(11, 'equity', 'Coinbase', true, 1, '2021-04-14'),
			(12, 'etf', 'SPDR S&P 500', true, 1, NULL),
			(13, 'equity', 'Gone', false, 1, NULL);
		INSERT INTO market.security_listing (security_id, ticker, valid_from, valid_to) VALUES
			(11, 'COIN', '2021-04-14', NULL),
			(12, 'SPY', NULL, NULL),
			(13, 'GONE', NULL, '2026-08-02');`)
	require.NoError(t, err)
}

func useStore(t *testing.T, dsn string) *refdata.Store {
	t.Helper()
	s, err := refdata.Open(context.Background(), dsn, false)
	require.NoError(t, err)
	refdata.SetDefault(s)
	t.Cleanup(func() {
		refdata.SetDefault(nil)
		s.Close()
	})
	return s
}

// Not parallel: refdata.Default() is process-wide, and the parallel tests of
// this package expect it unset.
func TestNewBgWorkerTakesTheUniverseFromTheReferenceData(t *testing.T) {
	dsn := refdatatest.NewMigratedDatabase(t)
	seedUniverse(t, dsn)
	useStore(t, dsn)

	w, err := NewBgWorker(map[string]interface{}{
		"api_key": "test-key",
		"symbols": []string{"IGNORED"}, // the universe takes precedence
	})
	require.NoError(t, err)
	mf := w.(*MassiveFetcher)

	assert.Equal(t, []string{"COIN", "SPY"}, mf.config.Symbols)
	require.Len(t, mf.config.SymbolInfos, 2)
	coin := mf.config.SymbolInfos[0]
	assert.Equal(t, int64(11), coin.ID, "the security id keys coverage")
	require.NotNil(t, coin.ListingDate)
	assert.Equal(t, time.Date(2021, 4, 14, 0, 0, 0, 0, time.UTC), *coin.ListingDate)
	assert.Nil(t, mf.config.SymbolInfos[1].ListingDate)
	require.NotNil(t, mf.coverage)
	assert.True(t, mf.coverage.Tracks("1Min"))
}

func TestNewBgWorkerRefusesAnEmptyUniverse(t *testing.T) {
	dsn := refdatatest.NewMigratedDatabase(t)
	useStore(t, dsn)

	_, err := NewBgWorker(map[string]interface{}{"api_key": "test-key"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "the universe is empty")
}

func TestStaticSymbolsHaveNoCoverage(t *testing.T) {
	w, err := NewBgWorker(map[string]interface{}{"api_key": "test-key", "symbols": []string{"AAPL"}})
	require.NoError(t, err)
	assert.Nil(t, w.(*MassiveFetcher).coverage, "a nil interface, not a typed nil")
}

func TestCoverageIsRecordedForTheSecurity(t *testing.T) {
	// The massive plugin's coverage store writes market.security_vendor_coverage
	// for the security id the universe gave the symbol.
	dsn := refdatatest.NewMigratedDatabase(t)
	seedUniverse(t, dsn)
	s := useStore(t, dsn)
	ctx := context.Background()

	w, err := NewBgWorker(map[string]interface{}{"api_key": "test-key"})
	require.NoError(t, err)
	mf := w.(*MassiveFetcher)
	coin := mf.config.SymbolInfos[0]

	end := time.Date(2026, 11, 27, 21, 0, 0, 0, time.UTC)
	require.NoError(t, mf.coverage.ExtendNewest(ctx, coin.ID, "1Min", end))
	require.NoError(t, mf.coverage.ExtendOldest(ctx, coin.ID, "1D", *coin.ListingDate))

	var securityID int64
	var minutelyNewest, dailyOldest time.Time
	require.NoError(t, refdatatest.Open(t, dsn).QueryRow(`
		SELECT cov.security_id, cov.minutely_newest, cov.daily_oldest
		FROM market.security_vendor_coverage cov
		JOIN market.data_vendor v ON v.id = cov.data_vendor_id AND v.key = 'massive'`).
		Scan(&securityID, &minutelyNewest, &dailyOldest))
	assert.Equal(t, int64(11), securityID)
	assert.True(t, minutelyNewest.Equal(end))
	assert.True(t, dailyOldest.Equal(*coin.ListingDate))

	win, err := s.Coverage(coverageVendor).Read(ctx, coin.ID, "1Min")
	require.NoError(t, err)
	assert.True(t, win.Newest.Equal(end))
}
