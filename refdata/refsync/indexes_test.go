package refsync

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alpacahq/marketstore/v4/refdata/vendors"
)

func indexDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	p := pool(t)
	_, err := p.Exec(context.Background(), `
		INSERT INTO market.currency (id, iso_code, iso_name) VALUES (1, 'USD', 'United States dollar');
		INSERT INTO market.country (id, iso_code, iso_code3, iso_name, currency_id) VALUES (1, 'US', 'USA', 'United States', 1);
		INSERT INTO market.exchange (id, abbrev, name) VALUES (1, 'NYSE', 'NYSE');
		INSERT INTO market.market (id, abbrev, name, country_id, exchange_id) VALUES (1, 'NYSE', 'NYSE', 1, 1);
		INSERT INTO market.security (id, kind, name, in_universe, market_id) VALUES
			(1, 'equity', 'A', true, 1), (2, 'equity', 'B', true, 1), (3, 'equity', 'C', true, 1), (4, 'equity', 'D', true, 1);
		INSERT INTO market.security_listing (security_id, ticker) VALUES (1, 'AAA'), (2, 'BBB'), (3, 'CCC'), (4, 'DDD');`)
	require.NoError(t, err)
	return p
}

func source(ticker string, tickers ...string) vendors.IndexSource {
	return vendors.IndexSource{Ticker: ticker, Name: ticker + " index", URL: "https://example/" + ticker,
		Fetch: func(context.Context) ([]string, error) { return tickers, nil }}
}

type membership struct {
	Security int64
	From     time.Time
	To       *time.Time
}

func memberships(t *testing.T, p *pgxpool.Pool, index string) []membership {
	t.Helper()
	rows, err := p.Query(context.Background(), `
		SELECT m.security_id, m.valid_from, m.valid_to FROM market.index_membership m
		JOIN market.index i ON i.id = m.index_id WHERE i.ticker = $1 ORDER BY 1, 2`, index)
	require.NoError(t, err)
	defer rows.Close()
	var out []membership
	for rows.Next() {
		var m membership
		require.NoError(t, rows.Scan(&m.Security, &m.From, &m.To))
		out = append(out, m)
	}
	return out
}

var (
	day1 = time.Date(2026, 11, 27, 6, 0, 0, 0, time.UTC)
	day2 = time.Date(2026, 11, 30, 6, 0, 0, 0, time.UTC)
)

func date(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
}

func TestAComponentIsReplaced(t *testing.T) {
	p := indexDB(t)
	ctx := context.Background()
	rep := SyncIndexes(ctx, p, []vendors.IndexSource{source("^X", "AAA", "BBB", "NOPE")}, day1, false)
	require.NoError(t, rep[0].Err)
	assert.Equal(t, IndexReport{Ticker: "^X", Members: 2, Added: 2, Unresolved: []string{"NOPE"}}, rep[0])

	rep = SyncIndexes(ctx, p, []vendors.IndexSource{source("^X", "AAA", "CCC")}, day2, false)
	require.NoError(t, rep[0].Err)
	assert.Equal(t, 1, rep[0].Added)
	assert.Equal(t, 1, rep[0].Ended)
	d2 := date(day2)
	assert.Equal(t, []membership{
		{1, date(day1), nil},
		{2, date(day1), &d2}, // BBB left: its past membership is kept
		{3, d2, nil},
	}, memberships(t, p, "^X"))

	rep = SyncIndexes(ctx, p, []vendors.IndexSource{source("^X", "AAA", "CCC")}, day2, false)
	assert.Equal(t, IndexReport{Ticker: "^X", Members: 2}, rep[0], "a rerun changes nothing")
}

func TestAFailingSourceAffectsOnlyItsIndex(t *testing.T) {
	p := indexDB(t)
	ctx := context.Background()
	SyncIndexes(ctx, p, []vendors.IndexSource{source("^DJT", "AAA", "BBB"), source("^SP500", "CCC")}, day1, false)

	broken := vendors.IndexSource{Ticker: "^DJT", Name: "Dow Jones Transportation Average", URL: vendors.DJTURL,
		Fetch: func(context.Context) ([]string, error) {
			return nil, errors.New(vendors.DJTURL + ": no table with a ticker or symbol column")
		}}
	rep := SyncIndexes(ctx, p, []vendors.IndexSource{broken, source("^SP500", "CCC", "DDD")}, day2, false)
	require.Error(t, rep[0].Err)
	assert.Contains(t, rep[0].Err.Error(), vendors.DJTURL)
	assert.Len(t, memberships(t, p, "^DJT"), 2, "unchanged")
	assert.Nil(t, memberships(t, p, "^DJT")[0].To)
	require.NoError(t, rep[1].Err)
	assert.Equal(t, 1, rep[1].Added, "the S&P 500 still syncs")
}

func TestASourceListingFarFewerMembersIsRefused(t *testing.T) {
	p := indexDB(t)
	ctx := context.Background()
	SyncIndexes(ctx, p, []vendors.IndexSource{source("^X", "AAA", "BBB", "CCC", "DDD")}, day1, false)
	rep := SyncIndexes(ctx, p, []vendors.IndexSource{source("^X", "AAA")}, day2, false)
	require.Error(t, rep[0].Err)
	assert.Contains(t, rep[0].Err.Error(), "fewer than 50%")
	for _, m := range memberships(t, p, "^X") {
		assert.Nil(t, m.To, "nothing ended")
	}
}

func TestAMemberBackTheSameDayReopens(t *testing.T) {
	p := indexDB(t)
	ctx := context.Background()
	SyncIndexes(ctx, p, []vendors.IndexSource{source("^X", "AAA", "BBB")}, day1, false)
	SyncIndexes(ctx, p, []vendors.IndexSource{source("^X", "AAA", "CCC")}, day2, false)
	rep := SyncIndexes(ctx, p, []vendors.IndexSource{source("^X", "AAA", "BBB", "CCC")}, day2, false)
	require.NoError(t, rep[0].Err, "BBB's membership ended today; valid_from is in the key")
	assert.Equal(t, []membership{{1, date(day1), nil}, {2, date(day1), nil}, {3, date(day2), nil}}, memberships(t, p, "^X"))
}

func TestADryRunReportsIndexChangesAndWritesNothing(t *testing.T) {
	p := indexDB(t)
	ctx := context.Background()
	SyncIndexes(ctx, p, []vendors.IndexSource{source("^X", "AAA", "BBB")}, day1, false)
	rep := SyncIndexes(ctx, p, []vendors.IndexSource{source("^X", "AAA", "CCC"), source("^NEW", "DDD")}, day2, true)
	require.NoError(t, rep[0].Err)
	require.NoError(t, rep[1].Err)
	assert.Equal(t, IndexReport{Ticker: "^X", Members: 2, Added: 1, Ended: 1}, rep[0])
	assert.Equal(t, IndexReport{Ticker: "^NEW", Members: 1, Added: 1}, rep[1])
	assert.Len(t, memberships(t, p, "^X"), 2)
	assert.Nil(t, memberships(t, p, "^X")[1].To, "BBB not ended")
	assert.Empty(t, memberships(t, p, "^NEW"))
}
