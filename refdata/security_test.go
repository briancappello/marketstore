package refdata_test

import (
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alpacahq/marketstore/v4/refdata"
	"github.com/alpacahq/marketstore/v4/refdata/refdatatest"
)

// migrated returns a fresh database at the latest schema, as the owner role,
// with one market to attach securities to.
func migrated(t *testing.T) *sql.DB {
	t.Helper()
	_, db := migratedDSN(t)
	return db
}

// migratedDSN is migrated, with the owner's DSN.
func migratedDSN(t *testing.T) (string, *sql.DB) {
	t.Helper()
	dsn := refdatatest.NewDatabase(t)
	roles(t, refdatatest.Open(t, dsn))
	require.NoError(t, bootstrapAndMigrate(t, dsn))
	db := refdatatest.Open(t, refdatatest.AsRole(t, dsn, refdata.OwnerRole))
	_, err := db.Exec(`
		INSERT INTO market.currency (id, iso_code, iso_name) VALUES (1, 'USD', 'United States dollar');
		INSERT INTO market.country (id, iso_code, iso_code3, iso_name, currency_id) VALUES (1, 'US', 'USA', 'United States', 1);
		INSERT INTO market.exchange (id, abbrev, name) VALUES (1, 'NYSE', 'New York Stock Exchange');
		INSERT INTO market.market (id, abbrev, name, country_id, exchange_id) VALUES (1, 'NYSE', 'NYSE', 1, 1);`)
	require.NoError(t, err)
	return refdatatest.AsRole(t, dsn, refdata.OwnerRole), db
}

func security(t *testing.T, db *sql.DB, id int, kind string, inUniverse bool) {
	t.Helper()
	_, err := db.Exec(`INSERT INTO market.security (id, kind, name, in_universe, market_id)
		OVERRIDING SYSTEM VALUE VALUES ($1, $2, 'name', $3, 1)`, id, kind, inUniverse)
	require.NoError(t, err)
}

func listing(db *sql.DB, securityID int, ticker string, validTo any) error {
	_, err := db.Exec(`INSERT INTO market.security_listing (security_id, ticker, valid_from, valid_to)
		VALUES ($1, $2, '2020-01-02', $3)`, securityID, ticker, validTo)
	return err
}

func TestTwoSecuritiesCannotHoldOneOpenTicker(t *testing.T) {
	db := migrated(t)
	security(t, db, 1, "equity", true)
	security(t, db, 2, "equity", true)
	require.NoError(t, listing(db, 1, "XYZ", nil))

	err := listing(db, 2, "XYZ", nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "ux_security_listing_open_ticker")

	// Once the first listing has ended, the ticker can be reused.
	_, err = db.Exec("UPDATE market.security_listing SET valid_to = '2026-11-28' WHERE security_id = 1")
	require.NoError(t, err)
	require.NoError(t, listing(db, 2, "XYZ", nil))
}

func TestOneSecurityCannotHoldTwoOpenTickers(t *testing.T) {
	db := migrated(t)
	security(t, db, 1, "equity", true)
	require.NoError(t, listing(db, 1, "FB", nil))

	err := listing(db, 1, "META", nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "ux_security_listing_open_security")

	// Past (ended) listings beside the open one are allowed: its history.
	require.NoError(t, listing(db, 1, "FB-OLD", "2021-05-18"))
}

func TestTheUniverseIsOpenListingsOfSecuritiesInTheUniverse(t *testing.T) {
	db := migrated(t)
	security(t, db, 1, "equity", true)  // listed: in
	security(t, db, 2, "etf", false)    // deactivated: out
	security(t, db, 3, "equity", false) // delisted: out
	require.NoError(t, listing(db, 1, "AAA", nil))
	require.NoError(t, listing(db, 2, "BBB", nil))
	require.NoError(t, listing(db, 3, "CCC", "2026-11-28"))

	rows, err := db.Query("SELECT ticker FROM market.universe ORDER BY ticker")
	require.NoError(t, err)
	defer rows.Close()
	var tickers []string
	for rows.Next() {
		var s string
		require.NoError(t, rows.Scan(&s))
		tickers = append(tickers, s)
	}
	assert.Equal(t, []string{"AAA"}, tickers)
}

func TestSecurityKindAndClassificationSourceAreChecked(t *testing.T) {
	db := migrated(t)
	_, err := db.Exec(`INSERT INTO market.security (kind, name, in_universe, market_id) VALUES ('Equity', 'x', true, 1)`)
	assert.ErrorContains(t, err, "ck_security_kind")

	security(t, db, 1, "equity", true)
	_, err = db.Exec(`INSERT INTO market.classification (security_id, source) VALUES (1, 'sic')`)
	assert.ErrorContains(t, err, "ck_classification_source")
	_, err = db.Exec(`INSERT INTO market.classification (security_id, source) VALUES (1, 'inferred_sic')`)
	assert.NoError(t, err)
}
