package refsync

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alpacahq/marketstore/v4/refdata/vendors"
)

// Ported from fin's tests/test_classification.py.

func TestModalMapKeepsOnlyWellSupportedKeys(t *testing.T) {
	var pairs [][2]string
	add := func(k, v string, n int) {
		for i := 0; i < n; i++ {
			pairs = append(pairs, [2]string{k, v})
		}
	}
	add("7372", "Technology", 4)
	add("7372", "Industrials", 1)
	add("1000", "Energy", 2)
	add("2834", "Healthcare", 2)
	add("2834", "Financial Services", 2)
	assert.Equal(t, map[string]string{"7372": "Technology"}, modalMap(pairs), "1000: too few; 2834: no majority")
}

func TestYahooFirstThenSICThenNasdaqIndustry(t *testing.T) {
	sw := []string{"SW0", "SW1", "SW2", "SW3"}
	tickers := append(append([]string{}, sw...), "NEWSW", "BANKISH", "NOTHING", "STALE")
	yahoo := map[string]SectorIndustry{}
	sic := map[string]string{"NEWSW": "7372"}
	nasdaq := map[string]string{"BANKISH": "Computer Software"}
	for _, s := range sw {
		yahoo[s] = SectorIndustry{"Technology", "Software - Application"}
		sic[s] = "7372"
		nasdaq[s] = "Computer Software"
	}
	current := map[string]Classification{"STALE": {Sector: "Finance", Industry: "Major Banks"}} // Nasdaq-era row

	got := Classify(tickers, yahoo, nil, sic, nasdaq, current)
	assert.Equal(t, Classification{"Technology", "Software - Application", SourceYahoo}, got["SW0"])
	assert.Equal(t, Classification{"Technology", "", SourceInferredSIC}, got["NEWSW"])
	assert.Equal(t, Classification{"Technology", "", SourceInferredNasdaq}, got["BANKISH"])
	assert.Equal(t, Classification{}, got["NOTHING"])
	assert.Equal(t, Classification{}, got["STALE"], "an old non-Yahoo sector must not survive")
}

func TestAFailedFetchKeepsAYahooClassification(t *testing.T) {
	kept := Classification{"Technology", "Semiconductors", SourceYahoo}
	got := Classify([]string{"NVDA"}, nil, map[string]bool{"NVDA": true}, nil, nil, map[string]Classification{"NVDA": kept})
	assert.Equal(t, kept, got["NVDA"])

	// Not a failure: Yahoo now has no sector for it, so it is not kept.
	got = Classify([]string{"NVDA"}, nil, nil, nil, nil, map[string]Classification{"NVDA": kept})
	assert.Equal(t, Classification{}, got["NVDA"])
}

// classifyDB seeds the universe: JPM and NVDA (equities, listed), DEAD (an
// equity delisted with a pre-Yahoo classification) and OLDY (delisted, Yahoo
// classified), and the old scheme's sectors.
func classifyDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	p := pool(t)
	_, err := p.Exec(context.Background(), `
		INSERT INTO market.currency (id, iso_code, iso_name) VALUES (1, 'USD', 'United States dollar');
		INSERT INTO market.country (id, iso_code, iso_code3, iso_name, currency_id) VALUES (1, 'US', 'USA', 'United States', 1);
		INSERT INTO market.exchange (id, abbrev, name) VALUES (1, 'NYSE', 'NYSE');
		INSERT INTO market.market (id, abbrev, name, country_id, exchange_id) VALUES (1, 'NYSE', 'NYSE', 1, 1);
		INSERT INTO market.sector (id, name) VALUES (1, 'Finance'), (2, 'Utilities'), (3, 'Technology');
		INSERT INTO market.industry (id, name, sector_id) VALUES (1, 'Major Banks', 1), (2, 'Utilities - Regulated', 2), (3, 'Semiconductors', 3);
		INSERT INTO market.security (id, kind, name, in_universe, market_id) VALUES
			(1, 'equity', 'JPMorgan', true, 1), (2, 'equity', 'NVIDIA', true, 1),
			(3, 'equity', 'Dead Co', false, 1), (4, 'equity', 'Old Utility', false, 1);
		INSERT INTO market.security_listing (security_id, ticker, valid_to) VALUES
			(1, 'JPM', NULL), (2, 'NVDA', NULL), (3, 'DEAD', '2026-08-02'), (4, 'OLDY', '2026-08-02');
		INSERT INTO market.classification (security_id, sector_id, industry_id, source, sic_code) VALUES
			(1, 1, 1, NULL, '6021'), (2, 3, 3, 'yahoo', '3674'), (3, 1, 1, NULL, NULL), (4, 2, 2, 'yahoo', NULL);
		SELECT setval('market.sector_id_seq', 3), setval('market.industry_id_seq', 3);`)
	require.NoError(t, err)
	return p
}

func TestApplyReplacesTheOldSchemeAndRemovesUnusedRows(t *testing.T) {
	p := classifyDB(t)
	ctx := context.Background()
	now := time.Date(2026, 11, 28, 6, 30, 0, 0, time.UTC)
	decided := map[string]Classification{
		"JPM":  {"Financial Services", "Banks - Diversified", SourceYahoo},
		"NVDA": {"Technology", "Semiconductors", SourceYahoo},
	}
	ids := map[string]int64{"JPM": 1, "NVDA": 2}
	var res ApplyResult
	require.NoError(t, pgx.BeginFunc(ctx, p, func(tx pgx.Tx) (err error) {
		res, err = Apply(ctx, tx, ids, decided, map[string]string{"JPM": "6021"}, now)
		return err
	}))
	assert.Equal(t, 1, res.Changed, "JPM; NVDA was already right")
	assert.Equal(t, 1, res.Cleared, "DEAD's pre-Yahoo classification")
	assert.Equal(t, []string{"Finance"}, res.RemovedSectors)
	assert.Equal(t, []string{"Major Banks"}, res.RemovedIndustries)

	var sector, industry, source, sicCode string
	require.NoError(t, p.QueryRow(ctx, `
		SELECT s.name, i.name, c.source, c.sic_code FROM market.classification c
		JOIN market.sector s ON s.id = c.sector_id JOIN market.industry i ON i.id = c.industry_id
		WHERE c.security_id = 1`).Scan(&sector, &industry, &source, &sicCode))
	assert.Equal(t, []string{"Financial Services", "Banks - Diversified", "yahoo", "6021"}, []string{sector, industry, source, sicCode})
	var indSector string
	require.NoError(t, p.QueryRow(ctx, `SELECT s.name FROM market.industry i JOIN market.sector s ON s.id = i.sector_id
		WHERE i.name = 'Banks - Diversified'`).Scan(&indSector))
	assert.Equal(t, "Financial Services", indSector, "a Yahoo industry is attached to its sector")
	var deadSector *int64
	require.NoError(t, p.QueryRow(ctx, "SELECT sector_id FROM market.classification WHERE security_id = 3").Scan(&deadSector))
	assert.Nil(t, deadSector)
	var oldySector string
	require.NoError(t, p.QueryRow(ctx, `SELECT s.name FROM market.classification c JOIN market.sector s ON s.id = c.sector_id
		WHERE c.security_id = 4`).Scan(&oldySector))
	assert.Equal(t, "Utilities", oldySector, "a Yahoo classification survives delisting")

	require.NoError(t, pgx.BeginFunc(ctx, p, func(tx pgx.Tx) (err error) {
		res, err = Apply(ctx, tx, ids, decided, map[string]string{"JPM": "6021"}, now)
		return err
	}))
	assert.Zero(t, res.Changed, "a rerun changes nothing")
	assert.Zero(t, res.Cleared)
}

type fixedYahoo map[string]vendors.YahooProfile

func (f fixedYahoo) Profiles(_ context.Context, symbols []string, _ int, on func(vendors.YahooProfile)) {
	for _, s := range symbols {
		p, ok := f[s]
		if !ok {
			p = vendors.YahooProfile{Symbol: s, Status: vendors.YahooFailed}
		}
		on(p)
	}
}

func TestClassifyUniverseWritesTheDecisions(t *testing.T) {
	p := classifyDB(t)
	ctx := context.Background()
	asked := 0
	rep, err := ClassifyUniverse(ctx, ClassifyInput{
		Pool: p, Cache: &YahooCache{Pool: p, MaxAge: 20 * time.Hour}, Workers: 2, RetryPause: time.Millisecond,
		Yahoo: fixedYahoo{
			"JPM":  {Symbol: "JPM", Status: vendors.YahooFound, Sector: "Financial Services", Industry: "Banks - Diversified"},
			"NVDA": {Symbol: "NVDA", Status: vendors.YahooFound, Sector: "Technology", Industry: "Semiconductors"},
		},
		SIC:              func(context.Context, string) (string, error) { asked++; return "", nil },
		MaxYahooFailures: 0.05,
	})
	require.NoError(t, err)
	assert.Equal(t, 2, rep.Equities)
	assert.Zero(t, asked, "both equities have a stored SIC code")
	assert.Equal(t, 1, rep.Apply.Changed)
}

func TestAYahooOutageSkipsClassification(t *testing.T) {
	p := classifyDB(t)
	ctx := context.Background()
	_, err := ClassifyUniverse(ctx, ClassifyInput{
		Pool: p, Cache: &YahooCache{Pool: p, MaxAge: 20 * time.Hour}, Workers: 2, RetryPause: time.Millisecond,
		Yahoo:            fixedYahoo{}, // every lookup fails
		MaxYahooFailures: 0.05,
	})
	require.ErrorIs(t, err, ErrClassificationSkipped)
	var source *string
	require.NoError(t, p.QueryRow(ctx, "SELECT source FROM market.classification WHERE security_id = 1").Scan(&source))
	assert.Nil(t, source, "nothing written: JPM keeps its previous classification")
}
