package refsync

import (
	"bytes"
	"context"
	"errors"
	"os/exec"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alpacahq/marketstore/v4/refdata/refdatatest"
	"github.com/alpacahq/marketstore/v4/refdata/vendors"
)

type (
	fakeMassive struct {
		tickers []vendors.MassiveTicker
		err     error
		details map[string]vendors.MassiveDetails
	}
	fakeAlpaca   []vendors.AlpacaAsset
	fakeFIGI     map[string]string
	fakeScreener vendors.Screener
)

func (f fakeMassive) Tickers(context.Context) ([]vendors.MassiveTicker, error) {
	return f.tickers, f.err
}
func (f fakeMassive) Details(_ context.Context, t string) (vendors.MassiveDetails, error) {
	if d, ok := f.details[t]; ok {
		return d, nil
	}
	return vendors.MassiveDetails{}, vendors.ErrNotFound
}
func (f fakeAlpaca) Assets(context.Context) ([]vendors.AlpacaAsset, error) { return f, nil }
func (f fakeFIGI) Map(_ context.Context, tickers []string) (map[string]string, []string, error) {
	out := map[string]string{}
	for _, t := range tickers {
		if v, ok := f[t]; ok {
			out[t] = v
		}
	}
	return out, nil, nil
}
func (f fakeScreener) Screen(context.Context) (vendors.Screener, error) {
	return vendors.Screener(f), nil
}

// runDB is a migrated database holding AAPL (security 1) and GONE (2), on
// the generic NASDAQ market, with the reference rows a sync expects.
func runDB(t *testing.T) (admin string, p *pgxpool.Pool) {
	t.Helper()
	admin, owner := refdatatest.NewMigrated(t)
	p, err := pgxpool.New(context.Background(), owner)
	require.NoError(t, err)
	t.Cleanup(p.Close)
	_, err = p.Exec(context.Background(), `
		INSERT INTO market.exchange (id, abbrev, name) VALUES (1, 'NASDAQ', 'NASDAQ');
		INSERT INTO market.market (id, abbrev, name, country_id, exchange_id) VALUES
			(1, 'NASDAQ', 'NASDAQ', 1, 1), (2, 'NASDAQ_GS', 'NASDAQ Global Select Market', 1, 1);
		INSERT INTO market.security (id, kind, name, in_universe, market_id, composite_figi) VALUES
			(1, 'equity', 'Apple', true, 1, 'F1'), (2, 'equity', 'Gone', true, 1, 'F2');
		INSERT INTO market.security_listing (security_id, ticker) VALUES (1, 'AAPL'), (2, 'GONE');
		SELECT setval(pg_get_serial_sequence('market.' || t, 'id'), 100)
		FROM unnest(array['currency', 'country', 'exchange', 'market', 'broker', 'data_vendor', 'security', 'security_listing']) t;`)
	require.NoError(t, err)
	return admin, p
}

func runner(p *pgxpool.Pool, yahoo profiler) *Runner {
	return &Runner{
		Pool: p,
		Massive: fakeMassive{
			tickers: []vendors.MassiveTicker{
				{Ticker: "AAPL", Name: "Apple Inc.", Type: "CS", PrimaryExchange: "XNAS", CompositeFIGI: "F1"},
				{Ticker: "NEWCO", Name: "Newco", Type: "CS", PrimaryExchange: "XNAS", CompositeFIGI: "F3"},
				{Ticker: "TEXAS", Name: "Texas Co", Type: "CS", CIK: "0000000001"}, // no exchange, no FIGI
			},
			details: map[string]vendors.MassiveDetails{
				"NEWCO": {Ticker: "NEWCO", Name: "Newco Holdings", SICCode: "7372", ListDate: "2026-11-20"},
				"AAPL":  {Ticker: "AAPL", SICCode: "3571"},
			},
		},
		Alpaca: fakeAlpaca{{Symbol: "AAPL", Exchange: "NASDAQ", Tradable: true},
			{Symbol: "NEWCO", Exchange: "NASDAQ", Tradable: true}, {Symbol: "TEXAS", Exchange: "TXSE", Tradable: true}},
		OpenFIGI: fakeFIGI{"TEXAS": "F4"},
		Screener: fakeScreener{Submarkets: map[string]string{"AAPL": "NASDAQ_GS", "NEWCO": "NASDAQ_GS"},
			Industries: map[string]string{}},
		Yahoo:   yahoo,
		Indexes: []vendors.IndexSource{source("^X", "AAPL", "NEWCO")},

		MinVendorFraction: 0.5, MaxYahooFailures: 0.05, YahooWorkers: 2, YahooRetryPause: time.Millisecond,
	}
}

var bothFound = fixedYahoo{
	"AAPL":  {Symbol: "AAPL", Status: vendors.YahooFound, Sector: "Technology", Industry: "Consumer Electronics"},
	"NEWCO": {Symbol: "NEWCO", Status: vendors.YahooFound, Sector: "Technology", Industry: "Software"},
	"TEXAS": {Symbol: "TEXAS", Status: vendors.YahooFound, Sector: "Financial Services", Industry: "Banks"},
}

func universe(t *testing.T, p *pgxpool.Pool) map[string]string {
	t.Helper()
	rows, err := p.Query(context.Background(), `SELECT u.ticker, m.abbrev FROM market.universe u
		JOIN market.security s ON s.id = u.security_id JOIN market.market m ON m.id = s.market_id`)
	require.NoError(t, err)
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var t1, m string
		require.NoError(t, rows.Scan(&t1, &m))
		out[t1] = m
	}
	return out
}

func TestARunAppliesEveryPhaseAndRecordsIt(t *testing.T) {
	_, p := runDB(t)
	ctx := context.Background()
	r := runner(p, bothFound)
	refreshed := 0
	r.UniverseChanged = func(context.Context) { refreshed++ }

	rep, err := r.Run(ctx, false)
	require.NoError(t, err)
	assert.Empty(t, rep.Errors)
	assert.Equal(t, []string{"NEWCO", "TEXAS"}, rep.New)
	assert.Equal(t, []string{"GONE"}, rep.Closed)
	assert.Equal(t, 1, refreshed, "the universe change is published after the commit")
	assert.Equal(t, map[string]string{"AAPL": "NASDAQ_GS", "NEWCO": "NASDAQ_GS", "TEXAS": "TXSE"}, universe(t, p),
		"AAPL's tier corrected; TEXAS takes Alpaca's exchange, whose market is created")

	var name string
	var listed time.Time
	require.NoError(t, p.QueryRow(ctx, `SELECT s.name, s.first_listed FROM market.security s
		JOIN market.security_listing l ON l.security_id = s.id WHERE l.ticker = 'NEWCO'`).Scan(&name, &listed))
	assert.Equal(t, "Newco Holdings", name)
	assert.Equal(t, time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC), listed)

	var classified, members, tradable int
	require.NoError(t, p.QueryRow(ctx, `SELECT count(*) FROM market.classification WHERE source = 'yahoo'`).Scan(&classified))
	require.NoError(t, p.QueryRow(ctx, `SELECT count(*) FROM market.index_membership WHERE valid_to IS NULL`).Scan(&members))
	require.NoError(t, p.QueryRow(ctx, `SELECT count(*) FROM market.broker_tradability WHERE is_tradable`).Scan(&tradable))
	assert.Equal(t, []int{3, 2, 3}, []int{classified, members, tradable})

	var runs int
	var errText *string
	var sizes, counts map[string]any
	require.NoError(t, p.QueryRow(ctx, `SELECT count(*) OVER (), error, vendor_sizes, counts FROM market.sync_run`).
		Scan(&runs, &errText, &sizes, &counts))
	assert.Equal(t, 1, runs)
	assert.Nil(t, errText)
	assert.EqualValues(t, 3, sizes["massive"])
	assert.EqualValues(t, 2, counts["universe"].(map[string]any)["added"])
	last, err := LastSuccess(ctx, p)
	require.NoError(t, err)
	assert.WithinDuration(t, time.Now(), last, time.Minute)

	// A second run finds nothing to do.
	rep, err = r.Run(ctx, false)
	require.NoError(t, err)
	assert.Empty(t, rep.New)
	assert.Empty(t, rep.Closed)
	assert.Zero(t, rep.Classification.Apply.Changed)
}

func TestAClassificationFailureKeepsTheUniverseChanges(t *testing.T) {
	_, p := runDB(t)
	ctx := context.Background()
	rep, err := runner(p, fixedYahoo{}).Run(ctx, false) // every Yahoo lookup fails
	require.NoError(t, err)
	require.Len(t, rep.Errors, 1)
	assert.Contains(t, rep.Errors[0], "classification: classification skipped")
	assert.Contains(t, universe(t, p), "NEWCO", "the universe phase committed")

	var errText string
	require.NoError(t, p.QueryRow(ctx, "SELECT error FROM market.sync_run").Scan(&errText))
	assert.Contains(t, errText, "classification skipped")
	last, err := LastSuccess(ctx, p)
	require.NoError(t, err)
	assert.False(t, last.IsZero(), "the universe phase succeeded: not stale")
}

func TestATruncatedListIsRecordedAndChangesNothing(t *testing.T) {
	_, p := runDB(t)
	ctx := context.Background()
	r := runner(p, bothFound)
	r.Massive = fakeMassive{}
	rep, err := r.Run(ctx, false)
	require.NoError(t, err)
	assert.Equal(t, "Massive returned no tickers", rep.Aborted)
	assert.Equal(t, map[string]string{"AAPL": "NASDAQ", "GONE": "NASDAQ"}, universe(t, p))
	var errText string
	require.NoError(t, p.QueryRow(ctx, "SELECT error FROM market.sync_run").Scan(&errText))
	assert.Contains(t, errText, "universe: Massive returned no tickers")
	last, err := LastSuccess(ctx, p)
	require.NoError(t, err)
	assert.True(t, last.IsZero(), "a failed universe phase leaves the sync stale")
}

func dump(t *testing.T, dsn string) []byte {
	t.Helper()
	// A fixed restrict key: pg_dump picks a random one for each dump.
	out, err := exec.Command("pg_dump", "--no-owner", "--restrict-key=refsynctest", "-d", dsn).Output()
	require.NoError(t, err)
	return out
}

func TestADryRunWritesNothing(t *testing.T) {
	if _, err := exec.LookPath("pg_dump"); err != nil {
		t.Skip("pg_dump is not installed")
	}
	admin, p := runDB(t)
	ctx := context.Background()
	before := dump(t, admin)

	yahoo := fixedYahoo{"GONE": {Symbol: "GONE", Status: vendors.YahooNotFound}}
	for k, v := range bothFound {
		yahoo[k] = v
	}
	rep, err := runner(p, yahoo).Run(ctx, true)
	require.NoError(t, err)
	assert.Empty(t, rep.Errors)
	assert.Equal(t, []string{"NEWCO", "TEXAS"}, rep.New, "the same universe plan as a real run")
	assert.Equal(t, []string{"GONE"}, rep.Closed)
	// Nothing was applied, so the later phases see today's universe: AAPL
	// and GONE are classified, and NEWCO is not listed yet.
	assert.Equal(t, 2, rep.Classification.Equities)
	assert.Equal(t, 1, rep.Classification.Apply.Changed, "AAPL; GONE stays unclassified")
	assert.Equal(t, IndexReport{Ticker: "^X", Members: 1, Added: 1, Unresolved: []string{"NEWCO"}}, rep.Indexes[0])

	after := dump(t, admin)
	assert.True(t, bytes.Equal(before, after), "pg_dump differs after a dry run")
}

func TestOneSyncAtATime(t *testing.T) {
	_, p := runDB(t)
	ctx := context.Background()
	conn, err := p.Acquire(ctx)
	require.NoError(t, err)
	defer conn.Release()
	_, err = conn.Exec(ctx, "SELECT pg_advisory_lock($1)", syncLockKey)
	require.NoError(t, err)
	_, err = runner(p, bothFound).Run(ctx, false)
	assert.True(t, errors.Is(err, ErrSyncRunning))
	_, err = conn.Exec(ctx, "SELECT pg_advisory_unlock($1)", syncLockKey)
	require.NoError(t, err)
}

func TestNextRun(t *testing.T) {
	ny := newYork
	for name, tc := range map[string]struct{ now, want time.Time }{
		"later today": {time.Date(2026, 11, 28, 0, 10, 0, 0, ny), time.Date(2026, 11, 28, 1, 30, 0, 0, ny)},
		"tomorrow":    {time.Date(2026, 11, 28, 1, 30, 0, 0, ny), time.Date(2026, 11, 29, 1, 30, 0, 0, ny)},
		"from UTC":    {time.Date(2026, 11, 28, 7, 0, 0, 0, time.UTC), time.Date(2026, 11, 29, 1, 30, 0, 0, ny)},
		"DST ends":    {time.Date(2026, 10, 31, 12, 0, 0, 0, ny), time.Date(2026, 11, 1, 1, 30, 0, 0, ny)},
		"DST starts":  {time.Date(2027, 3, 13, 12, 0, 0, 0, ny), time.Date(2027, 3, 14, 1, 30, 0, 0, ny)},
	} {
		got, err := NextRun(tc.now, "01:30")
		require.NoError(t, err, name)
		assert.True(t, got.Equal(tc.want), "%s: got %v, want %v", name, got, tc.want)
	}
}

// A database that only the bootstrap and the migrations have touched: the
// sync fills it (spec refdata/universe-sync, "Empty database").
func TestASyncPopulatesAFreshDatabase(t *testing.T) {
	_, owner := refdatatest.NewMigrated(t)
	p, err := pgxpool.New(context.Background(), owner)
	require.NoError(t, err)
	t.Cleanup(p.Close)
	ctx := context.Background()

	rep, err := runner(p, bothFound).Run(ctx, false)
	require.NoError(t, err)
	assert.Empty(t, rep.Errors)
	assert.Equal(t, map[string]string{"AAPL": "NASDAQ_GS", "NEWCO": "NASDAQ_GS", "TEXAS": "TXSE"}, universe(t, p))

	var tradable int
	require.NoError(t, p.QueryRow(ctx, "SELECT count(*) FROM market.broker_tradability WHERE is_tradable").Scan(&tradable))
	assert.Equal(t, 3, tradable, "the alpaca broker exists, so tradability is recorded")
}

// stuckMassive never answers until its context ends.
type stuckMassive struct{ fakeMassive }

func (stuckMassive) Tickers(ctx context.Context) ([]vendors.MassiveTicker, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// A run that outlasts MaxDuration ends, releases the sync lock and closes its
// sync_run row, so the next scheduled run can start.
func TestARunEndsAtItsMaxDuration(t *testing.T) {
	_, p := runDB(t)
	ctx := context.Background()
	r := runner(p, bothFound)
	r.Massive = stuckMassive{}
	r.MaxDuration = 100 * time.Millisecond

	_, err := r.Run(ctx, false)
	require.ErrorIs(t, err, context.DeadlineExceeded)

	var finished bool
	var text string
	require.NoError(t, p.QueryRow(ctx, "SELECT finished_at IS NOT NULL, coalesce(error, '') FROM market.sync_run").Scan(&finished, &text))
	assert.True(t, finished, "the row is closed")
	assert.Contains(t, text, "run: context deadline exceeded")
	last, err := LastSuccess(ctx, p)
	require.NoError(t, err)
	assert.True(t, last.IsZero(), "a run cut short in the universe phase is not a successful one")

	r.Massive, r.MaxDuration = runner(p, bothFound).Massive, 0
	_, err = r.Run(ctx, false)
	assert.NoError(t, err, "the lock was released")
}

// The 01:30 New York run happens at 23:30 the day before on a host in
// Denver (taichi). Listings and memberships carry New York's date.
func TestTheSyncDatesChangesInNewYork(t *testing.T) {
	denver, err := time.LoadLocation("America/Denver")
	require.NoError(t, err)
	now := time.Date(2026, 11, 30, 23, 30, 0, 0, denver) // 2026-12-01 01:30 in New York
	assert.Equal(t, time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), syncDate(now))
	assert.Equal(t, time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), syncDate(now.UTC()), "whatever the host's zone")

	_, p := runDB(t)
	ctx := context.Background()
	r := runner(p, bothFound)
	r.Now = func() time.Time { return now }
	rep, err := r.Run(ctx, false)
	require.NoError(t, err)
	require.Empty(t, rep.Errors)

	var day string
	require.NoError(t, p.QueryRow(ctx, `SELECT valid_to::text FROM market.security_listing WHERE ticker = 'GONE'`).Scan(&day))
	assert.Equal(t, "2026-12-01", day, "the delisting")
	require.NoError(t, p.QueryRow(ctx, `SELECT valid_from::text FROM market.security_listing WHERE ticker = 'NEWCO'`).Scan(&day))
	assert.Equal(t, "2026-12-01", day, "the new listing")
	require.NoError(t, p.QueryRow(ctx, `SELECT min(valid_from)::text FROM market.index_membership`).Scan(&day))
	assert.Equal(t, "2026-12-01", day, "the index membership")
}

// Bars are stored by ticker, and coverage is recorded by security. After a
// rename the new ticker has no bars, so the security's coverage must not say
// it is covered: the backfill would skip its whole history.
func TestARenameResetsCoverageAndAReturnKeepsIt(t *testing.T) {
	_, p := runDB(t)
	ctx := context.Background()
	_, err := p.Exec(ctx, `
		INSERT INTO market.security_vendor_coverage (security_id, data_vendor_id, daily_oldest, daily_newest)
		SELECT s.id, v.id, '2015-01-02', '2026-11-27' FROM market.security s, market.data_vendor v WHERE v.key = 'massive'`)
	require.NoError(t, err)
	covered := func() []int64 {
		rows, err := p.Query(ctx, "SELECT security_id FROM market.security_vendor_coverage ORDER BY 1")
		require.NoError(t, err)
		ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
		require.NoError(t, err)
		return ids
	}
	require.Equal(t, []int64{1, 2}, covered())

	// AAPL (security 1) is renamed to NEWCO; GONE (security 2) is delisted.
	r := runner(p, fixedYahoo{
		"NEWCO": bothFound["NEWCO"],
		"GONE":  {Symbol: "GONE", Status: vendors.YahooUnclassified},
	})
	r.Massive = fakeMassive{tickers: []vendors.MassiveTicker{
		{Ticker: "NEWCO", Name: "Apple Inc.", Type: "CS", PrimaryExchange: "XNAS", CompositeFIGI: "F1"},
	}}
	r.Alpaca = fakeAlpaca{{Symbol: "NEWCO", Exchange: "NASDAQ", Tradable: true}}
	rep, err := r.Run(ctx, false)
	require.NoError(t, err)
	require.Empty(t, rep.Errors)
	require.Equal(t, []string{"AAPL -> NEWCO"}, rep.Renamed)
	assert.Equal(t, []int64{2}, covered(), "the renamed security starts again; the delisted one keeps its record")
	assert.Equal(t, 1, rep.UniverseCounts["coverage_reset"])

	// GONE returns under the ticker it had: its bars are still there.
	r.Massive = fakeMassive{tickers: []vendors.MassiveTicker{
		{Ticker: "NEWCO", Name: "Apple Inc.", Type: "CS", PrimaryExchange: "XNAS", CompositeFIGI: "F1"},
		{Ticker: "GONE", Name: "Gone", Type: "CS", PrimaryExchange: "XNAS", CompositeFIGI: "F2"},
	}}
	r.Alpaca = fakeAlpaca{{Symbol: "NEWCO", Exchange: "NASDAQ", Tradable: true}, {Symbol: "GONE", Exchange: "NASDAQ", Tradable: true}}
	rep, err = r.Run(ctx, false)
	require.NoError(t, err)
	require.Empty(t, rep.Errors)
	require.Equal(t, []string{"-> GONE"}, rep.Renamed)
	assert.Equal(t, []int64{2}, covered(), "a return under the same ticker keeps its coverage")
}

func TestLoadKnownReadsWhenADelistedSecurityLastListed(t *testing.T) {
	_, p := runDB(t)
	ctx := context.Background()
	_, err := p.Exec(ctx, `
		INSERT INTO market.security (id, kind, name, in_universe, market_id) VALUES (3, 'equity', 'Old', false, 1);
		INSERT INTO market.security_listing (security_id, ticker, valid_from, valid_to) VALUES
			(3, 'OLDER', '2019-01-02', '2020-06-01'), (3, 'OLDCO', '2020-06-01', '2026-08-02')`)
	require.NoError(t, err)
	known, err := LoadKnown(ctx, p)
	require.NoError(t, err)
	byID := map[int64]Known{}
	for _, k := range known {
		byID[k.ID] = k
	}
	assert.Equal(t, "OLDCO", byID[3].LastTicker)
	assert.Equal(t, time.Date(2026, 8, 2, 0, 0, 0, 0, time.UTC), byID[3].LastEnded.UTC())
	assert.Equal(t, "AAPL", byID[1].OpenTicker)
	assert.True(t, byID[1].LastEnded.IsZero(), "a listed security has no last listing")
}

// Runs recorded before counts.universe_ok existed are judged by their error
// text; later ones by the key, whatever their error text says.
func TestLastSuccessReadsTheRunsOwnVerdict(t *testing.T) {
	_, p := runDB(t)
	ctx := context.Background()
	at := func(day int) time.Time { return time.Date(2026, 12, day, 6, 0, 0, 0, time.UTC) }
	add := func(day int, counts string, errText *string) {
		_, err := p.Exec(ctx, `INSERT INTO market.sync_run (started_at, finished_at, counts, error)
			VALUES ($1, $1, $2::jsonb, $3)`, at(day), counts, errText)
		require.NoError(t, err)
	}
	last := func() time.Time {
		got, err := LastSuccess(ctx, p)
		require.NoError(t, err)
		return got.UTC()
	}
	str := func(s string) *string { return &s }

	add(1, `{}`, nil) // an old row, no error
	assert.Equal(t, at(1), last())
	add(2, `{}`, str("classification: skipped")) // an old row, another phase failed
	assert.Equal(t, at(2), last())
	add(3, `{}`, str("nasdaq screener: x\nuniverse: Massive returned no tickers"))
	assert.Equal(t, at(2), last(), "an old row whose universe phase failed")
	add(4, `{"universe_ok": false}`, str("run: context deadline exceeded"))
	assert.Equal(t, at(2), last(), "its own verdict, though no line starts with universe:")
	add(5, `{"universe_ok": true}`, str("index ^DJT: no table"))
	assert.Equal(t, at(5), last())
}

// meddlingMassive changes a security when the sync asks for a new security's
// details, which is after the plan is made and before it is written.
type meddlingMassive struct {
	fakeMassive
	pool *pgxpool.Pool
}

func (m meddlingMassive) Details(ctx context.Context, t string) (vendors.MassiveDetails, error) {
	_, _ = m.pool.Exec(ctx, "UPDATE market.security SET in_universe = false WHERE id = 1")
	return m.fakeMassive.Details(ctx, t)
}

// The plan is made before the transaction opens. If the securities change in
// between (a fix by hand), nothing of the stale plan is written.
func TestAPlanIsNotWrittenOverChangedSecurities(t *testing.T) {
	_, p := runDB(t)
	ctx := context.Background()
	r := runner(p, bothFound)
	r.Massive = meddlingMassive{fakeMassive: r.Massive.(fakeMassive), pool: p}

	rep, err := r.Run(ctx, false)
	require.NoError(t, err)
	require.NotEmpty(t, rep.Errors)
	assert.Contains(t, rep.Errors[0], "universe: the securities changed while the sync was planning")
	assert.False(t, rep.UniverseOK)
	var listings int
	require.NoError(t, p.QueryRow(ctx, "SELECT count(*) FROM market.security_listing").Scan(&listings))
	assert.Equal(t, 2, listings, "no new listing, no delisting: nothing was written")

	// The next run plans from the changed securities and succeeds.
	r.Massive = r.Massive.(meddlingMassive).fakeMassive
	rep, err = r.Run(ctx, false)
	require.NoError(t, err)
	assert.True(t, rep.UniverseOK)
}
