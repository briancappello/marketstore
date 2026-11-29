package refdata_test

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alpacahq/marketstore/v4/refdata"
)

func openStore(t *testing.T) (*refdata.Store, *sql.DB) {
	t.Helper()
	dsn, db := migratedDSN(t)
	s, err := refdata.OpenAndMigrate(context.Background(), dsn)
	require.NoError(t, err)
	t.Cleanup(s.Close)
	return s, db
}

func tickers(secs []refdata.Security) []string {
	out := make([]string, 0, len(secs))
	for _, s := range secs {
		out = append(out, s.Ticker)
	}
	return out
}

func TestUniverse(t *testing.T) {
	s, db := openStore(t)
	ctx := context.Background()
	security(t, db, 1, "equity", true)
	security(t, db, 2, "etf", true)
	security(t, db, 3, "equity", false)
	require.NoError(t, listing(db, 1, "AAPL", nil))
	require.NoError(t, listing(db, 2, "SPY", nil))
	require.NoError(t, listing(db, 3, "GONE", nil))
	_, err := db.Exec("UPDATE market.security SET first_listed = '1980-12-12' WHERE id = 1")
	require.NoError(t, err)

	u, err := s.Universe(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"AAPL", "SPY"}, tickers(u))
	assert.Equal(t, int64(1), u[0].ID)
	assert.Equal(t, "equity", u[0].Kind)
	require.NotNil(t, u[0].FirstListed)
	assert.Equal(t, time.Date(1980, 12, 12, 0, 0, 0, 0, time.UTC), *u[0].FirstListed)
	assert.Nil(t, u[1].FirstListed)
}

func TestRefreshDeliversUniverseChangesToSubscribers(t *testing.T) {
	s, db := openStore(t)
	ctx := context.Background()
	security(t, db, 1, "equity", true)
	security(t, db, 2, "equity", true)
	require.NoError(t, listing(db, 1, "FB", nil))
	require.NoError(t, listing(db, 2, "OLD", nil))

	start, changes, unsubscribe, err := s.SubscribeUniverse(ctx)
	require.NoError(t, err)
	defer unsubscribe()
	assert.Equal(t, []string{"FB", "OLD"}, tickers(start), "the universe the changes are relative to")
	first, err := s.Refresh(ctx)
	require.NoError(t, err)
	assert.True(t, first.Empty(), "nothing changed since the subscription")

	// A new listing, a rename and a delisting.
	security(t, db, 3, "etf", true)
	require.NoError(t, listing(db, 3, "NEW", nil))
	_, err = db.Exec(`
		UPDATE market.security_listing SET valid_to = current_date WHERE ticker IN ('FB', 'OLD');
		INSERT INTO market.security_listing (security_id, ticker, valid_from) VALUES (1, 'META', current_date);`)
	require.NoError(t, err)

	delta, err := s.Refresh(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"META", "NEW"}, tickers(delta.Added))
	assert.Equal(t, []string{"FB", "OLD"}, tickers(delta.Removed))
	assert.Equal(t, delta.Added[0].ID, delta.Removed[0].ID, "a rename keeps the security")

	select {
	case got := <-changes:
		assert.Equal(t, delta, got)
	default:
		t.Fatal("the subscriber got no delta")
	}

	again, err := s.Refresh(ctx)
	require.NoError(t, err)
	assert.True(t, again.Empty())
	select {
	case got := <-changes:
		t.Fatalf("no change, yet a delta: %+v", got)
	default:
	}
}

// The massive plugin reads the universe when it is built and subscribes when
// it runs. A change that a Refresh publishes in between has no subscriber
// yet; the subscription's own universe carries it.
func TestAChangeBetweenAReadAndTheSubscriptionIsNotLost(t *testing.T) {
	s, db := openStore(t)
	ctx := context.Background()
	security(t, db, 1, "equity", true)
	require.NoError(t, listing(db, 1, "AAPL", nil))
	built, err := s.Universe(ctx)
	require.NoError(t, err)

	security(t, db, 2, "equity", true)
	require.NoError(t, listing(db, 2, "NEW", nil))
	_, err = s.Refresh(ctx) // the sync publishes; nobody has subscribed
	require.NoError(t, err)

	start, changes, unsubscribe, err := s.SubscribeUniverse(ctx)
	require.NoError(t, err)
	defer unsubscribe()
	catchUp := refdata.DiffUniverse(built, start)
	assert.Equal(t, []string{"NEW"}, tickers(catchUp.Added), "the subscriber catches up from what it read")
	assert.Empty(t, catchUp.Removed)

	// And a change before any Refresh at all: an earlier subscriber is told,
	// and the new one starts with it.
	security(t, db, 3, "equity", true)
	require.NoError(t, listing(db, 3, "LATER", nil))
	start2, _, unsubscribe2, err := s.SubscribeUniverse(ctx)
	require.NoError(t, err)
	defer unsubscribe2()
	assert.Equal(t, []string{"AAPL", "LATER", "NEW"}, tickers(start2))
	select {
	case d := <-changes:
		assert.Equal(t, []string{"LATER"}, tickers(d.Added))
	default:
		t.Fatal("the earlier subscriber was not told of the change the new subscription read")
	}
}

// A subscriber that stops reading and unsubscribes must neither block a
// Refresh that is sending to it, nor make it panic.
func TestUnsubscribeReleasesABlockedRefresh(t *testing.T) {
	s, db := openStore(t)
	ctx := context.Background()
	_, changes, unsubscribe, err := s.SubscribeUniverse(ctx)
	require.NoError(t, err)

	blocked := make(chan error, 1)
	go func() {
		// The channel buffers 8 deltas; this subscriber reads none.
		for id := 1; id <= cap(changes)+1; id++ {
			security(t, db, id, "equity", true)
			if err := listing(db, id, fmt.Sprintf("T%d", id), nil); err != nil {
				blocked <- err
				return
			}
			if _, err := s.Refresh(ctx); err != nil {
				blocked <- err
				return
			}
		}
		blocked <- nil
	}()
	select {
	case err := <-blocked:
		t.Fatalf("Refresh did not wait for the subscriber: %v", err)
	case <-time.After(300 * time.Millisecond):
	}

	unsubscribe()
	unsubscribe() // idempotent
	select {
	case err := <-blocked:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Refresh is still blocked on a subscriber that left")
	}
}

func TestClassifications(t *testing.T) {
	s, db := openStore(t)
	security(t, db, 1, "equity", true)
	security(t, db, 2, "equity", true)
	security(t, db, 3, "etf", true)
	for id, tk := range map[int]string{1: "AAPL", 2: "NOCLASS", 3: "SPY"} {
		require.NoError(t, listing(db, id, tk, nil))
	}
	_, err := db.Exec(`
		INSERT INTO market.sector (id, name) VALUES (1, 'Technology');
		INSERT INTO market.industry (id, name, sector_id) VALUES (1, 'Consumer Electronics', 1);
		INSERT INTO market.classification (security_id, sector_id, industry_id, source) VALUES (1, 1, 1, 'yahoo');`)
	require.NoError(t, err)

	got, err := s.Classifications(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []refdata.Classification{
		{Ticker: "AAPL", Sector: "Technology", Industry: "Consumer Electronics"},
		{Ticker: "NOCLASS"},
	}, got, "equities only, unclassified ones with empty names")
}

func TestCoverageReadsAndExtendsTheWindow(t *testing.T) {
	s, db := openStore(t)
	ctx := context.Background()
	security(t, db, 1, "equity", true)
	cov := s.Coverage("massive")

	w, err := cov.Read(ctx, 1, "1Min")
	require.NoError(t, err)
	assert.Equal(t, refdata.Window{}, w, "nothing recorded yet")

	day := func(d int) time.Time { return time.Date(2026, 11, d, 0, 0, 0, 0, time.UTC) }
	require.NoError(t, cov.ExtendNewest(ctx, 1, "1Min", day(20)), "creates the row")
	require.NoError(t, cov.ExtendOldest(ctx, 1, "1Min", day(10)))
	require.NoError(t, cov.ExtendNewest(ctx, 1, "1Min", day(15)), "an earlier newest is ignored")
	require.NoError(t, cov.ExtendOldest(ctx, 1, "1Min", day(12)), "a later oldest is ignored")
	require.NoError(t, cov.ExtendNewest(ctx, 1, "1D", day(27)))

	w, err = cov.Read(ctx, 1, "1Min")
	require.NoError(t, err)
	require.NotNil(t, w.Oldest)
	require.NotNil(t, w.Newest)
	assert.True(t, w.Oldest.Equal(day(10)))
	assert.True(t, w.Newest.Equal(day(20)))
	w, err = cov.Read(ctx, 1, "1D")
	require.NoError(t, err)
	assert.Nil(t, w.Oldest)
	assert.True(t, w.Newest.Equal(day(27)))

	var rows int
	require.NoError(t, db.QueryRow(
		"SELECT count(*) FROM market.security_vendor_coverage WHERE security_id = 1").Scan(&rows))
	assert.Equal(t, 1, rows, "one row per security and vendor")

	assert.False(t, cov.Tracks("trades"))
	_, err = cov.Read(ctx, 1, "trades")
	assert.ErrorIs(t, err, refdata.ErrNoCoverageColumns)
	assert.ErrorContains(t, s.Coverage("nobody").ExtendNewest(ctx, 1, "1D", day(1)), `no data vendor "nobody"`)
}

func TestRefreshEveryDeliversChanges(t *testing.T) {
	s, db := openStore(t)
	security(t, db, 1, "equity", true)
	require.NoError(t, listing(db, 1, "AAPL", nil))
	_, changes, unsubscribe, err := s.SubscribeUniverse(context.Background())
	require.NoError(t, err)
	defer unsubscribe()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.RefreshEvery(ctx, 20*time.Millisecond); close(done) }()
	security(t, db, 2, "equity", true)
	require.NoError(t, listing(db, 2, "MSFT", nil))

	select {
	case d := <-changes:
		assert.Equal(t, []string{"MSFT"}, tickers(d.Added))
	case <-time.After(5 * time.Second):
		t.Fatal("no delta")
	}
	cancel()
	<-done
}

// Coverage needs its data vendor's row; the migrations create it.
func TestCoverageWorksOnAFreshDatabase(t *testing.T) {
	s, db := openStore(t)
	security(t, db, 1, "equity", true)
	require.NoError(t, s.Coverage("massive").ExtendNewest(context.Background(), 1, "1D", time.Now()))
}
