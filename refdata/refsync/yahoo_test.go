package refsync

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alpacahq/marketstore/v4/refdata/refdatatest"
	"github.com/alpacahq/marketstore/v4/refdata/vendors"
)

// fakeProfiler answers from a table and records what it was asked.
type fakeProfiler struct {
	mu      sync.Mutex
	answers map[string][]vendors.YahooStatus // successive answers per symbol
	asked   []string
}

func (f *fakeProfiler) Profiles(_ context.Context, symbols []string, _ int, on func(vendors.YahooProfile)) {
	for _, s := range symbols {
		f.mu.Lock()
		f.asked = append(f.asked, s)
		st := vendors.YahooFound
		if a := f.answers[s]; len(a) > 0 {
			st, f.answers[s] = a[0], a[1:]
		}
		f.mu.Unlock()
		p := vendors.YahooProfile{Symbol: s, Status: st}
		if st == vendors.YahooFound {
			p.Sector, p.Industry = "Technology", "Software"
		}
		on(p)
	}
}

func pool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	p, err := pgxpool.New(context.Background(), refdatatest.NewMigratedDatabase(t))
	require.NoError(t, err)
	t.Cleanup(p.Close)
	return p
}

func TestARerunFetchesOnlyWhatIsMissing(t *testing.T) {
	cache := &YahooCache{Pool: pool(t), MaxAge: 20 * time.Hour}
	ctx := context.Background()
	y := &fakeProfiler{answers: map[string][]vendors.YahooStatus{"FLAKY": {vendors.YahooFailed, vendors.YahooFound}}}

	res, err := FetchProfiles(ctx, y, cache, []string{"AAPL", "MSFT", "FLAKY"}, 2, time.Millisecond)
	require.NoError(t, err)
	assert.Equal(t, 3, res.Fetched)
	assert.Zero(t, res.Failed, "FLAKY succeeded on the retry pass")
	assert.Equal(t, vendors.YahooFound, res.Profiles["FLAKY"].Status)

	// An interrupted run resumed an hour later: only the new symbol is asked.
	y.asked = nil
	cache.Now = func() time.Time { return time.Now().Add(time.Hour) }
	res, err = FetchProfiles(ctx, y, cache, []string{"AAPL", "MSFT", "FLAKY", "NEW"}, 2, time.Millisecond)
	require.NoError(t, err)
	assert.Equal(t, []string{"NEW"}, y.asked)
	assert.Equal(t, 1, res.Fetched)
	assert.Equal(t, "Technology", res.Profiles["AAPL"].Sector, "from the cache")

	// A day later everything is stale.
	y.asked = nil
	cache.Now = func() time.Time { return time.Now().Add(21 * time.Hour) }
	_, err = FetchProfiles(ctx, y, cache, []string{"AAPL"}, 2, time.Millisecond)
	require.NoError(t, err)
	assert.Equal(t, []string{"AAPL"}, y.asked)
}

func TestFailedAnswersAreNotReused(t *testing.T) {
	cache := &YahooCache{Pool: pool(t), MaxAge: 20 * time.Hour}
	ctx := context.Background()
	y := &fakeProfiler{answers: map[string][]vendors.YahooStatus{"DOWN": {vendors.YahooFailed, vendors.YahooFailed}}}

	res, err := FetchProfiles(ctx, y, cache, []string{"DOWN"}, 1, time.Millisecond)
	require.NoError(t, err)
	assert.Equal(t, 1, res.Failed)

	y.asked = nil
	_, err = FetchProfiles(ctx, y, cache, []string{"DOWN"}, 1, time.Millisecond)
	require.NoError(t, err)
	assert.Equal(t, []string{"DOWN"}, y.asked, "a failure is asked again")
}
