package refsync

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/alpacahq/marketstore/v4/refdata/vendors"
)

// profiler is the part of vendors.Yahoo the sync uses.
type profiler interface {
	Profiles(ctx context.Context, symbols []string, workers int, onResult func(vendors.YahooProfile))
}

// YahooCache is market.yahoo_profile_cache: the latest answer per Yahoo
// symbol, reused while younger than MaxAge. Failed lookups are stored too,
// for the record, but never reused.
type YahooCache struct {
	Pool   *pgxpool.Pool
	MaxAge time.Duration
	Now    func() time.Time
	// ReadOnly uses the cache without storing answers (a dry run).
	ReadOnly bool
}

func (c *YahooCache) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

// fresh returns the cached answers younger than MaxAge, except failures.
func (c *YahooCache) fresh(ctx context.Context, symbols []string) (map[string]vendors.YahooProfile, error) {
	rows, err := c.Pool.Query(ctx, `
		SELECT symbol, status, coalesce(sector, ''), coalesce(industry, '')
		FROM market.yahoo_profile_cache
		WHERE symbol = ANY($1) AND fetched_at > $2 AND status <> 'failed'`,
		symbols, c.now().Add(-c.MaxAge))
	if err != nil {
		return nil, fmt.Errorf("read the yahoo cache: %w", err)
	}
	defer rows.Close()
	out := map[string]vendors.YahooProfile{}
	for rows.Next() {
		var p vendors.YahooProfile
		var status string
		if err := rows.Scan(&p.Symbol, &status, &p.Sector, &p.Industry); err != nil {
			return nil, fmt.Errorf("read the yahoo cache: %w", err)
		}
		p.Status = vendors.YahooStatus(status)
		out[p.Symbol] = p
	}
	return out, rows.Err()
}

func (c *YahooCache) store(ctx context.Context, p vendors.YahooProfile) error {
	if c.ReadOnly {
		return nil
	}
	_, err := c.Pool.Exec(ctx, `
		INSERT INTO market.yahoo_profile_cache (symbol, fetched_at, status, sector, industry)
		VALUES ($1, $2, $3, nullif($4, ''), nullif($5, ''))
		ON CONFLICT (symbol) DO UPDATE SET fetched_at = EXCLUDED.fetched_at, status = EXCLUDED.status,
			sector = EXCLUDED.sector, industry = EXCLUDED.industry`,
		p.Symbol, c.now(), string(p.Status), p.Sector, p.Industry)
	return err
}

// YahooResult is a lookup of many symbols.
type YahooResult struct {
	Profiles map[string]vendors.YahooProfile // by Yahoo symbol
	Fetched  int                             // looked up this run (the rest were cached)
	Failed   int                             // still failed after the retry pass
}

// FetchProfiles answers every symbol: from the cache when fresh, otherwise
// from Yahoo. Each answer is stored as it arrives, so an interrupted run
// resumes. Lookups that fail get one more pass after retryPause.
func FetchProfiles(ctx context.Context, y profiler, cache *YahooCache, symbols []string,
	workers int, retryPause time.Duration,
) (YahooResult, error) {
	cached, err := cache.fresh(ctx, symbols)
	if err != nil {
		return YahooResult{}, err
	}
	res := YahooResult{Profiles: cached}
	var todo []string
	for _, s := range symbols {
		if _, ok := cached[s]; !ok {
			todo = append(todo, s)
		}
	}
	res.Fetched = len(todo)

	var storeErr error
	collect := func(failed *[]string) func(vendors.YahooProfile) {
		return func(p vendors.YahooProfile) {
			res.Profiles[p.Symbol] = p
			if p.Status == vendors.YahooFailed {
				*failed = append(*failed, p.Symbol)
			}
			if err := cache.store(ctx, p); err != nil && storeErr == nil {
				storeErr = err
			}
		}
	}
	var failed []string
	y.Profiles(ctx, todo, workers, collect(&failed))
	if len(failed) > 0 && ctx.Err() == nil {
		select {
		case <-ctx.Done():
		case <-time.After(retryPause):
		}
		var still []string
		y.Profiles(ctx, failed, workers, collect(&still))
		failed = still
	}
	res.Failed = len(failed)
	if storeErr != nil {
		return res, fmt.Errorf("store yahoo answers: %w", storeErr)
	}
	return res, ctx.Err()
}
