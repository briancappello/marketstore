package refsync

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/alpacahq/marketstore/v4/refdata/vendors"
)

// ErrClassificationSkipped: too many Yahoo lookups failed; nothing was
// written, and the previous classification stays.
var ErrClassificationSkipped = errors.New("classification skipped")

// ClassifyInput is what the classification phase needs.
type ClassifyInput struct {
	Pool  *pgxpool.Pool
	Yahoo profiler
	Cache *YahooCache
	// SIC returns a ticker's SEC SIC code (Massive ticker details); empty
	// when unknown. It is asked only for equities without a stored code.
	SIC              func(ctx context.Context, ticker string) (string, error)
	NasdaqIndustries map[string]string
	// MaxYahooFailures: a larger share of failed Yahoo lookups skips the phase.
	MaxYahooFailures float64
	Workers          int
	RetryPause       time.Duration
	Now              func() time.Time
	// Dry computes the changes without writing them.
	Dry bool
}

// ClassifyReport is the phase's outcome, for the run's record.
type ClassifyReport struct {
	Equities     int
	YahooFetched int
	YahooStatus  map[vendors.YahooStatus]int
	SICFetched   int
	Apply        ApplyResult
}

// ClassifyUniverse classifies every equity of the universe in Yahoo's scheme
// (spec refdata/classification), in one transaction.
func ClassifyUniverse(ctx context.Context, in ClassifyInput) (ClassifyReport, error) {
	now := time.Now
	if in.Now != nil {
		now = in.Now
	}
	type equity struct {
		id      int64
		current Classification
		sic     string
	}
	rows, err := in.Pool.Query(ctx, `
		SELECT u.security_id, u.ticker, coalesce(sec.name, ''), coalesce(ind.name, ''),
		       coalesce(c.source, ''), coalesce(c.sic_code, '')
		FROM market.universe u
		LEFT JOIN market.classification c ON c.security_id = u.security_id
		LEFT JOIN market.sector sec ON sec.id = c.sector_id
		LEFT JOIN market.industry ind ON ind.id = c.industry_id
		WHERE u.kind = 'equity'
		ORDER BY u.ticker`)
	if err != nil {
		return ClassifyReport{}, fmt.Errorf("read the universe's equities: %w", err)
	}
	equities := map[string]equity{}
	var tickers []string
	for rows.Next() {
		var t string
		var e equity
		if err := rows.Scan(&e.id, &t, &e.current.Sector, &e.current.Industry, &e.current.Source, &e.sic); err != nil {
			rows.Close()
			return ClassifyReport{}, err
		}
		equities[t] = e
		tickers = append(tickers, t)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return ClassifyReport{}, err
	}
	rep := ClassifyReport{Equities: len(tickers)}

	// Yahoo, through the cache.
	symbolOf := map[string]string{}
	symbols := make([]string, len(tickers))
	for i, t := range tickers {
		symbols[i] = vendors.YahooSymbol(t)
		symbolOf[symbols[i]] = t
	}
	yres, err := FetchProfiles(ctx, in.Yahoo, in.Cache, symbols, in.Workers, in.RetryPause)
	if err != nil {
		return rep, err
	}
	rep.YahooFetched = yres.Fetched
	rep.YahooStatus = map[vendors.YahooStatus]int{}
	yahoo := map[string]SectorIndustry{}
	failed := map[string]bool{}
	for sym, p := range yres.Profiles {
		t := symbolOf[sym]
		rep.YahooStatus[p.Status]++
		switch p.Status {
		case vendors.YahooFound:
			yahoo[t] = SectorIndustry{Sector: p.Sector, Industry: p.Industry}
		case vendors.YahooFailed:
			failed[t] = true
		}
	}
	if n := len(tickers); n > 0 && float64(len(failed))/float64(n) > in.MaxYahooFailures {
		return rep, fmt.Errorf("%w: Yahoo failed for %d of %d equities (over %.0f%%)",
			ErrClassificationSkipped, len(failed), n, in.MaxYahooFailures*100)
	}

	// SIC codes: stored ones are kept; the rest are asked for.
	sic := map[string]string{}
	var missing []string
	for _, t := range tickers {
		if s := equities[t].sic; s != "" {
			sic[t] = s
		} else {
			missing = append(missing, t)
		}
	}
	if in.SIC != nil && len(missing) > 0 {
		var mu sync.Mutex
		jobs := make(chan string)
		var wg sync.WaitGroup
		for w := 0; w < 20; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for t := range jobs {
					if code, err := in.SIC(ctx, t); err == nil && code != "" {
						mu.Lock()
						sic[t] = code
						mu.Unlock()
					}
				}
			}()
		}
		for _, t := range missing {
			jobs <- t
		}
		close(jobs)
		wg.Wait()
		rep.SICFetched = len(missing)
	}

	current := map[string]Classification{}
	ids := map[string]int64{}
	for t, e := range equities {
		current[t] = e.current
		ids[t] = e.id
	}
	decided := Classify(tickers, yahoo, failed, sic, in.NasdaqIndustries, current)

	if in.Dry {
		rep.Apply = dryApply(decided, current)
		return rep, nil
	}
	err = pgx.BeginFunc(ctx, in.Pool, func(tx pgx.Tx) error {
		res, err := Apply(ctx, tx, ids, decided, sic, now())
		rep.Apply = res
		return err
	})
	if err != nil {
		return rep, fmt.Errorf("write classifications: %w", err)
	}
	return rep, nil
}

// dryApply counts what Apply would change, by comparing names: a dry run
// writes nothing, not even the sectors it would create.
func dryApply(decided, current map[string]Classification) ApplyResult {
	res := ApplyResult{Sources: map[string]int{}}
	for t, c := range decided {
		res.Sources[c.Source]++
		if c != current[t] {
			res.Changed++
		}
	}
	return res
}
