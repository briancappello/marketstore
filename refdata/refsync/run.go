package refsync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/alpacahq/marketstore/v4/refdata/vendors"
	"github.com/alpacahq/marketstore/v4/utils/log"
)

// The vendors, as the runner uses them; the vendors package implements them.
type (
	MassiveAPI interface {
		Tickers(ctx context.Context) ([]vendors.MassiveTicker, error)
		Details(ctx context.Context, ticker string) (vendors.MassiveDetails, error)
	}
	AlpacaAPI interface {
		Assets(ctx context.Context) ([]vendors.AlpacaAsset, error)
	}
	FIGIAPI interface {
		Map(ctx context.Context, tickers []string) (map[string]string, []string, error)
	}
	ScreenerAPI interface {
		Screen(ctx context.Context) (vendors.Screener, error)
	}
)

// Runner runs the reference-data sync (design D6): the universe and identity,
// then classification, then index memberships, each in its own transaction.
// A failed later phase never undoes an earlier one.
type Runner struct {
	Pool     *pgxpool.Pool
	Massive  MassiveAPI
	Alpaca   AlpacaAPI
	OpenFIGI FIGIAPI
	Screener ScreenerAPI
	Yahoo    profiler
	Indexes  []vendors.IndexSource

	MinVendorFraction float64
	MaxYahooFailures  float64
	YahooWorkers      int
	YahooRetryPause   time.Duration
	// MaxDuration ends a run that takes longer: a normal one takes minutes
	// (design D6). Zero means no limit.
	MaxDuration time.Duration
	Now         func() time.Time
	// UniverseChanged is called after the universe phase commits
	// (refdata.Store.Refresh, so the massive plugin follows at once).
	UniverseChanged func(ctx context.Context)
}

// NewRunner returns a runner of the production vendors.
func NewRunner(pool *pgxpool.Pool, massiveKey, alpacaKey, alpacaSecret, openFIGIKey string, minVendorFraction float64) *Runner {
	return &Runner{
		Pool:              pool,
		Massive:           vendors.NewMassive(massiveKey),
		Alpaca:            vendors.NewAlpaca(alpacaKey, alpacaSecret),
		OpenFIGI:          vendors.NewOpenFIGI(openFIGIKey),
		Screener:          vendors.NewNasdaqScreener(),
		Yahoo:             vendors.NewYahoo(),
		Indexes:           vendors.IndexSources(nil, "https://api.nasdaq.com"),
		MinVendorFraction: minVendorFraction,
		MaxYahooFailures:  0.05,
		YahooWorkers:      4,
		YahooRetryPause:   30 * time.Second,
		MaxDuration:       3 * time.Hour,
	}
}

// Report is one run's outcome: what sync_run records, and what a dry run
// prints.
type Report struct {
	Dry         bool
	Started     time.Time
	Finished    time.Time
	VendorSizes map[string]int
	// The universe phase's changes, by ticker.
	Aborted string
	// UniverseOK: the universe phase finished without an error. A run counts
	// as the last successful one (LastSuccess) only with it.
	UniverseOK                            bool
	New, Closed, Deactivated, Reactivated []string
	Renamed                               []string // "FROM -> TO", or "-> TO" for a return
	SkippedExchange                       []string
	UniverseCounts                        map[string]int
	Classification                        *ClassifyReport
	Indexes                               []IndexReport
	Errors                                []string
}

// ErrSyncRunning: another sync holds the lock.
var ErrSyncRunning = errors.New("another reference-data sync is running")

// syncLockKey is the advisory lock that serializes syncs (the server's
// schedule and the tool).
const syncLockKey int64 = 0x7265_6673_796e_6301 // "refsync\x01"

func (r *Runner) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// Run runs the sync once. A dry run computes the same plan and writes
// nothing, not even sync_run. The error is about the run itself (the lock,
// the database); a phase's failure is in Report.Errors.
func (r *Runner) Run(ctx context.Context, dry bool) (Report, error) {
	if r.MaxDuration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.MaxDuration)
		defer cancel()
	}
	conn, err := r.Pool.Acquire(ctx)
	if err != nil {
		return Report{}, fmt.Errorf("connect: %w", err)
	}
	defer conn.Release()
	var locked bool
	if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", syncLockKey).Scan(&locked); err != nil {
		return Report{}, fmt.Errorf("take the sync lock: %w", err)
	}
	if !locked {
		return Report{}, ErrSyncRunning
	}
	defer func() { _, _ = conn.Exec(context.Background(), "SELECT pg_advisory_unlock($1)", syncLockKey) }()

	rep := Report{Dry: dry, Started: r.now(), VendorSizes: map[string]int{}, UniverseCounts: map[string]int{}}
	var runID int64
	if !dry {
		if err := r.Pool.QueryRow(ctx, "INSERT INTO market.sync_run (started_at) VALUES ($1) RETURNING id",
			rep.Started).Scan(&runID); err != nil {
			return rep, fmt.Errorf("record the run: %w", err)
		}
	}
	fail := func(phase string, err error) {
		rep.Errors = append(rep.Errors, phase+": "+err.Error())
		log.Error("[refsync] %s: %v", phase, err)
	}

	// The vendors' lists, fetched together.
	var (
		wg       sync.WaitGroup
		massive  []vendors.MassiveTicker
		alpaca   []vendors.AlpacaAsset
		screener vendors.Screener
		mErr     error
		aErr     error
		sErr     error
	)
	wg.Add(3)
	go func() { defer wg.Done(); massive, mErr = r.Massive.Tickers(ctx) }()
	go func() { defer wg.Done(); alpaca, aErr = r.Alpaca.Assets(ctx) }()
	go func() { defer wg.Done(); screener, sErr = r.Screener.Screen(ctx) }()
	wg.Wait()
	rep.VendorSizes["massive"] = len(massive)
	rep.VendorSizes["alpaca"] = len(alpaca)
	rep.VendorSizes["screener_submarkets"] = len(screener.Submarkets)
	rep.VendorSizes["screener_industries"] = len(screener.Industries)
	if sErr != nil {
		fail("nasdaq screener", sErr)
	}
	for _, f := range screener.Failed {
		fail("nasdaq screener", errors.New(f))
	}

	// 1. The universe and identity.
	switch {
	case mErr != nil:
		fail("universe", mErr)
	case aErr != nil:
		fail("universe", aErr)
	default:
		if err := r.universe(ctx, dry, massive, alpaca, screener, &rep); err != nil {
			fail("universe", err)
		} else {
			rep.UniverseOK = true
		}
	}
	if ctx.Err() != nil {
		return r.cutShort(ctx, runID, rep)
	}

	// 2. Classification.
	cls, err := ClassifyUniverse(ctx, ClassifyInput{
		Pool: r.Pool, Yahoo: r.Yahoo,
		Cache: &YahooCache{Pool: r.Pool, MaxAge: 20 * time.Hour, Now: r.Now, ReadOnly: dry},
		SIC: func(ctx context.Context, t string) (string, error) {
			d, err := r.Massive.Details(ctx, t)
			return d.SICCode, err
		},
		NasdaqIndustries: screener.Industries, MaxYahooFailures: r.MaxYahooFailures,
		Workers: r.YahooWorkers, RetryPause: r.YahooRetryPause, Now: r.Now, Dry: dry,
	})
	rep.Classification = &cls
	if err != nil {
		fail("classification", err)
	}
	if ctx.Err() != nil {
		return r.cutShort(ctx, runID, rep)
	}

	// 3. Index memberships.
	rep.Indexes = SyncIndexes(ctx, r.Pool, r.Indexes, r.now(), dry)
	for _, ix := range rep.Indexes {
		if ix.Err != nil {
			fail("index "+ix.Ticker, ix.Err)
		}
	}
	if ctx.Err() != nil {
		return r.cutShort(ctx, runID, rep)
	}

	rep.Finished = r.now()
	if !dry {
		if err := r.record(ctx, runID, rep); err != nil {
			return rep, err
		}
	}
	return rep, nil
}

// cutShort ends a run whose context ended (shutdown, or MaxDuration): it
// records what the run did, so the row does not stay open, and returns the
// context's error.
func (r *Runner) cutShort(ctx context.Context, runID int64, rep Report) (Report, error) {
	cause := ctx.Err()
	rep.Errors = append(rep.Errors, "run: "+cause.Error())
	rep.Finished = r.now()
	if !rep.Dry {
		recordCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if err := r.record(recordCtx, runID, rep); err != nil {
			log.Error("[refsync] %v", err)
		}
	}
	return rep, cause
}

func (r *Runner) universe(ctx context.Context, dry bool, massive []vendors.MassiveTicker,
	alpaca []vendors.AlpacaAsset, screener vendors.Screener, rep *Report,
) error {
	var noFIGI []string
	for _, t := range massive {
		if t.CompositeFIGI == "" {
			noFIGI = append(noFIGI, t.Ticker)
		}
	}
	figis, failed, err := r.OpenFIGI.Map(ctx, noFIGI)
	if err != nil {
		return fmt.Errorf("openfigi: %w", err)
	}
	rep.VendorSizes["openfigi_asked"] = len(noFIGI)
	rep.VendorSizes["openfigi_found"] = len(figis)
	rep.VendorSizes["openfigi_failed"] = len(failed)

	// Plan outside any transaction: the plan needs Massive's details of the
	// new securities, and a transaction must not stay open across hundreds of
	// HTTP requests.
	known, err := LoadKnown(ctx, r.Pool)
	if err != nil {
		return err
	}
	plan := Build(Input{Known: known, Massive: massive, OpenFIGI: figis, Alpaca: alpaca,
		MinVendorFraction: r.MinVendorFraction, Today: syncDate(r.now())})
	for k, v := range plan.Counts {
		rep.UniverseCounts[k] = v
	}
	if plan.Aborted != "" {
		rep.Aborted = plan.Aborted
		return errors.New(plan.Aborted)
	}
	describe(plan, known, screener.Submarkets, rep)
	if dry {
		rep.UniverseCounts["added"] -= len(rep.SkippedExchange)
		rep.UniverseCounts["skipped_exchange"] = len(rep.SkippedExchange)
		return nil
	}
	details := r.details(ctx, plan.New)

	err = pgx.BeginFunc(ctx, r.Pool, func(tx pgx.Tx) error {
		// The sync lock keeps other syncs out, but not a change made by
		// hand. The plan holds only for the securities it was made from.
		now, err := LoadKnown(ctx, tx)
		if err != nil {
			return err
		}
		if !sameKnown(known, now) {
			return errSecuritiesChanged
		}
		counts, _, err := ApplyUniverse(ctx, tx, UniverseInput{Plan: plan, Known: known, Details: details,
			Submarkets: screener.Submarkets, Alpaca: alpaca, Now: r.now()})
		for k, v := range counts {
			rep.UniverseCounts[k] = v
		}
		return err
	})
	if err == nil && r.UniverseChanged != nil {
		r.UniverseChanged(ctx)
	}
	return err
}

// errSecuritiesChanged: the securities changed between planning and writing.
// Nothing was written; the next run plans again.
var errSecuritiesChanged = errors.New("the securities changed while the sync was planning; nothing was written")

func sameKnown(a, b []Known) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		x, y := a[i], b[i]
		if !x.LastEnded.Equal(y.LastEnded) {
			return false
		}
		x.LastEnded, y.LastEnded = time.Time{}, time.Time{}
		if x != y {
			return false
		}
	}
	return true
}

// details fetches the new securities' Massive details (name, description,
// first listing date), 20 at a time. A missing one leaves the defaults.
func (r *Runner) details(ctx context.Context, news []NewSecurity) map[string]vendors.MassiveDetails {
	out := map[string]vendors.MassiveDetails{}
	var mu sync.Mutex
	jobs := make(chan string)
	var wg sync.WaitGroup
	for w := 0; w < 20; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range jobs {
				if d, err := r.Massive.Details(ctx, t); err == nil {
					mu.Lock()
					out[t] = d
					mu.Unlock()
				}
			}
		}()
	}
	for _, n := range news {
		jobs <- n.Ticker
	}
	close(jobs)
	wg.Wait()
	return out
}

// describe names the plan's changes by ticker, for the report.
func describe(p Plan, known []Known, submarkets map[string]string, rep *Report) {
	tickerOf := map[int64]string{}
	for _, k := range known {
		tickerOf[k.ID] = k.OpenTicker
	}
	for _, n := range p.New {
		if _, _, ok := ResolveMarket(n, submarkets); ok {
			rep.New = append(rep.New, n.Ticker)
		} else {
			rep.SkippedExchange = append(rep.SkippedExchange, n.Ticker)
		}
	}
	for _, id := range p.Close {
		rep.Closed = append(rep.Closed, tickerOf[id])
	}
	renamedTo := map[int64]string{}
	for _, rn := range p.Rename {
		rep.Renamed = append(rep.Renamed, strings.TrimSpace(rn.From+" -> "+rn.To))
		renamedTo[rn.ID] = rn.To
	}
	name := func(id int64) string {
		if t := renamedTo[id]; t != "" {
			return t
		}
		return tickerOf[id]
	}
	for _, id := range p.Deactivate {
		rep.Deactivated = append(rep.Deactivated, name(id))
	}
	for _, id := range p.Reactivate {
		rep.Reactivated = append(rep.Reactivated, name(id))
	}
	for _, l := range [][]string{rep.New, rep.Closed, rep.Deactivated, rep.Reactivated, rep.SkippedExchange} {
		sort.Strings(l)
	}
}

// record finishes the run's sync_run row.
func (r *Runner) record(ctx context.Context, id int64, rep Report) error {
	counts := map[string]any{"universe": rep.UniverseCounts, "universe_ok": rep.UniverseOK}
	if c := rep.Classification; c != nil {
		counts["classification"] = map[string]any{
			"equities": c.Equities, "yahoo_fetched": c.YahooFetched, "yahoo_status": c.YahooStatus,
			"sic_fetched": c.SICFetched, "changed": c.Apply.Changed, "cleared": c.Apply.Cleared,
			"sources": c.Apply.Sources, "removed_sectors": c.Apply.RemovedSectors,
			"removed_industries": c.Apply.RemovedIndustries,
		}
	}
	indexes := map[string]any{}
	for _, ix := range rep.Indexes {
		if ix.Err == nil {
			indexes[ix.Ticker] = map[string]any{"members": ix.Members, "added": ix.Added, "ended": ix.Ended,
				"unresolved": ix.Unresolved}
		}
	}
	counts["indexes"] = indexes
	countsJSON, _ := json.Marshal(counts)
	sizesJSON, _ := json.Marshal(rep.VendorSizes)
	var errText *string
	if len(rep.Errors) > 0 {
		s := strings.Join(rep.Errors, "\n")
		errText = &s
	}
	_, err := r.Pool.Exec(ctx, `UPDATE market.sync_run SET finished_at = $2, vendor_sizes = $3, counts = $4, error = $5
		WHERE id = $1`, id, rep.Finished, sizesJSON, countsJSON, errText)
	if err != nil {
		return fmt.Errorf("record the run: %w", err)
	}
	return nil
}

// LastSuccess is when the last run whose universe phase succeeded finished;
// zero when there is none. A run says so itself, in counts.universe_ok. Runs
// recorded before that key existed are judged by their error text, where the
// universe phase's errors start a line with "universe: ".
func LastSuccess(ctx context.Context, pool *pgxpool.Pool) (time.Time, error) {
	var t *time.Time
	err := pool.QueryRow(ctx, `
		SELECT max(finished_at) FROM market.sync_run
		WHERE finished_at IS NOT NULL
		  AND coalesce((counts->>'universe_ok')::boolean, error IS NULL OR error !~ '(^|\n)universe: ')`).Scan(&t)
	if err != nil || t == nil {
		return time.Time{}, err
	}
	return *t, nil
}
