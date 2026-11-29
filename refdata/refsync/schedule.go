package refsync

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/alpacahq/marketstore/v4/utils/log"
)

// newYork is the schedule's time zone (sql.sync.time).
var newYork = mustLoad("America/New_York")

func mustLoad(name string) *time.Location {
	loc, err := time.LoadLocation(name)
	if err != nil {
		panic(err)
	}
	return loc
}

// staleAfter: at startup, a sync runs when the last successful one is older.
const staleAfter = 24 * time.Hour

// NextRun is the next time at hh:mm in America/New_York strictly after now.
func NextRun(now time.Time, hhmm string) (time.Time, error) {
	at, err := time.Parse("15:04", hhmm)
	if err != nil {
		return time.Time{}, fmt.Errorf("sync time %q: %w", hhmm, err)
	}
	local := now.In(newYork)
	next := time.Date(local.Year(), local.Month(), local.Day(), at.Hour(), at.Minute(), 0, 0, newYork)
	if !next.After(local) {
		next = time.Date(local.Year(), local.Month(), local.Day()+1, at.Hour(), at.Minute(), 0, 0, newYork)
	}
	return next, nil
}

// Schedule runs the sync daily at hhmm (America/New_York), and once at once
// when the last successful run is more than 24 h old, until ctx ends.
func (r *Runner) Schedule(ctx context.Context, hhmm string) {
	if last, err := LastSuccess(ctx, r.Pool); err != nil {
		log.Error("[refsync] read the last sync: %v", err)
	} else if r.now().Sub(last) > staleAfter {
		log.Info("[refsync] the last successful sync is older than %v: syncing now", staleAfter)
		r.runLogged(ctx)
	}
	for {
		next, err := NextRun(r.now(), hhmm)
		if err != nil {
			log.Error("[refsync] %v", err)
			return
		}
		log.Info("[refsync] next sync at %s", next.Format(time.RFC3339))
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Until(next)):
		}
		r.runLogged(ctx)
	}
}

func (r *Runner) runLogged(ctx context.Context) {
	rep, err := r.Run(ctx, false)
	switch {
	case errors.Is(err, context.Canceled):
	case err != nil:
		log.Error("[refsync] sync failed: %v", err)
	default:
		log.Info("[refsync] sync done in %v: universe %v; %d error(s)",
			rep.Finished.Sub(rep.Started).Round(time.Second), rep.UniverseCounts, len(rep.Errors))
	}
}
