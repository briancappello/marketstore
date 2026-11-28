package massiveconfig

import (
	"context"
	"time"

	"github.com/alpacahq/marketstore/v4/refdata"
	"github.com/alpacahq/marketstore/v4/utils/log"
)

// Coverage records the confirmed backfill coverage of each security per data
// type (a query_start key). *refdata.Coverage implements it.
type Coverage interface {
	// Tracks reports whether coverage is recorded for key. Keys it does not
	// track are backfilled over their whole range every time.
	Tracks(key string) bool
	Read(ctx context.Context, securityID int64, key string) (refdata.Window, error)
	ExtendOldest(ctx context.Context, securityID int64, key string, ts time.Time) error
	ExtendNewest(ctx context.Context, securityID int64, key string, ts time.Time) error
}

// SyncWindow is the confirmed coverage of one security and data type: every
// vendor record in [Oldest, Newest] has been fetched and written. Both are nil
// when nothing is recorded yet (e.g. first run).
type SyncWindow = refdata.Window

// ReadCoverage returns the window of securityID for key. A read error is
// logged and treated as no coverage: the full range is backfilled, never too
// little.
func ReadCoverage(ctx context.Context, cov Coverage, key string, securityID int64) SyncWindow {
	w, err := cov.Read(ctx, securityID, key)
	if err != nil {
		log.Warn("[massive] failed to read %s coverage of security %d: %v", key, securityID, err)
		return SyncWindow{}
	}
	return w
}
