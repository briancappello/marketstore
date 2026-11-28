package refdata

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Window is the confirmed backfill coverage of one security and data type:
// every vendor record in [Oldest, Newest] has been fetched and stored. Both
// are nil when nothing is recorded yet.
type Window struct {
	Oldest *time.Time
	Newest *time.Time
}

// Coverage records a data vendor's backfill coverage per security, in
// market.security_vendor_coverage.
type Coverage struct {
	s      *Store
	vendor string
}

// Coverage returns the coverage of the data vendor with key vendor (for
// example "massive").
func (s *Store) Coverage(vendor string) *Coverage { return &Coverage{s: s, vendor: vendor} }

// ErrNoCoverageColumns reports a data type without coverage columns: only
// these keys are tracked.
var ErrNoCoverageColumns = errors.New("no coverage columns for this data type")

// coverageColumns maps a query_start key to its (oldest, newest) columns.
var coverageColumns = map[string][2]string{
	"1Min": {"minutely_oldest", "minutely_newest"},
	"1D":   {"daily_oldest", "daily_newest"},
}

// Tracks reports whether coverage is recorded for key.
func (c *Coverage) Tracks(key string) bool {
	_, ok := coverageColumns[key]
	return ok
}

func columns(key string) ([2]string, error) {
	cols, ok := coverageColumns[key]
	if !ok {
		return cols, fmt.Errorf("%w: %q", ErrNoCoverageColumns, key)
	}
	return cols, nil
}

// Read returns the window for securityID and key. It is empty when nothing
// is recorded.
func (c *Coverage) Read(ctx context.Context, securityID int64, key string) (Window, error) {
	cols, err := columns(key)
	if err != nil {
		return Window{}, err
	}
	var w Window
	err = c.s.pool.QueryRow(ctx, fmt.Sprintf(`
		SELECT cov.%s, cov.%s
		FROM %s.security_vendor_coverage cov
		JOIN %s.data_vendor v ON v.id = cov.data_vendor_id
		WHERE cov.security_id = $1 AND v.key = $2`, cols[0], cols[1], Schema, Schema),
		securityID, c.vendor).Scan(&w.Oldest, &w.Newest)
	if errors.Is(err, pgx.ErrNoRows) {
		return Window{}, nil
	}
	if err != nil {
		return Window{}, fmt.Errorf("read %s coverage of security %d: %w", key, securityID, err)
	}
	return w, nil
}

// ExtendOldest moves the window's start back to ts, if ts is earlier.
func (c *Coverage) ExtendOldest(ctx context.Context, securityID int64, key string, ts time.Time) error {
	return c.extend(ctx, securityID, key, ts, 0, "LEAST")
}

// ExtendNewest moves the window's end forward to ts, if ts is later.
func (c *Coverage) ExtendNewest(ctx context.Context, securityID int64, key string, ts time.Time) error {
	return c.extend(ctx, securityID, key, ts, 1, "GREATEST")
}

// extend upserts the coverage row: a security the sync just added has none.
func (c *Coverage) extend(ctx context.Context, securityID int64, key string, ts time.Time, side int, fn string) error {
	cols, err := columns(key)
	if err != nil {
		return err
	}
	col := cols[side]
	tag, err := c.s.pool.Exec(ctx, fmt.Sprintf(`
		INSERT INTO %[1]s.security_vendor_coverage AS cov (security_id, data_vendor_id, %[2]s)
		SELECT $1, v.id, $3 FROM %[1]s.data_vendor v WHERE v.key = $2
		ON CONFLICT (security_id, data_vendor_id)
		DO UPDATE SET %[2]s = coalesce(%[3]s(cov.%[2]s, EXCLUDED.%[2]s), EXCLUDED.%[2]s)`,
		Schema, col, fn), securityID, c.vendor, ts)
	if err != nil {
		return fmt.Errorf("record %s coverage of security %d: %w", key, securityID, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("record %s coverage of security %d: no data vendor %q", key, securityID, c.vendor)
	}
	return nil
}
