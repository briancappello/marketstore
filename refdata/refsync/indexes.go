package refsync

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/alpacahq/marketstore/v4/refdata/vendors"
)

// IndexReport is one index's outcome. Err is set, and nothing changed, when
// its source failed.
type IndexReport struct {
	Ticker     string
	Members    int      // open memberships after the run
	Added      int      // memberships started (or reopened) today
	Ended      int      // memberships ended today
	Unresolved []string // source tickers no security holds
	Err        error
}

// minIndexShare: a source listing fewer than this share of the index's
// current members is treated as broken (a changed page), not as a mass exit.
const minIndexShare = 0.5

// SyncIndexes updates every index's memberships from its source (spec
// refdata/index-membership). Each index is fetched and written on its own: a
// failing source leaves its index unchanged and the others still sync.
//
// Memberships start and end on today's date in New York.
//
// A dry run reports the same changes in a read-only transaction.
func SyncIndexes(ctx context.Context, pool *pgxpool.Pool, sources []vendors.IndexSource, today time.Time,
	dry bool,
) []IndexReport {
	day := syncDate(today)
	out := make([]IndexReport, 0, len(sources))
	for _, src := range sources {
		rep := IndexReport{Ticker: src.Ticker}
		tickers, err := src.Fetch(ctx)
		if err == nil {
			opts := pgx.TxOptions{}
			if dry {
				opts.AccessMode = pgx.ReadOnly
			}
			err = pgx.BeginTxFunc(ctx, pool, opts, func(tx pgx.Tx) error {
				return syncIndex(ctx, tx, src, tickers, day, dry, &rep)
			})
		}
		if err != nil {
			rep = IndexReport{Ticker: src.Ticker, Err: fmt.Errorf("%s (%s): %w", src.Name, src.URL, err)}
		}
		out = append(out, rep)
		if ctx.Err() != nil {
			break
		}
	}
	return out
}

func syncIndex(ctx context.Context, tx pgx.Tx, src vendors.IndexSource, tickers []string, day time.Time,
	dry bool, rep *IndexReport,
) error {
	var indexID int64 // 0 in a dry run for an index not created yet
	var err error
	if dry {
		err = tx.QueryRow(ctx, "SELECT id FROM market.index WHERE ticker = $1", src.Ticker).Scan(&indexID)
		if errors.Is(err, pgx.ErrNoRows) {
			err = nil
		}
	} else {
		err = tx.QueryRow(ctx, `
			INSERT INTO market.index (ticker, name) VALUES ($1, $2)
			ON CONFLICT (ticker) DO UPDATE SET name = EXCLUDED.name
			RETURNING id`, src.Ticker, src.Name).Scan(&indexID)
	}
	if err != nil {
		return fmt.Errorf("index row: %w", err)
	}

	// The securities holding the source's tickers now.
	rows, err := tx.Query(ctx, `
		SELECT ticker, security_id FROM market.security_listing
		WHERE valid_to IS NULL AND ticker = ANY($1)`, tickers)
	if err != nil {
		return err
	}
	holder := map[string]int64{}
	for rows.Next() {
		var t string
		var id int64
		if err := rows.Scan(&t, &id); err != nil {
			rows.Close()
			return err
		}
		holder[t] = id
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	want := map[int64]bool{}
	for _, t := range tickers {
		if id, ok := holder[t]; ok {
			want[id] = true
		} else {
			rep.Unresolved = append(rep.Unresolved, t)
		}
	}
	sort.Strings(rep.Unresolved)

	current := map[int64]bool{}
	rows, err = tx.Query(ctx, `SELECT security_id FROM market.index_membership WHERE index_id = $1 AND valid_to IS NULL`, indexID)
	if err != nil {
		return err
	}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		current[id] = true
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if float64(len(want)) < minIndexShare*float64(len(current)) {
		return fmt.Errorf("%d of the source's tickers resolve, fewer than %.0f%% of the index's %d members",
			len(want), minIndexShare*100, len(current))
	}

	rep.Members = len(want)
	for id := range current {
		if !want[id] {
			rep.Ended++
		}
	}
	for id := range want {
		if !current[id] {
			rep.Added++
		}
	}
	if dry {
		return nil
	}
	for id := range current {
		if !want[id] {
			if _, err := tx.Exec(ctx, `UPDATE market.index_membership SET valid_to = $3
				WHERE index_id = $1 AND security_id = $2 AND valid_to IS NULL`, indexID, id, day); err != nil {
				return fmt.Errorf("end membership of security %d: %w", id, err)
			}
		}
	}
	for id := range want {
		if current[id] {
			continue
		}
		// A membership that ended today reopens: valid_from is in the key.
		tag, err := tx.Exec(ctx, `UPDATE market.index_membership SET valid_to = NULL
			WHERE index_id = $1 AND security_id = $2 AND valid_to = $3`, indexID, id, day)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			if _, err := tx.Exec(ctx, `INSERT INTO market.index_membership (index_id, security_id, valid_from)
				VALUES ($1, $2, $3)`, indexID, id, day); err != nil {
				return fmt.Errorf("start membership of security %d: %w", id, err)
			}
		}
	}
	return nil
}
