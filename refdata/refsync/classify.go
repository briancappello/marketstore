package refsync

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"
)

// Classification sources (market.classification.source).
const (
	SourceYahoo          = "yahoo"
	SourceInferredSIC    = "inferred_sic"
	SourceInferredNasdaq = "inferred_nasdaq"
)

// A learned mapping key must be backed by this many Yahoo-classified tickers,
// and its most common sector must hold this share of them (fin's values).
const (
	minSupport = 3
	minShare   = 0.6
)

// Classification is a security's sector and industry, and where they came
// from. All empty is unclassified.
type Classification struct {
	Sector, Industry, Source string
}

// SectorIndustry is Yahoo's answer for a ticker.
type SectorIndustry struct{ Sector, Industry string }

// modalMap maps each key to its most common value, keeping only keys backed
// by minSupport pairs whose most common value has minShare of them. Ties go
// to the alphabetically first value.
func modalMap(pairs [][2]string) map[string]string {
	counts := map[string]map[string]int{}
	for _, p := range pairs {
		if p[0] == "" || p[1] == "" {
			continue
		}
		if counts[p[0]] == nil {
			counts[p[0]] = map[string]int{}
		}
		counts[p[0]][p[1]]++
	}
	out := map[string]string{}
	for key, c := range counts {
		total, best, bestN := 0, "", 0
		for v, n := range c {
			total += n
			if n > bestN || (n == bestN && v < best) {
				best, bestN = v, n
			}
		}
		if total >= minSupport && float64(bestN)/float64(total) >= minShare {
			out[key] = best
		}
	}
	return out
}

// Classify decides every ticker's classification (fin.classification.classify):
// Yahoo's answer first; for a ticker whose Yahoo fetch failed (nil in yahoo,
// failed[t] true), a classification that already came from Yahoo is kept.
// Otherwise the sector is inferred from the SIC code, then the Nasdaq
// screener industry, using the sector most Yahoo-classified tickers with that
// code or industry have. Inferred rows get no industry.
func Classify(tickers []string, yahoo map[string]SectorIndustry, failed map[string]bool,
	sic, nasdaqIndustry map[string]string, current map[string]Classification,
) map[string]Classification {
	decided := map[string]Classification{}
	for _, t := range tickers {
		if a, ok := yahoo[t]; ok && a.Sector != "" {
			decided[t] = Classification{Sector: a.Sector, Industry: a.Industry, Source: SourceYahoo}
		} else if failed[t] && current[t].Source == SourceYahoo {
			decided[t] = current[t]
		}
	}
	var bySIC, byNasdaq [][2]string
	for t, c := range decided {
		bySIC = append(bySIC, [2]string{sic[t], c.Sector})
		byNasdaq = append(byNasdaq, [2]string{nasdaqIndustry[t], c.Sector})
	}
	sicSector, nasdaqSector := modalMap(bySIC), modalMap(byNasdaq)
	for _, t := range tickers {
		if _, ok := decided[t]; ok {
			continue
		}
		switch {
		case sicSector[sic[t]] != "":
			decided[t] = Classification{Sector: sicSector[sic[t]], Source: SourceInferredSIC}
		case nasdaqSector[nasdaqIndustry[t]] != "":
			decided[t] = Classification{Sector: nasdaqSector[nasdaqIndustry[t]], Source: SourceInferredNasdaq}
		default:
			decided[t] = Classification{}
		}
	}
	return decided
}

// ApplyResult counts what Apply wrote.
type ApplyResult struct {
	Changed           int
	Cleared           int
	Sources           map[string]int
	RemovedSectors    []string
	RemovedIndustries []string
}

// Apply writes decided classifications (by security id) and SIC codes,
// clears the pre-Yahoo classifications of securities outside the universe
// (fin's superseded), and removes sectors and industries nothing refers to.
// Each Yahoo industry is attached to the sector Yahoo gives it.
func Apply(ctx context.Context, tx pgx.Tx, ids map[string]int64, decided map[string]Classification,
	sic map[string]string, now time.Time,
) (ApplyResult, error) {
	res := ApplyResult{Sources: map[string]int{}}
	sectors, err := names(ctx, tx, "SELECT name, id FROM market.sector")
	if err != nil {
		return res, err
	}
	industries, err := names(ctx, tx, "SELECT name, id FROM market.industry")
	if err != nil {
		return res, err
	}
	ensure := func(table string, ids map[string]int64, name string) (int64, error) {
		if id, ok := ids[name]; ok || name == "" {
			return id, nil
		}
		var id int64
		err := tx.QueryRow(ctx, "INSERT INTO market."+table+" (name) VALUES ($1) RETURNING id", name).Scan(&id)
		ids[name] = id
		return id, err
	}

	tickers := make([]string, 0, len(decided))
	for t := range decided {
		tickers = append(tickers, t)
	}
	sort.Strings(tickers)
	for _, t := range tickers {
		c := decided[t]
		sid, err := ensure("sector", sectors, c.Sector)
		if err != nil {
			return res, fmt.Errorf("create sector %q: %w", c.Sector, err)
		}
		iid, err := ensure("industry", industries, c.Industry)
		if err != nil {
			return res, fmt.Errorf("create industry %q: %w", c.Industry, err)
		}
		if c.Source == SourceYahoo && sid != 0 && iid != 0 {
			if _, err := tx.Exec(ctx, "UPDATE market.industry SET sector_id = $1 WHERE id = $2 AND sector_id IS DISTINCT FROM $1", sid, iid); err != nil {
				return res, fmt.Errorf("attach industry %q: %w", c.Industry, err)
			}
		}
		res.Sources[c.Source]++
		tag, err := tx.Exec(ctx, `
			INSERT INTO market.classification (security_id, sector_id, industry_id, source, sic_code, classified_at)
			VALUES ($1, nullif($2, 0), nullif($3, 0), nullif($4, ''), nullif($5, ''), $6)
			ON CONFLICT (security_id) DO UPDATE SET
				sector_id = EXCLUDED.sector_id, industry_id = EXCLUDED.industry_id, source = EXCLUDED.source,
				sic_code = coalesce(EXCLUDED.sic_code, market.classification.sic_code),
				classified_at = EXCLUDED.classified_at
			WHERE (market.classification.sector_id, market.classification.industry_id,
			       market.classification.source, market.classification.sic_code)
			      IS DISTINCT FROM (EXCLUDED.sector_id, EXCLUDED.industry_id, EXCLUDED.source,
			       coalesce(EXCLUDED.sic_code, market.classification.sic_code))`,
			ids[t], sid, iid, c.Source, sic[t], now)
		if err != nil {
			return res, fmt.Errorf("classify %s: %w", t, err)
		}
		res.Changed += int(tag.RowsAffected())
	}

	// A sector from before Yahoo's scheme, on a security outside the
	// universe, would keep that scheme's sectors alive next to Yahoo's.
	tag, err := tx.Exec(ctx, `
		UPDATE market.classification c SET sector_id = NULL, industry_id = NULL
		WHERE c.source IS NULL AND (c.sector_id IS NOT NULL OR c.industry_id IS NOT NULL)
		  AND NOT EXISTS (SELECT 1 FROM market.universe u WHERE u.security_id = c.security_id)`)
	if err != nil {
		return res, fmt.Errorf("clear superseded classifications: %w", err)
	}
	res.Cleared = int(tag.RowsAffected())

	rows, err := tx.Query(ctx, `
		DELETE FROM market.industry i
		WHERE NOT EXISTS (SELECT 1 FROM market.classification c WHERE c.industry_id = i.id)
		RETURNING name`)
	if err != nil {
		return res, fmt.Errorf("remove unused industries: %w", err)
	}
	if res.RemovedIndustries, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
		return res, err
	}
	rows, err = tx.Query(ctx, `
		DELETE FROM market.sector s
		WHERE NOT EXISTS (SELECT 1 FROM market.classification c WHERE c.sector_id = s.id)
		  AND NOT EXISTS (SELECT 1 FROM market.industry i WHERE i.sector_id = s.id)
		RETURNING name`)
	if err != nil {
		return res, fmt.Errorf("remove unused sectors: %w", err)
	}
	if res.RemovedSectors, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
		return res, err
	}
	sort.Strings(res.RemovedIndustries)
	sort.Strings(res.RemovedSectors)
	return res, nil
}

func names(ctx context.Context, tx pgx.Tx, q string) (map[string]int64, error) {
	rows, err := tx.Query(ctx, q)
	if err != nil {
		return nil, err
	}
	out := map[string]int64{}
	for rows.Next() {
		var name string
		var id int64
		if err := rows.Scan(&name, &id); err != nil {
			rows.Close()
			return nil, err
		}
		out[name] = id
	}
	rows.Close()
	return out, rows.Err()
}
