package refdata

import (
	"context"
	"fmt"
)

// Classification is an equity's sector and industry. Either is empty when
// the equity has none.
type Classification struct {
	Ticker   string
	Sector   string
	Industry string
}

// Classifications reads the sector and industry of every equity in the
// universe, sorted by ticker. Equities without a classification are included,
// with empty names, as the sector and industry aggregates expect.
func (s *Store) Classifications(ctx context.Context) ([]Classification, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT u.ticker, coalesce(sec.name, ''), coalesce(ind.name, '')
		FROM `+Schema+`.universe u
		LEFT JOIN `+Schema+`.classification c ON c.security_id = u.security_id
		LEFT JOIN `+Schema+`.sector sec ON sec.id = c.sector_id
		LEFT JOIN `+Schema+`.industry ind ON ind.id = c.industry_id
		WHERE u.kind = 'equity'
		ORDER BY u.ticker`)
	if err != nil {
		return nil, fmt.Errorf("read classifications: %w", err)
	}
	defer rows.Close()
	var out []Classification
	for rows.Next() {
		var c Classification
		if err := rows.Scan(&c.Ticker, &c.Sector, &c.Industry); err != nil {
			return nil, fmt.Errorf("read classifications: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read classifications: %w", err)
	}
	return out, nil
}
