package refsync

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/alpacahq/marketstore/v4/refdata/vendors"
)

// querier is what reading the state needs: a pool or a transaction.
type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// LoadKnown reads every security with its open ticker.
func LoadKnown(ctx context.Context, q querier) ([]Known, error) {
	rows, err := q.Query(ctx, `
		SELECT s.id, coalesce(s.composite_figi, ''), coalesce(s.cik, ''), s.in_universe, coalesce(l.ticker, ''),
		       coalesce(last.ticker, ''), last.valid_to
		FROM market.security s
		LEFT JOIN market.security_listing l ON l.security_id = s.id AND l.valid_to IS NULL
		LEFT JOIN LATERAL (
			SELECT ticker, valid_to FROM market.security_listing p
			WHERE p.security_id = s.id AND l.id IS NULL
			ORDER BY p.valid_to DESC NULLS LAST, p.id DESC LIMIT 1
		) last ON true
		ORDER BY s.id`)
	if err != nil {
		return nil, fmt.Errorf("read the securities: %w", err)
	}
	defer rows.Close()
	var out []Known
	for rows.Next() {
		var k Known
		var ended *time.Time
		if err := rows.Scan(&k.ID, &k.CompositeFIGI, &k.CIK, &k.InUniverse, &k.OpenTicker, &k.LastTicker, &ended); err != nil {
			return nil, fmt.Errorf("read the securities: %w", err)
		}
		if ended != nil {
			k.LastEnded = *ended
		}
		out = append(out, k)
	}
	return out, rows.Err()
}

// micToExchange and exchangeNames are fin sync's MIC_TO_EXCHANGE_KEY and
// EXCHANGE_KEY_NAMES: the exchanges a new security may list on.
var (
	micToExchange = map[string]string{
		"XNYS": "NYSE", "XNAS": "NASDAQ", "XASE": "AMEX", "ARCX": "ARCA", "BATS": "BATS", "OOTC": "OTC",
	}
	exchangeNames = map[string]string{
		"NYSE": "New York Stock Exchange", "NASDAQ": "NASDAQ",
		"NASDAQ_GS": "NASDAQ Global Select Market", "NASDAQ_GM": "NASDAQ Global Market",
		"NASDAQ_CM": "NASDAQ Capital Market", "AMEX": "NYSE American", "ARCA": "NYSE Arca",
		"BATS": "Cboe BZX", "OTC": "OTC Markets", "TXSE": "Texas Stock Exchange",
	}
)

// ResolveMarket gives a new security's market and exchange: Massive's
// primary exchange, else Alpaca's (Massive has none for new exchanges such as
// TXSE), and a NASDAQ listing's tier from the screener. ok is false for an
// exchange the universe does not take.
func ResolveMarket(n NewSecurity, submarkets map[string]string) (market, exchange string, ok bool) {
	exchange = micToExchange[n.MIC]
	if exchange == "" {
		exchange = n.AlpacaExchange
	}
	if _, known := exchangeNames[exchange]; !known || exchange == "" {
		return "", "", false
	}
	market = exchange
	if exchange == "NASDAQ" {
		if tier := submarkets[n.Ticker]; tier != "" {
			market = tier
		}
	}
	return market, exchange, true
}

// UniverseInput is what applying the universe plan needs besides the plan.
type UniverseInput struct {
	Plan       Plan
	Known      []Known
	Details    map[string]vendors.MassiveDetails // of the new securities
	Submarkets map[string]string
	Alpaca     []vendors.AlpacaAsset
	Now        time.Time
}

// ApplyUniverse writes the plan in tx. Listings end on the sync date (New
// York's) and new ones start on it. It returns the counts to record, which add to the plan's.
func ApplyUniverse(ctx context.Context, tx pgx.Tx, in UniverseInput) (map[string]int, []string, error) {
	p := in.Plan
	counts := map[string]int{}
	day := syncDate(in.Now)

	// 1. End listings first, so the open-ticker and open-security indexes
	// accept the renames and new listings (also chains: A to B, B to C).
	var ending []int64
	ending = append(ending, p.Close...)
	for _, r := range p.Rename {
		if r.From != "" {
			ending = append(ending, r.ID)
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE market.security_listing SET valid_to = $2
		WHERE security_id = ANY($1) AND valid_to IS NULL`, ending, day); err != nil {
		return nil, nil, fmt.Errorf("end listings: %w", err)
	}
	if err := setUniverse(ctx, tx, p.Close, false, in.Now); err != nil {
		return nil, nil, err
	}

	// 2. Renames and returns open their new listing.
	for _, r := range p.Rename {
		if _, err := tx.Exec(ctx, `INSERT INTO market.security_listing (security_id, ticker, valid_from)
			VALUES ($1, $2, $3)`, r.ID, r.To, day); err != nil {
			return nil, nil, fmt.Errorf("list security %d as %s: %w", r.ID, r.To, err)
		}
	}
	// Coverage says which bars are stored, and bars are stored by ticker. A
	// security under a ticker it did not hold before has none there yet, so
	// its coverage starts again and the new ticker gets its whole history.
	// A security that returns under its last ticker keeps its coverage: only
	// the gap since its delisting is missing.
	previous := map[int64]string{}
	for _, k := range in.Known {
		previous[k.ID] = firstNonEmpty(k.OpenTicker, k.LastTicker)
	}
	var moved []int64
	for _, r := range p.Rename {
		if previous[r.ID] != r.To {
			moved = append(moved, r.ID)
		}
	}
	tag, err := tx.Exec(ctx, "DELETE FROM market.security_vendor_coverage WHERE security_id = ANY($1)", moved)
	if err != nil {
		return nil, nil, fmt.Errorf("reset the coverage of renamed securities: %w", err)
	}
	counts["coverage_reset"] = int(tag.RowsAffected())

	for _, id := range p.Identity {
		if _, err := tx.Exec(ctx, `UPDATE market.security
			SET composite_figi = coalesce(nullif($2, ''), composite_figi), cik = coalesce(nullif($3, ''), cik)
			WHERE id = $1`, id.ID, id.CompositeFIGI, id.CIK); err != nil {
			return nil, nil, fmt.Errorf("record the identity of security %d: %w", id.ID, err)
		}
	}
	if err := setUniverse(ctx, tx, p.Deactivate, false, in.Now); err != nil {
		return nil, nil, err
	}
	if err := setUniverse(ctx, tx, p.Reactivate, true, in.Now); err != nil {
		return nil, nil, err
	}

	// 3. New securities.
	markets := map[string]int64{}
	var skipped []string
	for _, n := range p.New {
		market, exchange, ok := ResolveMarket(n, in.Submarkets)
		if !ok {
			skipped = append(skipped, n.Ticker)
			continue
		}
		marketID, cached := markets[market]
		if !cached {
			var err error
			if marketID, err = ensureMarket(ctx, tx, market, exchange, n.MIC); err != nil {
				return nil, nil, err
			}
			markets[market] = marketID
		}
		d := in.Details[n.Ticker]
		name := firstNonEmpty(d.Name, n.Name, n.Ticker)
		var listed *time.Time
		if t, err := time.Parse("2006-01-02", d.ListDate); err == nil {
			listed = &t
		}
		var id int64
		err := tx.QueryRow(ctx, `
			INSERT INTO market.security (kind, name, description, in_universe, universe_changed_at, market_id,
				first_listed, composite_figi, share_class_figi, cik)
			VALUES ($1, $2, nullif($3, ''), true, $4, $5, $6, nullif($7, ''), nullif($8, ''), nullif($9, ''))
			RETURNING id`,
			n.Kind, name, d.Description, in.Now, marketID, listed, n.CompositeFIGI, n.ShareClassFIGI, n.CIK).Scan(&id)
		if err != nil {
			return nil, nil, fmt.Errorf("create security %s: %w", n.Ticker, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO market.security_listing (security_id, ticker, valid_from)
			VALUES ($1, $2, $3)`, id, n.Ticker, day); err != nil {
			return nil, nil, fmt.Errorf("list %s: %w", n.Ticker, err)
		}
	}
	counts["added"] = len(p.New) - len(skipped)
	counts["skipped_exchange"] = len(skipped)

	// 4. Alpaca tradability of every open listing, and the NASDAQ tiers of
	// securities still on the generic NASDAQ market (fin sync's correction).
	symbols, flags := make([]string, len(in.Alpaca)), make([]bool, len(in.Alpaca))
	for i, a := range in.Alpaca {
		symbols[i], flags[i] = a.Symbol, a.Tradable
	}
	tag, err = tx.Exec(ctx, `
		INSERT INTO market.broker_tradability (security_id, broker_id, ticker, is_tradable, last_seen)
		SELECT l.security_id, b.id, a.symbol, a.tradable, $3
		FROM unnest($1::text[], $2::bool[]) AS a(symbol, tradable)
		JOIN market.security_listing l ON l.ticker = a.symbol AND l.valid_to IS NULL
		CROSS JOIN market.broker b WHERE b.key = 'alpaca'
		ON CONFLICT (security_id, broker_id) DO UPDATE
		SET ticker = EXCLUDED.ticker, is_tradable = EXCLUDED.is_tradable, last_seen = EXCLUDED.last_seen`,
		symbols, flags, in.Now)
	if err != nil {
		return nil, nil, fmt.Errorf("record alpaca tradability: %w", err)
	}
	counts["alpaca_seen"] = int(tag.RowsAffected())
	if tag, err = tx.Exec(ctx, `
		UPDATE market.broker_tradability t SET is_tradable = false
		FROM market.broker b
		WHERE b.id = t.broker_id AND b.key = 'alpaca' AND t.is_tradable AND t.last_seen < $1`, in.Now); err != nil {
		return nil, nil, fmt.Errorf("record alpaca tradability: %w", err)
	}
	counts["newly_untradable"] = int(tag.RowsAffected())

	tierTickers, tiers := make([]string, 0, len(in.Submarkets)), make([]string, 0, len(in.Submarkets))
	for t, tier := range in.Submarkets {
		tierTickers, tiers = append(tierTickers, t), append(tiers, tier)
	}
	if tag, err = tx.Exec(ctx, `
		UPDATE market.security s SET market_id = tm.id
		FROM unnest($1::text[], $2::text[]) AS x(ticker, tier)
		JOIN market.security_listing l ON l.ticker = x.ticker AND l.valid_to IS NULL
		JOIN market.market tm ON tm.abbrev = x.tier
		WHERE s.id = l.security_id AND s.in_universe
		  AND s.market_id = (SELECT id FROM market.market WHERE abbrev = 'NASDAQ')`, tierTickers, tiers); err != nil {
		return nil, nil, fmt.Errorf("correct nasdaq tiers: %w", err)
	}
	counts["nasdaq_tier_corrected"] = int(tag.RowsAffected())
	sort.Strings(skipped)
	return counts, skipped, nil
}

func setUniverse(ctx context.Context, tx pgx.Tx, ids []int64, in bool, now time.Time) error {
	if len(ids) == 0 {
		return nil
	}
	_, err := tx.Exec(ctx, `UPDATE market.security SET in_universe = $2, universe_changed_at = $3
		WHERE id = ANY($1) AND in_universe <> $2`, ids, in, now)
	if err != nil {
		return fmt.Errorf("set in_universe=%v: %w", in, err)
	}
	return nil
}

// ensureMarket returns the market's id, creating it (and its exchange) in the
// United States as fin sync did. NASDAQ's tiers belong to the NASDAQ exchange.
func ensureMarket(ctx context.Context, tx pgx.Tx, market, exchange, mic string) (int64, error) {
	var id int64
	err := tx.QueryRow(ctx, "SELECT id FROM market.market WHERE abbrev = $1", market).Scan(&id)
	if err == nil {
		return id, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("market %s: %w", market, err)
	}
	var exchangeID int64
	err = tx.QueryRow(ctx, "SELECT id FROM market.exchange WHERE abbrev = $1", exchange).Scan(&exchangeID)
	if errors.Is(err, pgx.ErrNoRows) {
		err = tx.QueryRow(ctx, `INSERT INTO market.exchange (abbrev, mic, name) VALUES ($1, nullif($2, ''), $3)
			RETURNING id`, exchange, micOf(exchange, mic), exchangeNames[exchange]).Scan(&exchangeID)
	}
	if err != nil {
		return 0, fmt.Errorf("exchange %s: %w", exchange, err)
	}
	err = tx.QueryRow(ctx, `
		INSERT INTO market.market (abbrev, name, exchange_id, country_id)
		SELECT $1, $2, $3, id FROM market.country WHERE iso_code = 'US'
		RETURNING id`, market, exchangeNames[market], exchangeID).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("create market %s: %w", market, err)
	}
	return id, nil
}

// micOf is the MIC to record for a new exchange: Massive's, when it is that
// exchange's.
func micOf(exchange, mic string) string {
	if micToExchange[mic] == exchange {
		return mic
	}
	return ""
}

func firstNonEmpty(s ...string) string {
	for _, v := range s {
		if v != "" {
			return v
		}
	}
	return ""
}
