# Notes: refdata-postgres-schemas

## Pre-cut-over universe refresh on taichi (2026-11-28)

The cut-over freezes the universe until the Go sync ships (design: Risks). taichi's universe was four months stale: `fin sync-symbols` last ran on 2026-08-02. So `fin sync` (`fin` `26829a2`) was applied first, with the user's approval after a dry run.

- **Backup before the run:** `~/backups/fa_techan-taichi-20261128-1329-pre-fin-sync.dump` (taichi). Log: `~/backups/fin-sync-20261128-apply.log`.
- **Command:** `uv run fin sync --force-delist` from `~/dev/fa-techan`. `--force-delist` was needed because the percentage cap (which D7 replaces) refused the 351-row backlog.
- **Result:**
  - 632 added, 351 delisted (dated 2026-11-28), 60 deactivated, 1 reactivated (PSNYW: the same security, FIGI `BBG017H4W5K7`, Massive `list_date` 2022-06-24).
  - 28 NASDAQ tiers corrected, 10 symbols now untradable on Alpaca.
  - Classification: 5,957 from Yahoo, 115 inferred from SIC, 54 from the Nasdaq industry, 28 unclassified; 185 equities written.
  - Indexes: DJI 30, DJT 20, DJU 15, NASDAQ-100 101 (+1/−3), S&P 500 503 (+13/−10).
- **Verified:** 12,994 assets. The active universe (`asset WHERE is_active AND delisted IS NULL`, marketstore's `symbols_query`) is 12,016, equal to Massive ∩ tradable-on-Alpaca, with no difference either way.
- **marketstore** still ingests its startup universe until its next restart, which is the cut-over (task 5.2). The 632 new symbols are backfilled from `query_start` then.
- **This is the baseline** that task 5.2 step 8 compares the migrated universe against: 12,016 tickers.
