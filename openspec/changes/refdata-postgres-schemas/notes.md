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

## 0.1 Test baseline (2026-11-28)

Commits: marketstore `c92d19ee`, marketstore-watchlists `3466939`, fin `26829a2`, fa-techan `97f455f`.

- **marketstore:** `go test ./contrib/massive/... ./contrib/watchlist/... ./utils/... ./internal/di/... ./cmd/...`: every package `ok`, none failing. Packages with no tests: `backfill/*/cmd`, `massive/metrics`, `contrib/watchlist`, `utils/log`, `utils/stats`, `utils/test`, `cmd`, `cmd/create`, `cmd/estimate`, `cmd/tool`, `cmd/tool/integrity`, `cmd/tool/wal`.
- **marketstore-watchlists:** `go test ./...`: all `ok`.
- **fin:** `uv run pytest --ignore=tests/test_cache.py`: 264 passed, 1 failed (`tests/bt/test_watchlist_streaming_integration.py::TestTopGainersNasdaq100::test_top_10_at_checkpoints`). Without `--ignore`, the import error in `tests/test_cache.py` stops collection. Both failures predate this change.
- **fa-techan:** `uv run pytest`: 358 passed, 11 deselected, none failing.

## 0.2 Identity coverage of the universe (2026-11-28)

Massive reference tickers against taichi's 12,016-ticker universe (all 12,016 are on Massive):

| | Count | Share |
|---|---|---|
| composite FIGI | 10,691 | 88.97% |
| CIK | 10,116 | 84.19% |
| no composite FIGI | 1,325 | 11.03% (1,319 equities, 5 bonds, 1 ETF) |
| FIGI collisions (one FIGI on several tickers, whole Massive list) | 0 | |

**Below the 95% threshold, so D5 is revisited with the user before section 3.** The gaps are not only new listings. `ACGL` (Arch Capital, listed 1995, an S&P 500 member) has no composite or share-class FIGI on either the list or the details endpoint, while `AAPL` has both. The gap is in Massive's data.

## 0.3 Scratch dump (2026-11-28)

`~/backups/fa_techan-taichi-20261128-1347-post-fin-sync.dump` (taichi), copied to p1 as `/tmp/opencode/fa_techan-post-sync.dump`. It restores into `refdata_scratch` (`TEMPLATE template0`) with 0 errors: 35 tables in `public`, 12,994 assets, 12,016 active.

### OpenFIGI as a second FIGI source (measured 2026-11-28)

The 1,325 universe tickers without a Massive FIGI were looked up in OpenFIGI's mapping API (`idType: TICKER`, `exchCode: US`, no API key):

- **Found:** 1,031 (77.8%). One ticker had several matches. For `AAPL`, OpenFIGI returns the same composite FIGI as Massive (`BBG000B9XRY4`).
- **Not found:** 294: 289 equities, mostly preferred shares and exchange-listed bonds (`ACGLN`, `AGNCL`, `ADAMG`, ...), plus 5 bonds. OpenFIGI likely lists those under a different ticker form; that was not explored.
- **Combined coverage:** Massive, then OpenFIGI, gives 11,722 of 12,016 (97.55%), with 0 FIGI collisions.
