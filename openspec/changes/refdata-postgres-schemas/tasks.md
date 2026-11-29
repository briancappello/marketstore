Tasks marked **[fin]** or **[fa-techan]** are done in those repositories. Each is committed there and recorded here by commit.

## 0. Baseline and measurement

- [x] 0.1 Record the test baseline in `notes.md`: `go test ./contrib/massive/... ./contrib/watchlist/... ./utils/... ./internal/di/... ./cmd/...` per package, `fin`'s `uv run pytest` (known: `tests/test_cache.py` import error, `test_top_10_at_checkpoints` failing), and `fa-techan`'s test suite.
- [x] 0.2 Measure identity coverage of taichi's current universe from Massive's reference tickers (read-only): the share with a composite FIGI, the share with a CIK, and FIGI collisions between tickers. Verify by recording the numbers in `notes.md`. If FIGI coverage is under 95%, revisit D5 with the user before section 3.
- [x] 0.3 Take a fresh `pg_dump -Fc` of taichi's `fa_techan` for scratch restores on p1. Verify that it restores into a `TEMPLATE template0` database with 0 errors.

## 1. `market` schema and migrations (marketstore)

- [x] 1.1 Add `refdata/` with goose, embedded SQL migrations, the `market.goose_db_version` table and the advisory lock. Add `marketstore tool refdata migrate|status`. Verify with a test against a throwaway Postgres: two concurrent `migrate` runs apply each version once, and `status` lists applied and pending versions.
- [x] 1.2 `refdata/bootstrap.sql` (D1): an idempotent script that creates the `marketstore` and `market_reader` roles if missing (no passwords in the file), creates schema `market` owned by `marketstore`, and transfers ownership of the D4 inventory's marketstore tables in `public` to `marketstore`. Verify: run it twice on a restored dump as the superuser, with no error, and every listed table (and its sequences) is owned by `marketstore`.
- [x] 1.3 Migration `00001_adopt` (D3): move the existing reference tables from `public` with `DO` blocks, or create them on a fresh database, then grant `USAGE`, `SELECT, REFERENCES` to `fa_techan`, `SELECT` to `market_reader`, and the same as default privileges. Verify by running bootstrap plus migrate against both an empty database and taichi's restored dump. A schema-only `pg_dump -n market` of the two must be identical, and row counts and max ids on the dump are unchanged.
- [x] 1.4 Reshaping migrations (D4):
  - fold `equity`/`etf`/`adr`/`bond` into `security`, with `listed` becoming `first_listed` and `is_active` becoming `in_universe`;
  - create `security_listing` from tickers (`valid_from = listed`, `valid_to = delisted`), with both partial unique indexes;
  - move the classification columns of `equity` and `adr` into `classification`;
  - rename `asset_data_vendor` and `asset_broker`;
  - turn `equity_index` into `index_membership` with periods;
  - add `yahoo_profile_cache` and `sync_run`.

  Verify on taichi's dump:
  - The universe query returns the same 12,016 tickers (the baseline after the pre-cut-over sync, `notes.md`) as `asset WHERE is_active AND delisted IS NULL` did.
  - Every security id and `first_listed` is preserved.
  - Opening a second listing for an open ticker fails, and so does a second open listing for one security.
- [x] 1.5 Grants (D1). Verify with a test after bootstrap and migrate:
  - the `fa_techan` role's `UPDATE market.security` fails with `permission denied`;
  - a foreign key from a `fa_techan`-owned table to `market.security` can be created;
  - `market_reader` can read a table created by a later scratch migration.

## 2. `sql:` configuration and the `refdata` API (marketstore)

- [x] 2.1 Parse the `sql:` section (`dsn`, `sync.*`) in `utils`. Open a process-wide `refdata` instance at startup, wire it through `internal/di`, and expose it as `refdata.Default()`. Master or replica follows `replication.master_host`. A master migrates before plugins start; a replica checks the version only. Verify with tests: without `sql:`, startup succeeds and `Default()` is nil; a replica against an older schema logs both versions and does not migrate.
- [x] 2.2 `Universe()` (id, ticker, `first_listed`), `SubscribeUniverse()`, `Classifications()` and `Coverage`, with tests against a throwaway Postgres. Verify that a universe change is delivered to subscribers as an add/remove delta.
- [x] 2.3 Errors for the removed keys (`symbols_dsn`, `symbols_query`, `sync_queries`; aggregate `dsn`/`query`), at startup and in both backfill commands. Verify with one config test per key, asserting the error names the key and `sql:`.

## 3. Readers switch to `refdata` (marketstore, marketstore-watchlists)

- [x] 3.1 `contrib/massive` takes its universe from `refdata.Default()` and records coverage through `Coverage`, replacing `FetchSymbolsFromDB` and `sync_queries`. `first_listed` fills `SymbolInfo.ListingDate`. Verify with the existing massive tests (adapted), plus a test that coverage reads and writes hit `market.security_vendor_coverage` for the right security id.
- [x] 3.2 Live universe (D9): on a delta, update the plugin's `SymbolInfos` and stream topics under a lock. If a connection is live, also call `AddTickers`/`RemoveTickers` and queue a backfill for added tickers. Verify with tests:
  - With no connection, a delta changes the set that the next overnight backfill and the next connect use.
  - With a fake WebSocket server, an added ticker is subscribed without a reconnect and gets a backfill request.
  - A removed ticker is unsubscribed, and its buckets remain.
- [x] 3.3 Split ingestion covers the current universe (`specs/massive/split-ingestion`). Verify with a test: a ticker added after the last split sync is covered by the next one without a restart.
- [x] 3.4 The `marketstore-watchlists` sector and industry aggregates read `refdata.Default().Classifications()` instead of their own DSN and query, keeping the background reload and backoff. Verify with the plugin's tests, plus a check that the plugin still builds against the host (`make build` rebuilds `watchlist.so`). Update its README.
- [x] 3.5 Backfill commands (`backfill/flatfiles/cmd`, `backfill/rest/cmd`): open `refdata` from the `sql:` section of `mkts.yml`, check the schema version without migrating, and use `Universe()` and `Coverage`. Verify with their adapted tests, plus a run of each against a scratch database that reads the universe and writes coverage for the right security id.

## 4. Python side **[fin]**, **[fa-techan]**

- [x] 4.1 **[fin]** One registry, schema-tagged models (D11): `fin.db.market` maps `market` read-only with the `before_flush` guard, and domain models move to schema `fin`. Delete `IntradayBar`, `DataItem`, `DataItemVendor`, `Stats`. Verify with a test that flushing a market object raises, and that the suite stays at its baseline.
- [x] 4.2 **[fin]** `fin.user` (D13). Add `security_id` to `position`, `order`, `trading_signal` and `research_hit`; rename `watchlist_asset` to `watchlist_security`; add the `watchlist.user_id` FK. Verify with model tests that a watchlist and its securities round-trip with a user.
- [x] 4.3 **[fin]** A new alembic baseline for schema `fin` that adopts the existing tables (D4 inventory), drops `intraday_bar`, `data_item`, `data_item_vendor` and `stats` if they exist, and uses `fin.alembic_version` with `include_object` limited to `fin` (D12). Verify on taichi's dump, after task 1.4: `upgrade` adopts and stamps; autogenerate then reports no changes; it never emits DDL for `market`; a fresh database reaches the same schema.
- [x] 4.4 **[fin]** Contract test: CI starts Postgres, runs `marketstore tool refdata migrate` from a pinned marketstore build, reflects `market`, and compares it with `fin.db.market`. Verify that it passes, then fails when a column is renamed in a scratch migration.
- [x] 4.5 **[fa-techan]** Its own alembic env with `web.alembic_version`, the `requires_fin` check, and `db upgrade` running `fin` first. Move `access_token` to `web`, split `user` into `fin.user` (integer ids preserved) and `web.user_auth`, and make `User` a joined-table subclass over `web.user_auth`. Verify with tests: register, log in and token auth work through fastapi-users; a `web` revision whose `requires_fin` is missing refuses to run.
- [x] 4.6 **[fa-techan]** Admin: delete the views for the removed models, and make the market-table views (sector, industry, exchange, market, index, country, currency, equity) read-only. Verify that the admin loads and that the market views offer no create, edit or delete.

## 5. Cut-over on taichi (needs the user's approval)

- [x] 5.1 Rehearse the full cut-over on a p1 scratch database restored from task 0.3: bootstrap, the marketstore migrations, the `fin` and `fa-techan` upgrades, then start a scratch marketstore against it and run both backfill commands with `-symbols` set to one ticker and a one-day `-from`/`-to` range. Verify that the universe equals the pre-migration query and that the fa-techan app logs in an existing user. Record the elapsed time of each step in `notes.md`.
- [x] 5.2 Deploy `master` to taichi or p1 only here: from 2.3 on, it refuses their current `mkts.yml` (`notes.md`). Record in `notes.md`: taichi's marketstore commit, the `fin` and `fa-techan` heads, the old `mkts.yml`, and the backup path. Find and disable any scheduled `fin sync` (cron or systemd timer). Then cut over this weekend (design: Migration Plan step 5). Verify the universe count, the aggregates' mapping counts in the log, a fa-techan login, and the next 03:00 overnight backfill and 06:00 parity checks. From here until task 6.8 the universe is frozen (design: Risks).

## 6. The sync in Go (marketstore)

- [x] 6.1 Vendor clients under `refdata/vendors/`: Massive reference tickers (with FIGI and CIK) and ticker details (SIC); OpenFIGI mapping (batched, rate-limited, optional API key; preferred-share and bond tickers are not mapped); Alpaca assets as raw JSON; the Nasdaq screener. Verify with recorded-response tests, including an Alpaca `TXSE` asset, a Massive ticker without a primary exchange, and OpenFIGI's 429, no-match and multiple-match answers.
- [x] 6.2 Universe planning and identity (D5, D7), as a pure function over vendor lists and the current state. Verify with tests for every scenario in `specs/refdata/universe-sync` and `specs/refdata/securities`: both vendors gone, one vendor only, back on both, empty database, truncated list, 351-row backlog, recycled ticker, returning security, rename (not delisted), FIGI from OpenFIGI, FIGI missing for a day, recycled ticker without a FIGI (CIK change), OpenFIGI down, and FIGI collision.
- [x] 6.3 Yahoo `quoteSummary` client with the cookie-and-crumb handshake, pacing, one retry pass, and `yahoo_profile_cache` reuse under 20 h. Verify with recorded-response tests for found, unclassified, not found, throttled and crumb expiry, and a test that a rerun fetches only uncached symbols.
- [x] 6.4 Classification (`specs/refdata/classification`): Yahoo first, then the SIC and Nasdaq-industry inference ported from `fin/classification.py`, the 5% guard, and removal of unused sectors and industries. Verify with the ported `fin` classification tests, plus the outage scenario.
- [x] 6.5 Index memberships (`specs/refdata/index-membership`): the five sources with throttling retries, periods, and per-index failure isolation. Verify with recorded pages, including a page with no ticker table.
- [x] 6.6 Sync orchestration (D6): the phases and their transactions, `sync_run` rows, the daily schedule with the stale-at-startup run, master only, and `tool refdata sync --dry-run`. Verify with tests: a classification failure keeps the universe changes; a reader never syncs; a dry run leaves the database byte-identical (`pg_dump` before and after).
- [x] 6.7 Parity with `fin sync`: restore the pre-cut-over dump (task 5.2) twice; run `fin sync` on one copy in the old layout, and bootstrap, migrate and run the Go sync on the other; then compare the universes, the classifications (sector, industry, source) and the index memberships. Verify that the only differences are the intended ones (identity rules, no percentage cap), each listed in `notes.md`.
- [ ] 6.8 On taichi (approved by the user): show the user `tool refdata sync --dry-run`, run the first real sync, then enable the 01:30 schedule. Verify the next day: the `sync_run` row, new tickers streaming before 04:00 without a restart, and their backfill.
- [x] 6.9 **[fin]** Retire `fin sync`'s vendor code (`fin sync` itself went in 4.1, `notes.md`); the README points to marketstore. Verify that `fin --help` no longer lists `sync` and the suite stays at its baseline.

## 7. Replicas and documentation

- [x] 7.1 Update `docs/replication/replica-postgres.md` and `examples/replication/mkts-replica.yml` for `market_reader` (created by `refdata/bootstrap.sql`) and a `sql:` section on the replica, and document the `sql:` section in the main config docs. Verify that the example parses (YAML test) and that a scratch reader instance loads classifications from a scratch master database.
- [ ] 7.2 p1 as a reader of taichi's database, once the user's network design is in place. Verify that the aggregates' mapping counts in p1's log equal taichi's, and that the sector list matches at a quiet time (the doc's verification steps).

## 8. Fixes from the implementation review (2026-11-28)

Each has a test that fails without it, unless noted. Details and proofs: `notes.md`, "Implementation review".

- [x] 8.1 Migration `00005_reference_rows`: the `USD` currency, the `US` country, the `alpaca` broker and the `massive` data vendor. Verify: a sync on a database that only the bootstrap and the migrations touched fills the universe, and coverage can be recorded.
- [x] 8.2 Errors carry no API key: transport errors in `refdata/vendors` name the host only, and `contrib/massive/api` drops `apiKey` from the URLs in its errors and its log line. Verify with a test per client.
- [x] 8.3 Time limits: 60 s per vendor request, 3 h per run (`Runner.MaxDuration`); a run cut short closes its `sync_run` row. Verify: every production client times out on a server that never answers, and a run past its limit ends, records it and releases the lock.
- [x] 8.4 OpenFIGI: stop asking after three failed requests in a row. Verify: an outage costs three requests, and failures that are not in a row do not stop the lookup.
- [x] 8.5 Yahoo: a refused handshake blocks new ones for a doubling wait, and lookups in that time fail without a request. Verify: 200 lookups against a refusing crumb endpoint send 2 requests, and a refused renewal stops the lookups.
- [x] 8.6 The sync date is America/New_York's. Verify: a run at 23:30 Denver time on November 30 dates its delisting, its new listing and its index membership December 1.
- [x] 8.7 A security that takes a ticker it did not hold before loses its coverage rows; a return under its last ticker keeps them. Verify with a rename and a return against Postgres.
- [x] 8.8 `SubscribeUniverse(ctx)` returns the universe with the channel; `Universe()` only reads; ending a subscription does not close the channel. The massive plugin applies `DiffUniverse(built, subscribed)` first. Verify: a change published between the read and the subscription reaches the plugin; an unsubscribe releases a blocked `Refresh`.
- [x] 8.9 A legacy security returns only within 365 days of its delisting, and a new security made for a changed CIK is not counted as `identity_unverified`. Verify with planner tests.
- [x] 8.10 Structure, behaviour unchanged except where said:
  - `OpenAndMigrate` (master) and `Open` (everyone else) replace `Open(…, replica bool)`.
  - `sync_run.counts.universe_ok` decides `LastSuccess`; a run cut short in the universe phase no longer counts as successful.
  - The universe plan is made outside the transaction, which checks the securities are unchanged before it writes.
  - `Build` is split into its steps. Verify: 200,000 random inputs give the plans of the function it replaces.
  - The backfill tools share `massiveconfig.OpenRefdata`; `syncIndex` checks `rows.Err()`.
- [x] 8.11 `make refdata-test`, a note from `make unit-test` when the Postgres tests were skipped, and `AGENTS.md`.
- [x] 8.12 **[marketstore-watchlists]** Its fixture no longer inserts the rows 8.1 creates, and uses `OpenAndMigrate`. Verify with its tests against Postgres.
