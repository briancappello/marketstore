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

## 1.1 Migration runner (2026-11-28)

- **goose v3.26.0.** It is the newest goose that keeps the module on Go 1.24 (`latest` raises the `go` line to 1.26). Every goose version raises three of marketstore's dependencies: `klauspost/compress` 1.10.4 → 1.18.0, `prometheus/procfs` 0.1.3 → 0.15.1, `go.uber.org/multierr` 1.5.0 → 1.11.0.
  - **`klauspost/compress` encodes stored data** (`executor` compresses variable records with its `snappy`). Proven compatible: a 4 MB payload encoded by 1.10.4 decodes identically with 1.18.0, and the reverse. Mixed versions across master and replica during a rolling deploy are therefore safe.
  - **The full `go test ./...`** gives 58 packages `ok`, 0 `FAIL`, before and after.
  - **marketstore-watchlists** links the new versions through its `replace ../marketstore` (`go version -m watchlist.so`). Its own `go.mod` still lists the old ones; tidy it in task 3.4.
- **Test databases.** Postgres tests read `REFDATA_TEST_DSN`, a URL-form DSN of a role that can create databases. Each test creates its own `TEMPLATE template0` database, drops it afterwards, and skips when the variable is unset. On p1: `postgres://fa_techan:...@127.0.0.1:5432/postgres?sslmode=disable`.
- **Two bugs the concurrency test caught,** both while creating the schema before goose takes its lock:
  - Two concurrent `CREATE SCHEMA IF NOT EXISTS` collide on the catalog's unique index, so the creation now takes a transaction-scoped advisory lock.
  - Inside that lock, `to_regnamespace()` still missed a schema another session had just created. It reads the catalog cache, which an advisory lock does not refresh. The lookup queries `pg_namespace` instead.
- **Also:** `CREATE SCHEMA IF NOT EXISTS` checks the database's `CREATE` privilege before it checks existence. The runner therefore looks the schema up first, so a role without that privilege (taichi's `marketstore`, once the bootstrap has created the schema) can still migrate.

## 1.2 Bootstrap (2026-11-28)

- **Test superuser on p1:** `refdata_test`, created by the user, for throwaway databases and the rehearsal only. `REFDATA_TEST_DSN=postgres://refdata_test:...@127.0.0.1:5432/postgres?sslmode=disable`. Tests act as `marketstore`, `market_reader` or `fa_techan` through `SET ROLE` (`refdatatest.AsRole`), so none of those roles needs a password on p1.
- **On a copy of taichi's dump** (`refdata_scratch`), `psql -f refdata/bootstrap.sql` ran twice with exit 0 both times:
  - All 18 reference tables and their 10 sequences are owned by `marketstore`, and schema `market` is too.
  - The 17 other tables (`fin`'s, `fa-techan`'s, the junk and `alembic_version`) stay with `fa_techan`.
  - Rows are unchanged.
- **Dependencies checked first:** every `public` sequence is owned by a column, so it moves with its table. The one custom type, the `freq` enum, is used only by `stats` (junk, dropped by `fin`).
- **Mutation check:** `TestMigrateAsTheOwnerAfterBootstrap` fails with `permission denied for database` when the runner issues `CREATE SCHEMA IF NOT EXISTS` unconditionally, and passes with the existence check.

## 1.3 `00001_adopt` (2026-11-28)

- **No drift.** taichi's 18 reference tables (`pg_dump -s`) are byte-identical to the ones `fin`'s alembic history creates on an empty database (`db upgrade heads`, 6 revisions). So `refdata/adopt/fresh.sql`, generated from taichi's schema, is also `fin`'s last revision.
- **Verified with the CLI as `marketstore`,** after `bootstrap.sql`, on an empty database and on a copy of taichi's dump:
  - Their `pg_dump -s -n market` outputs, grants included, are identical: 1,246 lines each.
  - On the copy, row counts and max ids are unchanged: asset 12,994/12,994, equity 6,960, etf 6,016, sector 11, industry 145, asset_data_vendor 12,994, equity_index 669, exchange 6. The universe is 12,016.
  - The 17 Python tables stay in `public`.
- **D3 was tightened during implementation:**
  - It is all or nothing instead of per table: a partial set is refused, naming the present and the missing tables.
  - It is a Go migration, so that it can branch.
  - The runner refuses to migrate as a role other than the schema's owner.
- **Gotcha:** `OWNED BY market.market.id` (schema `market`, table `market`). Rewriting the schema qualifier must not touch the table name; the test fixture's first try did.

## 1.4 Reshaping migrations (2026-11-28)

`00002_security`, `00003_coverage_tradability`, `00004_sync_tables`.

**On a copy of taichi's dump,** after bootstrap and migrate as `marketstore`, the before and after extracts are identical:

| Extract | Rows |
|---|---|
| the universe (id, ticker, `listed`/`first_listed`) | 12,016 |
| every security (id, `first_listed`, ticker, `delisted`/listing `valid_to`) | 12,994 |
| every classification (sector, industry, source, SIC; `sic` → `inferred_sic`, `nasdaq-industry` → `inferred_nasdaq`) | 6,328 |

The empty database and the copy still produce identical `pg_dump -s -n market` output: 1,335 lines.

**Data facts that shaped it:**
- `asset.type` is Equity, ETF, ADR or Bond; every asset is in exactly one subtype table.
- `etf` and `bond` hold only an id. The 13 ADRs are unclassified.
- 10 equities have a SIC code but no source, so `classification.source` is nullable.
- `watchlist_asset.asset_id` (`fin`) references `asset`. Renaming `asset` to `security` keeps the key, because foreign keys bind to the table, not its name.

**Refined in D4 during implementation:**
- `security_listing` has no `exchange_id`: `security.market_id` already names the exchange.
- The view `market.universe` is the one definition of the universe.
- `sync_run` has no `dry_run` column, because a dry run writes no row.
- The source names are mapped as above.

## 1.5 Grants (2026-11-28)

Tests in `refdata/grants_test.go`, run as each role through `SET ROLE`:
- **`fa_techan`** reads `market.security` and `market.universe`. Its `UPDATE`, `INSERT` and `DELETE` fail with `permission denied`.
- **`fa_techan`** can create `fin.watchlist_security` with a foreign key to `market.security`.
- **A later migration's table** (`00999_later`, applied as `marketstore`) is readable by `market_reader` and `fa_techan`, and not writable by `market_reader`.

**Mutation checks:**
- Without `REFERENCES`, the foreign key fails with `permission denied for table security`.
- Without the `ALTER DEFAULT PRIVILEGES` lines, the later table is unreadable (`permission denied for table later`).

**Process slip:** `8c1e5e9a` (task 1.4) was committed with a failing test. The fixture dated a past listing before the helper's fixed start date. It was fixed in `29615c58`; the migration was not affected. Commits now run only after the tests pass (`go test ... && git commit`).

## 2.1 `sql:` and startup (2026-11-28)

- **`utils.SQLSetting`.**
  - `sql.dsn` is required when the section is present.
  - `sql.sync`: `enabled`, `time` (HH:MM, default `01:30`), `min_vendor_fraction` (in (0, 1], default 0.9), and the API keys. The Massive and Alpaca keys are required when sync is enabled; `openfigi_api_key` is optional.
  - Without the section, `MktsConfig.SQL` is nil.
- **Startup** (`cmd/start`) opens `refdata` right after the container is created, before the WAL, triggers and bgworkers.
- **Checked with a real binary,** against a bootstrapped copy of taichi's dump:
  - The log shows `[refdata] applied migrations [1 2 3 4] to schema market`, and the universe has 12,016 rows.
  - With an unreachable DSN, the binary exits 1 with `open reference data (sql.dsn): connect to the reference data: ...`.
- **Decision (D8):** the master fails startup when it cannot open or migrate the reference data. taichi's unit restarts it every 5 s. A replica logs a version mismatch and starts.

## 2.2 The `refdata` API (2026-11-28)

- **`Universe()`** reads `market.universe`: id, ticker, `first_listed` as a UTC date, kind.
- **`Refresh()`** re-reads it, diffs it by ticker and security id, and sends any non-empty delta to every `SubscribeUniverse()` channel. A rename shows up as the old ticker removed and the new one added, with the same id. The first read only records the universe. Deltas are never dropped: the send blocks until the subscriber reads, or the context ends. The sync will call it after committing; a periodic call also catches changes made by hand.
- **`Classifications()`** returns every universe **equity** with its sector and industry names, empty when it has none, as the aggregates' queries did. ADRs are excluded, as before.
- **`Coverage(vendor)`** has `Read`, `ExtendOldest` (`LEAST`) and `ExtendNewest` (`GREATEST`) for the keys `1Min` (`minutely_*`) and `1D` (`daily_*`), the two that taichi's `sync_queries` configure. Other keys fail with `ErrNoCoverageColumns`; `Tracks(key)` tells a caller in advance.
  - **Upsert, where the old queries only updated:** `fin sync` created each coverage row, and the Go sync must not depend on that.
- **Tests:** all pass, also with `-race`.

## 2.3 Removed keys (2026-11-28)

- **Where the check lives.** `utils.ParseConfig` rejects the old keys in any bgworker: `symbols_dsn`, `symbols_query` and `sync_queries`, plus `dsn` and `query` inside any `strategy_config` entry. The error names the key path (for example `bgworkers[WatchlistBaselines].config.strategy_config.SECTOR_AGGREGATE.dsn is removed`) and `sql.dsn`.
  - *Why there:* the server and both backfill commands parse `mkts.yml` with it, so one check covers all three. In the plugin, a construction error is only logged and startup goes on.
- **Checked on p1's real `mkts.yml`:** the flat-files and REST backfill commands both exit 1 with that error.
- **Deploy caveat.** From this commit, a marketstore built from `master` refuses taichi's and p1's current `mkts.yml`, and the readers in section 3 still use the removed keys. So `master` must not be deployed, and p1 must not be rebuilt and restarted from it, until the cut-over (5.2), when the code and the configs change together. p1's running binary is unaffected.

## 3.1 and 3.5 The massive plugin and its backfill commands (2026-11-28)

These two land together, because they share the helpers that were removed.

- **The interface.** `massiveconfig.Coverage` (`Tracks`, `Read`, `ExtendOldest`, `ExtendNewest`) is defined at the consumer and implemented by `*refdata.Coverage`. `massiveconfig.SyncWindow` is now an alias of `refdata.Window`.
- **Removed:** `PGDB`, `SyncQuerySet`, `ReadSyncWindow`, `WriteSyncTimestamp`, `FetchSymbolsFromDB`, `parseListingDate`, the `symbols_dsn`, `symbols_query` and `sync_queries` fields, and their `ValidateConfig` checks.
- **The plugin** takes its universe from `refdata.Default().Universe()` (security id, ticker, `first_listed` as `ListingDate`) and refuses an empty universe. Without reference data it uses the static `symbols`, with no coverage. A key the store does not track (anything but `1Min` and `1D`) is backfilled over its whole range, as a missing `sync_queries` entry was before.
- **The backfill commands** open `refdata` from `mkts.yml`'s `sql:` section as readers. They exit if the schema is older than theirs. They take the universe ahead of static symbols, and the flat-files command records coverage.
- **Live run on p1** (scratch universe AAPL = 101, SPY = 102, plus one delisted security; taichi's Massive and S3 keys in a mode-600 file, deleted afterwards):
  - `flatfiles -to 2026-11-26`: `loaded 2 symbols from the universe`, two 1D dates, and coverage rows created for 101 and 102 (`daily_oldest` 2026-11-24, `daily_newest` 2026-11-25; 11-26 was Thanksgiving).
  - `rest -to 2026-11-27`: `loaded 2 symbols from the universe`, backfill complete.

### Pre-existing defect found: the flat-files path re-downloads its last date (Tier 4)

- **Root cause.** The flat-files path records "covered through D" as midnight UTC of D (`truncateToDate`). pgx returns `timestamptz` in the process's local time zone: p1 and taichi are `America/Denver`. Reading that back, `truncateToDate` takes the local calendar date, D−1, so D is outstanding again on every run. The REST path stores real instants (16:00 or 20:00 ET), which read back on the right date.
- **Impact.** Every backfill run re-downloads and rewrites the last covered flat-file date for every symbol, for `1Min` as well as `1D`. It is idempotent, so it costs only bandwidth and time. Nothing is lost.
- **This change did not cause it.** The old `sync_queries` read scanned through the same pgx path.
- **Fix (needs a decision):** give coverage timestamps one meaning. For example, store the end of the covered session as an instant in both paths, or normalise to `America/New_York` dates when reading.

## 3.2 Live universe (2026-11-28)

- **The symbol lists** (`config.SymbolInfos` and `config.Symbols`) sit behind `symMu`. Every reader takes a snapshot: backfills, the gap fill, the flat-files and REST passes, and the split sync's tracked set.
- **Static topics** subscribe the tickers current at each connect. `wsConnect` holds the read lock from reading the tickers until the connected client is registered as `liveClient`. `applyUniverseDelta` takes the write lock, so a change is either in the handshake's subscription or applied to that client. None falls in between.
- **A delta:**
  1. replaces the lists;
  2. if connected, calls `AddTickers` and `RemoveTickers` on every static topic, with no reconnect;
  3. if anything was added and `query_start` is set, submits a full backfill. That backfill is coverage-aware: covered symbols are skipped, and added ones get their history. With the 01:30 sync, the connection is down overnight, so the 03:00 backfill and the 03:58 connect use the new set.
  
  Removal never touches stored data: no path deletes buckets.
- **Who calls `Refresh`:** `cmd/start` runs `store.RefreshEvery(10m)` on the master, which catches any change, including manual ones. The Go sync (section 6) will call `Refresh` directly after it commits.
- **Tests** (`contrib/massive/universe_test.go`), run against a fake Massive WebSocket server:
  - Without a connection, a delta changes the next connect's subscription (`subscribe AM.AAPL,AM.NEW`) and requests one full backfill.
  - On a live connection, `subscribe AM.NEW` and `unsubscribe AM.OLD` arrive over the same single connection.
  - A removal alone requests no backfill.
  - End to end: a listing inserted in Postgres, then `Refresh`, reaches the fetcher's tickers.
  - Everything passes with `-race`. The races seen on the first try were in the test fixture, not the plugin.

## 3.3 Split ingestion follows the universe (2026-11-28)

`trackedSymbols` reads the locked snapshot (3.2), so each split sync covers the universe of that moment. The test `TestSyncSplitsCoversASymbolTheUniverseAdded` checks the spec scenario: NEWCO's split is not written while NEWCO is outside the universe, and after a delta adds it the next sync writes it, with no restart.

## 3.4 The sector and industry aggregates (2026-11-28)

`marketstore-watchlists` `5eb5ea2`.

- **The loaders** read `refdata.Default().Classifications()` behind a one-method interface, keeping the background reload and backoff. Without reference data, the aggregates are empty. `lib/pq` and the `dsn` and `query` keys are gone.
- **`go.mod` tidied** to the host's versions (`klauspost/compress` 1.18.0 and the rest). `go.work.sum` was already modified before this work and is not part of the commit.
- **Live check, the real binary and the real plugin.** Both were built into `/tmp/opencode` with the Makefile's flags (`-tags netgo -trimpath`), not into the repo: p1 starts from the repo's binary. Against a bootstrapped and migrated copy of taichi's dump:
  - `[sector_aggregate] loaded 6126 mappings` and `[industry_aggregate] loaded 5957 mappings`.
  - The same database gives 6,126 universe equities with a sector and 5,957 with an industry by direct SQL.
  
  So the plugin shares the host's `refdata.Default()`.

## `00001_adopt` now checks the fin revision first (2026-11-28, found in 4.3)

- **Found with a copy of p1's database.** It was at fin `880dbe47a5b7`, before the classification columns. taichi is at `a3c5e7f9b1d2`. `00001_adopt` moved the tables, then `00002` failed on `equity.classification_source`. goose commits each migration on its own, so the database was left half-migrated, with the tables moved and not reshaped.
- **Fix.** Before moving anything, `00001_adopt` requires `public.alembic_version` to contain `a3c5e7f9b1d2`, the revision `fresh.sql` copies. Otherwise it fails, naming the revisions it found and the fix. The bootstrap grants `marketstore` `SELECT` on `public.alembic_version` for that check.
- **Ordering rule for the cut-over.** Bring the tables to `a3c5e7f9b1d2` with fin `26829a2` before `refdata/bootstrap.sql`. After the bootstrap, `marketstore` owns them, and old fin gets `must be owner of table equity`. taichi already is at that revision.
- **Verified on p1's copy:** the fixed binary refuses with nothing moved. After the old-fin upgrade, then bootstrap, migrate applies 1–4. The copy holds 1 user, 17 tokens, 3 research runs, 661 hits, 1 watchlist and 44 positions, used for the fin and fa-techan baselines.

## 4.1–4.4 fin (2026-11-28)

Branch `feat/refdata-schemas` of fin (from `chore/fin-stack-build`), pushed: `dc536e4`, `2bacfe9`, `cc1c997`.

- **4.1 and 4.2, models** (`dc536e4`):
  - Domain models are `FinModel` in schema `fin`, and the market tables are mapped read-only in `fin.db.market`, with a `before_flush` guard raising `ReadOnlyError`. One registry, so `ForeignKey("market.security.id")` resolves.
  - `position`, `order`, `trading_signal` and `research_hit` gain `security_id`. `watchlist_asset` becomes `watchlist_security`, with primary key `(security_id, watchlist_id)`, the old column order. `fin.user` (identity), with `watchlist.user_id`.
  - Deleted: 21 model files, their managers, `fin sync`, `fin.classification` and their tests.
  - Suite: 253 passed, 1 failed (`test_top_10_at_checkpoints`, as in the baseline). That is the baseline's 264, minus 15 removed tests, plus 4 new ones.
- **Plan change: `fin sync` is removed in 4.1, not 6.9.** It cannot work once `market` is read-only for Python, and the design disables it at the cut-over anyway. Task 6.7's parity run uses a worktree of fin at `26829a2` (`~/dev/fin-worktrees/fin-26829a2`), with fin's environment, because the worktree cannot build its own (`pymarketstore` is a relative editable path).
- **D13 refined:** `fin.user` keeps `first_name` and `last_name`, the existing columns, instead of a new `display_name`.
- **4.3, baseline `0001fin`** (`2bacfe9`):
  - The version table is `fin.alembic_version`, and autogenerate is limited to `fin`.
  - It adopts the 10 tables from `public` (with rows, ids and sequences) and reshapes them, or creates them fresh. `fin.user` is copied from `public.user`'s identity columns, and the sequence continues. The junk tables and the `freq` enum are dropped. `public.alembic_version` is dropped once only fin's revisions are left in it.
  - It requires `market.security` (marketstore first).
  - **Verified on three scratch databases** (A fresh, B taichi's copy, C p1's copy): identical `fin` fingerprints (209 catalog lines, grants included), `market` untouched, and autogenerate on B and C reports no changes. C kept 1 user (the next id is 2), 3 research runs and 661 hits, 44 positions (max id 222), and its watchlist entry still points at security 1 (`A`).
- **Fixed along the way:**
  - The naming convention `ix_%(column_0_label)s` puts the schema into index names. It is now `ix_%(table_name)s_%(column_0_name)s`, so names stay `ix_watchlist_name` and so on.
  - Autogenerate ordered the tables wrongly because of the `position`/`trading_signal` foreign-key cycle. The tables are now in dependency order, with one deferred foreign key.
  - Six server defaults from the old history (`'{}'`, `'running'`, `false`) are now declared on the models.
- **4.4, contract test** (`cc1c997`), `tests/test_market_contract.py`:
  - It runs marketstore's `tool refdata migrate` (`MARKETSTORE_BIN`), then fin's baseline, on an empty database, and compares `market` with `fin.db.market` and `fin` with the models.
  - It proves itself: a renamed `market.security.cik` is reported both ways, and an added model column is reported as `add_column`.
  - It skips without `MARKETSTORE_BIN` and `REFDATA_TEST_DSN`.
  - **fin has no CI workflow**, so the test runs wherever those two variables are set. Adding CI is a separate decision.

## 4.5 and 4.6 fa-techan (2026-11-28)

Branch `feat/refdata-schemas` of fa-techan (from `master` `97f455f`), pushed: `2faadbf`. fin follow-ups on its branch: `39c1898` and `791d00b`. These land together, because importing the app imports the admin views.

- **Auth.** `User(fin.db.models.User)` uses joined-table inheritance over `web.user_auth` (`user_id`, `hashed_password`, `is_active`, `is_superuser`, `is_verified`). `AccessToken` is in `web.access_token`, keyed to `fin.user`. fastapi-users sees one model.
  - *Gotcha:* with two classes named `User` in one registry, string relationship targets are ambiguous, and module paths do not resolve either. Each side therefore references the class object: `relationship(User)` in fin, and a lambda in `access_token`.
- **Migrations.** `env.py` uses `web.alembic_version`, and autogenerate is limited to `web`. `db upgrade` runs fin's history (to its head) first, and `db fin <cmd>` runs fin's alone. `check_fin_requirements` refuses a pending revision whose `requires_fin` has not been reached. A test covers it, and so did a live run: `alembic upgrade` without fin printed `web revisions need fin revisions ['0001fin'], but fin is at nothing`.
- **Baseline `0001web`.** It adopts `public.user` (authentication columns into `web.user_auth`) and `public.access_token` (moved). It drops `public.user`, and then `public.alembic_version`. On a fresh database it creates both tables.
  - **Verified on A, B and C:** the `web` fingerprints are identical (24 lines). C kept 1 user, 17 tokens and 1 `fin.user`. `public` ended empty, with `web` at `0001web` and `fin` at `0001fin`.
- **Callers rewritten for the new model:**
  - `app/agent/data.py`: index, sector and industry members and the lists.
  - The finance API: `assets`, `indexes`, `sectors`, `symbols`, `persisted_watchlists`, plus a new `refdata.py` of shared queries.
  - `save_watchlist`.

  They read `market.universe`, `classification` and `index_membership`, and resolve tickers through open listings (`fin.db.market.securities_by_ticker`). Members are the universe's securities by their current ticker.
- **Admin (4.6).** The 9 market views derive from `ReadOnlyModelView` (no create, edit or delete), and a `SecurityAdmin` is added. The views of DataItem, IntradayBar, Stats and Equity are deleted, along with `equity_list.html` and 21 managers.
  - *Live check* on C, a superuser made with `app users create`, then uvicorn: the login returned 302, and all 12 list pages returned 200. The market lists show no create button, while watchlist, user and token lists do. `/admin/sector/create` returns 403.
- **Suites:**
  - fa-techan: 363 passed (the baseline's 358, plus 5 new tests: the auth round trip, the `requires_fin` checks, and the admin structure).
  - fin: unchanged at its baseline.
  - The contract test: 3 passed.

## 5.1 Cut-over rehearsal (2026-11-28)

**Setup.** A copy of taichi's dump (`refdata_scratch`, owned by `fa_techan`, like taichi's database), plus a stand-in "existing user" inserted the old way: `public.user` id 7 with a fastapi-users password hash, a token `pre-cutover-token`, and a watchlist `kept` of AAPL and NVDA. taichi has no app users.

**Steps and timings,** on a fresh copy, with nanosecond `date` arithmetic (p1 has no `bc`):

| Step | Time |
|---|---|
| 1. backup (`pg_dump -Fc`, 526 kB) | 71 ms |
| 3. `refdata/bootstrap.sql` (superuser) | 20 ms |
| 4. `marketstore tool refdata migrate` (as `marketstore`) | 349 ms |
| 5. `uv run db upgrade head` (fin, then web) | 2.8 s |

The migration takes about 3.3 s. The cut-over's downtime is stopping and starting the services.

**Results:**
- **The universe** equals the pre-migration `asset WHERE is_active AND delisted IS NULL`: 12,016 rows of id, ticker and listed date.
- **A scratch marketstore** (the real massive and watchlist `.so` files, `sql:` as `marketstore`; massive pointed at a dead `ws_server` with `--no-backfill`, so it never connected to Massive) logged:
  - `[refdata] schema market is up to date`
  - `[massive] loaded 12016 symbols from the universe (5987 with listing dates)`
  - `[sector_aggregate] loaded 6126 mappings` and `[industry_aggregate] loaded 5957 mappings`.
- **The backfill commands,** with `-symbols AAPL` for one day: flat-files (1 row) and REST, both exit 0.
- **fa-techan (uvicorn on the copy):**
  - The existing user logs in (`/auth/v1/jwt/login`), and the new token and the pre-cut-over token both pass `/api/v1/protected` ("Hello Existing User!"). `/users/me` returns id 7. A wrong password returns 400.
  - Watchlist 3 still returns AAPL and NVDA. `/finance/symbols` returns 6,154 equities, and `/finance/sectors` 11 sectors covering 6,126 equities.

**Defects the rehearsal found, all fixed:**
- **The bootstrap left an existing role without `LOGIN`** (`68dd5ff7`). It now runs `ALTER ROLE ... LOGIN`, with a test.
- **The backfill tools matched `module == "massive.so"` exactly** (Tier 3, `1b9b6be1`). A module configured as a path was not found, and flat-files then panicked on the nil config. They now match the file name, and flat-files exits with a clear error.
- **A replica accepted gRPC writes** (Tier 3, `21b71d69`). `GRPCService.Write` called `executor.WriteCSM` instead of the service's writer, which is the `ErrorWriter` on a replica; the HTTP path was already right. A regression test fails without the fix.
  - **Found by accident.** The flat-files tool's default `localhost:5995` is p1's running replica, so the rehearsal wrote AAPL `1D` 2026-11-25 into p1. That bar is identical to taichi's (both came from the same Massive data), so p1 and taichi still agree.

**Cleaned up:** the scratch configs with taichi's keys were deleted, and the scratch databases dropped. `refdata_scratch` and the p1 dump copy are kept for the parity run (6.7).

## 6.1 Vendor clients (2026-11-28)

`refdata/vendors`:
- **Massive:** `Tickers`, with paging and the type filter (`KindOfType`, fin's `MODEL_TICKER_TYPES`), and `Details` (SIC code, list date).
- **Alpaca:** `Assets`, raw JSON.
- **OpenFIGI:** `Map`, batched (10 or 100 per request), paced (25 requests a minute, or 25 per 6 s with a key) and retrying. A lookup failure is listed, not an error.
- **Nasdaq screener:** `Screen`, five screens read concurrently. A failed screen is listed, and it is an error only if all five fail.
- **Shared:** one retrying JSON request: 429, 5xx and transport errors are retried with backoff, and a 404 is `ErrNotFound`.

**Recorded-response tests:**
- An Alpaca `TXSE` asset.
- A Massive ticker without a primary exchange.
- Massive pagination, the type and lower-case filters, and details including a 404.
- Throttling, then success, and giving up.
- OpenFIGI's 429, no match, several matches, a per-job error, and the API being down (not an error).
- The screener's share-class slash, the `^` rows, and one failed screen.

**Live check** (taichi's keys, read-only):

| Source | Count | Agrees with |
|---|---|---|
| Massive | 12,055 tickers (1,347 without a FIGI) | `fin sync` today |
| Alpaca | 14,439 assets, 13,520 tradable | `fin sync` today |
| Screener | 4,311 NASDAQ tiers (1,437 + 1,220 + 1,654) | fin's three counts |
| Screener | 6,577 tickers with an industry | — |
| OpenFIGI | ACGL, AAC and AAPL FIGIs | the earlier probe |

## 6.2 Universe planning and identity (2026-11-28)

`refdata/refsync.Build` is a pure function from the known securities, the Massive and Alpaca lists and the OpenFIGI answers to a `Plan`: new securities, closed listings, renames and returns, identity fills, deactivations and reactivations, plus the run's counts.

**How it resolves identity:**
- **Truncation (D7).** An empty list, or one under `min_vendor_fraction` of the current universe, aborts with nothing planned. There is no cap on the size of a change.
- **Two passes (D5).** FIGI matches claim their securities first. The remaining tickers then resolve by their open listing (rule 2, and the CIK rule) or become new securities (rule 3). A ticker whose holder a FIGI already claimed under another ticker is new, so one security never gets two open tickers.
- **Effective FIGI** is Massive's, else OpenFIGI's. A FIGI used by more than one ticker in the run counts as `figi_collision` and is ignored for those tickers.
- **Closing on reuse.** A ticker claimed by one security closes any other holder's open listing, including after a FIGI rename onto a held ticker; otherwise the unique index would refuse it. A changed CIK on a ticker without a FIGI is reuse too.
- **New securities** are made only for tickers in the target (Massive, and tradable on Alpaca), as `fin sync` did.
- **Delisting** is decided per security, after identity. Not on Massive, and its ticker not on Alpaca: the listing closes. On Alpaca only: deactivated, with the listing open.

**Tests:** 17, covering every scenario of `specs/refdata/universe-sync` (the universe phase) and `specs/refdata/securities` (identity), plus the claimed-ticker and legacy-identity cases. Mutation checks: removing the claimed-ticker close fails `TestARenameOntoATickerAnotherSecurityHolds`, and disabling the truncation check fails `TestATruncatedListChangesNothing`.

## 6.3 Yahoo client and cache (2026-11-28)

**The protocol, probed live:**
- **Handshake:** `GET fc.yahoo.com` (a 404 that sets the cookie), then `GET query1…/v1/test/getcrumb`, then `quoteSummary/{SYM}?modules=assetProfile&crumb=…`.
- **Answers:**
  - 200 with `assetProfile.sector`: found.
  - 200 without a sector (SPY): unclassified.
  - 404 `Not Found`: not found.
  - 401 `Invalid Crumb`: renew the crumb.
- **curl's TLS fingerprint is throttled at once** (`429 Too Many Requests` on getcrumb). That is why yfinance uses `curl_cffi`. **Go's `net/http` is not throttled**, from p1 or taichi.

**`vendors.Yahoo`:**
- A shared pacer: 250 ms between requests, across all workers.
- A shared cooldown after 429 or 5xx, doubling.
- One crumb renewal for all workers after a 401.
- `Profile` never fails: exhausted retries give `failed`. `Profiles` runs the workers.
- `YahooSymbol` writes share classes with a dash, as Yahoo does (BRK.B is BRK-B).

**`refsync.FetchProfiles` and `YahooCache`** (`market.yahoo_profile_cache`):
- Answers younger than 20 h are reused; failures are stored but never reused.
- Every answer is stored as it arrives, so an interrupted run resumes.
- Failed lookups get one more pass after a pause.

**Tests:**
- Recorded responses: found, unclassified, not found, failed, the share-class dash, throttling then success, and a crumb expiry renewed at most once for four workers.
- The cache, against Postgres: a rerun an hour later asks only for the new symbol, everything is stale after 21 h, and failures are asked again.
- All under `-race`.

**Live check:** 100 random symbols from fin's checkpoint on taichi (6,393 answers from today). 98 agree on status, sector and industry. The 2 others (ATHS, PFXNZ) are `not_found` in Go and `unclassified` in yfinance, both without a sector, so classification treats them the same (no Yahoo answer, then SIC, then Nasdaq).

## 6.4 Classification (2026-11-28)

Port of fin's `fin/classification.py` and `classify_equities`:
- **`refsync.Classify`** (pure): Yahoo's answer first. A failed fetch keeps an existing Yahoo classification. Otherwise the sector is inferred from the SIC code, then the Nasdaq screener industry, through modal maps learned from this run's Yahoo answers (support ≥ 3, share ≥ 0.6, ties to the alphabetically first). Inferred rows get no industry. Sources are `yahoo`, `inferred_sic` and `inferred_nasdaq`.
- **`refsync.Apply`** (one transaction):
  - Creates missing sectors and industries, and attaches each Yahoo industry to Yahoo's sector.
  - Upserts `market.classification`, keeping a stored SIC code.
  - Clears pre-Yahoo classifications (`source IS NULL`) of securities outside the universe (fin's `superseded`).
  - Deletes unused industries, then unused sectors.
  - **Difference from fin:** a row is written only when it changes, so `classified_at` means "last changed" (fin rewrote it on every run). A rerun reports 0 changes.
- **`refsync.ClassifyUniverse`:** reads the universe's equities, asks Yahoo through the cache (6.3), and skips the phase with `ErrClassificationSkipped`, writing nothing, when the share of failed lookups exceeds `MaxYahooFailures`. It asks Massive for SIC codes only for equities without a stored one.
- **Tests:** fin's three classification tests ported, plus `Apply` against Postgres (scheme replacement, superseded clear, unused-row removal, Yahoo rows surviving delisting, an idempotent rerun), the whole phase, and a Yahoo outage. All under `-race`.
  - The first failures were in the fixture: rows seeded with explicit ids left the sequences at 1.
  - Mutation checks: removing the superseded clear, the change detection, or the keep-on-failure rule each fails a test.
- Parity with fin's results on real data is part of 6.7.

## 6.5 Index memberships (2026-11-28)

- **Sources** (`vendors.IndexSources`):
  - Wikipedia for `^DJI` (`List_of_Dow_Jones_Industrial_Average_companies`), `^DJT`, `^DJU` and `^SP500`.
  - Nasdaq's quote API for `^NDX`.

  These are fin's sources and index tickers.
  - **Difference from fin:** Wikipedia's reader takes the first `wikitable` whose header has the wanted column, not the first `wikitable`, so a page gaining a table above the components still parses. It strips `NYSE: ` prefixes and footnotes, and writes share classes with a dot.
- **`refsync.SyncIndexes`.** One fetch and one transaction per index; a failing source records its error with the URL and leaves that index unchanged. Tickers resolve through open listings of any kind (fin used equities only). Unresolved tickers are reported.
  - **Periods:** a member that leaves gets `valid_to` set to the sync date and keeps its row; a new member starts on it. A membership that ended the same day reopens, because `valid_from` is in the primary key.
  - **Guard:** a source whose tickers resolve to fewer than 50% of the index's open members is refused as broken, not read as a mass exit.
- **Tests:** HTML shapes from the live pages (a leading navigation table, `th` row headers, the exchange prefix, footnotes, class shares, a changed page, throttling), the Nasdaq API, and against Postgres: replacement with history, failure isolation, the 50% guard, same-day reopening, and an idempotent rerun. Mutation checks: removing the reopen or the guard each fails its test.
- **Live run** on a migrated copy of taichi's data: 30, 20, 15, 101 and 503 members, the same 669 memberships as after `fin sync`, with 0 added, 0 ended and 0 unresolved.

## 6.6 Sync orchestration (2026-11-28)

- **`refsync.Runner.Run(ctx, dry)`:**
  - It takes a Postgres advisory lock, so the server's schedule and the tool never sync at once; a second run gets `ErrSyncRunning`.
  - It writes a `sync_run` row, then fetches Massive, Alpaca and the screener together.
  - **Phases:**
    1. **Universe and identity:** OpenFIGI for tickers without a Massive FIGI, then `Build` and `ApplyUniverse` in one transaction, then `UniverseChanged` (the server's `store.Refresh`) after the commit.
    2. **Classification:** its own transaction.
    3. **Indexes:** one transaction per index.

    A phase's failure is recorded (`sync_run.error`, one line per phase, prefixed `universe:`, `classification:`, `index ^X:`) and never undoes an earlier phase.
- **`ApplyUniverse`:**
  - **Listings:** it first ends the listings that close or rename, then opens the renamed listings, then creates new securities. That keeps the partial unique indexes satisfied for rename chains.
  - **New securities:** market from Massive's MIC, else Alpaca's exchange (TXSE), plus the NASDAQ tier from the screener; their exchange or market is created when missing (fin's maps). An unknown exchange is skipped and counted. Name, description and `first_listed` come from Massive's ticker details.
  - **Alpaca tradability** is upserted for every open listing; rows not seen in this run are marked untradable.
  - **Tier correction:** securities on the generic NASDAQ market move to their tier, as `fin sync` did.
- **Dry run:** it writes nothing: no `sync_run`, the Yahoo cache is read-only, classification compares names, and indexes run in a `READ ONLY` transaction.
  - A rolled-back transaction would not do: sequences advance even on rollback, and they are in the dump.
  - **Limit:** classification and indexes are computed on today's universe, because none of the universe plan is applied. The printout says so.
- **Schedule** (`Runner.Schedule`): one run at startup when the last successful run is older than 24 h, then daily at `sql.sync.time` in America/New_York (DST tested).
  - **Refinement of D6:** "successful" means the universe phase succeeded (`LastSuccess`). A broken Wikipedia page or a Yahoo outage is recorded, but does not make every restart sync again.
- **Wiring:**
  - `di.Container.NewRefdataSync()` returns nil without reference data, with sync disabled, or on a replica. `cmd/start` runs the schedule and logs that `sql.sync.enabled` is ignored on a replica.
  - `marketstore tool refdata sync --config mkts.yml [--dry-run]` opens as a reader (it never migrates), refuses an older schema, and prints every count and the affected tickers.
- **Tests:**
  - A full run on fake vendors covers all phases, the tier correction, a TXSE listing whose market is created, details, tradability, the `sync_run` row, the refresh call, and an idempotent second run.
  - A classification failure keeps the universe changes, and the run is not stale.
  - A truncated list is recorded, changes nothing, and leaves the run stale.
  - A dry run leaves `pg_dump` byte-identical: `--restrict-key` is fixed, because pg_dump 18 writes a random `\restrict` key. Making the Yahoo cache writable in a dry run fails this test.
  - The lock, `NextRun`, and the master/replica/disabled matrix: removing the replica check fails that test.
- **Bug found by the live run:** `IndexSources(nil, …)` dereferenced a nil HTTP client. It now defaults to `http.DefaultClient`, with a test.
- **Live run** on a migrated copy of taichi's data, with the real vendors and the Yahoo cache seeded from fin's checkpoint of today (6,393 answers, the inputs fin's last classification used):
  - **Dry run** (5.5 min): `pg_dump` identical. Universe: 0 added, delisted or deactivated; 12,037 identities to record; 295 matched without a usable FIGI. Classification: **0 changes over 6,154 equities**, so the Go port reproduces fin's classification. Indexes: 0 changes.
  - **Real run 1** (6 min 39 s; OpenFIGI without a key is about 5 min of it):
    - FIGIs recorded: 11,721 of the 12,016 universe securities now have one (97.5%, as D5 measured), and 10,116 have a CIK.
    - Classification: 18 rows changed, all newly found SIC codes; no classification changed.
    - 350 stale Alpaca rows were marked untradable.
    - The universe is unchanged.
  - **Real run 2:** everything at 0.

## 6.7 Parity with `fin sync` (2026-11-28/29)

**Setup.**
- **Baseline:** taichi's backup from before today's `fin sync` (`~/backups/fa_techan-taichi-20261128-1329-pre-fin-sync.dump`). Its universe was 11,794, with the 351-delisting backlog. It is the pre-cut-over state that matters: 5.2's dump will be taichi after this, and close to `refdata_scratch`.
- **Copy A:** fin `26829a2`, `fin sync --force-delist`, the old layout.
- **Copy B:** bootstrap, `tool refdata migrate`, `tool refdata sync`.
- **Same inputs:** both ran at the same time against the live vendors. Both used the same Yahoo answers: fin's checkpoint from taichi, under a scratch `HOME`, and the same answers seeded into B's `market.yahoo_profile_cache`.

**Found and fixed (Tier 1, `plan.go`):**
- **The defect:** on its first run, Go created a **second security for PSNYW**. Legacy row 4837 had been delisted in August and had no FIGI or CIK, so rule 1 could not find it; no security held PSNYW open, so rule 2 did not apply either. fin reactivated 4837 by ticker. The spec's "returning security" intends no new security; its example simply assumed a FIGI.
- **The fix:** D5 rule 2 extends to a delisted legacy security whose *last* listing had the ticker, unless the CIK differs or two such securities share it (`design.md`, plus a new spec scenario).
- **Tests:** the return, a CIK change, the ambiguous case, and a non-legacy security. Removing the rule fails `TestALegacyDelistedSecurityReturns`.

**Result after the fix,** comparing A's `asset`/`equity` with B's `market` by ticker:

| | fin (A) | Go (B) | Differences |
|---|---|---|---|
| Universe (security id and ticker) | 12,016 | 12,016 | **none**; even the new securities' ids match |
| Classification (sector, industry, source) | 6,154 | 6,154 | **none** |
| Open index memberships | 669 | 669 | **none** (NDX +1 −3, S&P +13 −10 on both) |
| Names and first listing dates | 12,016 | 12,016 | **none** |
| Markets (with NASDAQ tiers) | 12,016 | 12,016 | **none** (28 tier corrections on both) |
| Alpaca tradability in the universe | 12,015 | 12,016 | PSNYW: see below |

**Intended differences:**
1. **No percentage cap.** fin needed `--force-delist` for the 351 delistings. Go applied them unprompted: both vendor lists were full size (D7).
2. **Identity is recorded.** 11,406 securities get a FIGI or CIK, which fin never stored (D5).
3. **History is kept.** Delistings end a listing (`valid_to`), and leaving an index ends a membership, where fin set `delisted` and deleted the `equity_index` row (D4).
4. **Tradability for every open listing.** PSNYW, reactivated, gets an Alpaca row, which fin never created for a returning asset. Go also marks untradable every Alpaca row not seen in the run: 360, against fin's 10, which counted only active symbols. Inside the universe the two agree.

**Time:** fin 106 s, Go 341 s, with OpenFIGI without an API key about 5 minutes of it. A key (`sql.sync.openfigi_api_key`) brings that to under a minute.

## 7.1 Docs (2026-11-29)

- **New `docs/reference-data.md`:** the three schemas and their owner roles, the main tables and views, the bootstrap, migrating, the Python side, the `sql:` keys with their defaults, startup behaviour, the removed keys, the sync's phases, safety and schedule, `sync_run`, and `tool refdata sync [--dry-run]`. README's options table links to it.
- **`docs/replication/replica-postgres.md`, rewritten:** `market_reader` from `refdata/bootstrap.sql` (only its password is left to set), a `sql:` section on the replica, aggregates with only `refresh`, `sql.sync` ignored on a replica, and the schema-version log line. The network requirements and the verification steps are kept.
- **Examples:** `examples/replication/mkts-replica.yml` has an active `sql:` section as `market_reader`, and `mkts-master.yml` a commented one.
- **The massive plugin's docs** (Tier 2: they described the keys this change removed): `contrib/massive/README.md` replaces "Dynamic Symbols from PostgreSQL" with "Symbols from the reference data", and `mkts.example.yml` drops the `symbols_dsn` options.
- **Tests:**
  - The replica example parses as a replica with a `market_reader` DSN and sync disabled.
  - The massive example parses: until now, no test parsed it.
- **Live check:** a scratch replica (a dead `master_host`, `sql:` as `market_reader`, sync enabled on purpose) against a migrated copy of taichi's data, with the real watchlist plugin:
  - `[refdata] connected as a reader` and `sql.sync.enabled is ignored on a replica`.
  - Mappings: 6,126 sector and 5,957 industry, the master's counts.
  - No migration ran (goose rows unchanged), and no `sync_run` row was written.
  - An `UPDATE` as `market_reader` gets `permission denied`.

## 6.9 fin's vendor code (2026-11-29)

fin `8b8ceb1` on `feat/refdata-schemas`, and fa-techan `uv.lock` follows.

- **Removed**, because only `fin sync` used them:
  - `fin.exchanges` (the Nasdaq, AMEX and NYSE screeners);
  - `fin.indexes.dowjones` and `fin.indexes.sp` (the Wikipedia scrapers);
  - `fin.vendors.yahoo_info` and its 3 tests;
  - the HTML helpers of `fin.utils` (`get_soup`, `table_to_df`, `get_wiki_table_df`, …);
  - the `lxml` dependency, plus `beautifulsoup4` as a direct one (it stays transitively, through `yfinance`).
- **Kept:**
  - `fin.indexes.nasdaq`: `fin watchlists` and `stream_watchlists` use the NASDAQ-100 list.
  - `fin.vendors.yahoo`: bars.
  - `fin.vendors.massive.api`: the general Massive client. Its reference-ticker calls are ordinary API wrappers next to the bar calls.
- **The README** describes fin as models, migrations and vendor clients, and its "Symbol management" section points to marketstore.
- **Checked:**
  - `fin --help` lists only `watchlists`.
  - fin: 251 passed, 3 skipped (the contract test, without its variables), plus the known `test_top_10_at_checkpoints` failure. That is the baseline's 253, plus 1 test added in 4.5, minus the 3 removed.
  - fa-techan: 363 passed.

## 5.2 Cut-over on taichi (2026-11-28, 18:19–18:25 MST, markets closed; approved by the user)

**Before:**
- **Builds:** marketstore `7c7f5b87`, marketstore-watchlists `43dd0a1`, fin `chore/fin-stack-build` `26829a2`, fa-techan `master` `ec26b64`.
- **Database state:** alembic `bd1e56f14382,a3c5e7f9b1d2`; universe 12,016 (`asset WHERE is_active AND delisted IS NULL`).
- **Backups** (all in `~/backups/`): `fa_techan-taichi-20261128-1819-pre-cutover.dump`, `mkts.yml-20261128-1819-pre-cutover` (mode 600), and `universe-20261128-1819-pre-cutover.txt`.
- **No scheduled `fin sync`:** no crontab entry and no timer. fa-techan does not run as a service on taichi.

**Steps:**
1. **Checkouts:** fast-forwarded to marketstore `51d472af`, watchlists `5eb5ea2`, fin `feat/refdata-schemas` `8b8ceb1`, fa-techan `feat/refdata-schemas` `1cf2329`.
2. **Build:** stopped marketstore, then `deploy.sh --no-restart` (13 s; prod at `51d472af`).
3. **Bootstrap:** `psql -U postgres -d fa_techan -f refdata/bootstrap.sql`, through the local socket; no `sudo` was needed.
   - `marketstore` got a random password, kept in `~/.config/marketstore/pg-marketstore.pw` (mode 600).
   - `market_reader` has no password yet: that waits for 7.2.
4. **Migrate:** `tool refdata migrate` as `marketstore`: 4 migrations in 225 ms.
5. **Python side:** `uv sync` and `uv run db upgrade head` in fa-techan (2.0 s): `fin` is at `0001fin` and `web` at `0001web`, and `public` is empty.
6. **`mkts.yml`:** removed the aggregates' `dsn`/`query` (now `refresh: "1h"`), and the massive plugin's `symbols_dsn`, `symbols_query` and `sync_queries`, along with their stale comment. Added `sql:` with the `marketstore` DSN and the sync keys, sync disabled until 6.8. Mode 600. The diff against the backup is exactly that.
7. **Started** marketstore.

**Verified:**
- **The universe** is identical to the pre-cut-over one: all 12,016 rows of id, ticker and listing date.
- **Log:** `[refdata] schema market is up to date`, `[massive] loaded 12016 symbols from the universe (5987 with listing dates)`, `[sector_aggregate] loaded 6126 mappings` and `[industry_aggregate] loaded 5957 mappings`. No errors; one warning about `replication_log` that also appears on earlier restarts.
- **The startup backfill** (2 min 39 s) fetched the 632 tickers today's `fin sync` had added. The old build had read its universe at 10:47, before that sync.
- **p1's replica** reconnected after its 320 s backoff (18:24:40) and reached lag 0, with the new tickers' splits included.
- **fa-techan** on taichi, through uvicorn on a spare port: `/health` ok, `/finance/symbols` 6,154, `/finance/sectors` 11 sectors covering 6,126 equities, and `/finance/indexes` lists the five indexes. taichi has no app users to log in with; the rehearsal (5.1) covered login and tokens.

**Rollback**, if needed: restore the dump into a fresh database, `git -C ~/.local/share/marketstore reset --hard 7c7f5b87`, rebuild, restore `mkts.yml` from the backup, and check fin and fa-techan out at the commits above.

**Found:** `tool refdata status` prints goose's `tstamp` (a `timestamp` without a time zone, in server-local time) with a `Z` suffix. Fixed separately.

## 6.8 First real sync on taichi (2026-11-28, approved by the user)

- **Yahoo cache.** Seeded `market.yahoo_profile_cache` from taichi's `~/.fin/yahoo-info.jsonl`: 6,393 answers from today's `fin sync`, the inputs that classification used. They expire at about 06:20 UTC, so the 01:30 ET run fetches Yahoo live.
- **Dry run** (329 s), shown to the user: universe 0 added, delisted or deactivated, with 12,037 identities to record; classification 0 changes over 6,154 equities; indexes 0 changes.
- **First real run** (`sync_run` 1, 5 min 32 s, no error):
  - FIGIs or CIKs recorded on 12,037 securities; in the universe, 11,721 of 12,016 have a FIGI and 10,116 a CIK.
  - 350 stale Alpaca rows marked untradable.
  - Classification: 18 rows changed, all new SIC codes.
  - Indexes unchanged.
  - These are the same numbers as the run on the migrated copy (6.6).
- **Schedule:** `sql.sync.enabled: true`, then a restart. The log shows `[refsync] next sync at 2026-11-29T01:30:00-05:00`, with no sync at startup (the last run is fresh). The plugins reloaded as before, and p1 is at lag 0.
- **Open:** check the 01:30 run's `sync_run` row (with live Yahoo) and, on the next new listing, that it streams before 04:00 without a restart and gets backfilled.

## Implementation review and its fixes (2026-11-28)

A review of `master` at `5761207a` against the specs. Baseline: build and vet clean; with `REFDATA_TEST_DSN` set, 365 tests pass and none skips. Each finding was first reproduced with a throwaway test (`go test -overlay`, nothing written to the repository), then fixed with a test that fails without the fix. Commits `87ad4478` to the docs commit after `e56e4d6f`; marketstore-watchlists `ec47372`.

**Defects, with what proved them:**

| # | Defect | Proof before the fix |
|---|---|---|
| 8.1 | A fresh database could not sync: no migration made the `US` country, the `alpaca` broker or the `massive` vendor. Every fixture inserted them, which hid it. | `universe: create market NASDAQ_GS: no rows in result set` |
| 8.2 | Massive's API key reached the log and `sync_run.error` (readable by `fa_techan` and `market_reader`) on a transport error. `contrib/massive/api` had the same in its errors and one log line. | The key in the error text |
| 8.3 | No time limit on Massive, Alpaca, OpenFIGI, Nasdaq or Wikipedia requests, nor on a run. A connection that never answers would hang the sync for good, with the lock held. | Read from the code; the new test hangs without the fix |
| 8.4 | An OpenFIGI outage held the universe phase for about 8.4 h without an API key: 225 s of retries for each of 135 batches. | Arithmetic from the constants |
| 8.5 | A refused Yahoo handshake was retried five times per symbol with no pause. | 200 symbols: 2,000 requests in 0.35 s |
| 8.6 | The sync date was the host's. On taichi (Denver) the 01:30 New York run dated a delisting the day before, a day the security traded. | Read from the code; the new test |
| 8.7 | A renamed ticker got no history: coverage is by security, bars by ticker. | After `FB` to `META`, coverage read 2015 to yesterday for `META` |
| 8.8 | A universe change between the plugin's read and its subscription was lost until a restart: `Universe()` set the baseline. Unsubscribing closed a channel a `Refresh` could be sending on. | The subscriber received nothing |
| 8.9 | A legacy delisted row could be revived by any later listing under its ticker, with no limit in time. `identity_unverified` counted CIK-changed reuse. | Read from the code; planner tests |

**Found while fixing:**
- **A run cut short counted as successful.** Once 8.3 closed the `sync_run` row of such a run, the error-text regex took `run: context deadline exceeded` for a success. `counts.universe_ok` (8.10) replaces the regex; rows from before it keep the old rule.
- **marketstore-watchlists' fixture** inserted the rows 8.1 now creates. Fixed there (8.12).

**Decisions made here** (each is in `design.md`):
- **365 days** for a legacy return (D5). PSNYW returned after four months. After the window the ticker makes a new security.
- **Coverage is dropped on a new ticker** (D4), not re-keyed by listing. Re-keying would change the table that `fin` maps and the contract test checks. A rename made by hand in SQL does not drop it; do it through the sync.
- **OpenFIGI's retry** is 4 attempts from 10 s, and three failed requests in a row end the lookup: at most about 3.5 minutes.
- **ADRs stay unclassified by the sync.** The spec said "equity or adr"; the code and `fin sync` classify `equity` only, and parity with `fin` was proven on that. The spec now says so. Classifying the 13 ADRs is a behaviour change for the sector aggregates, left for a decision.
- **"Listed by Alpaca"** means among its active assets, as the code and `fin sync` have it. The spec said tradable.

**Left as they are, on purpose:**
- **The flat-file path re-downloads its last covered date** (3.1 above). Reading coverage in UTC would fix that path and break the other: the REST path's 20:00 New York stamps would read as the next day and a day would be skipped. It needs one meaning for both paths.
- **A ticker added while the stream is live, without flat files:** the REST pass starts a symbol that has no coverage from its newest local bar, so it would get no history. taichi uses flat files, whose pass plans by coverage. It needs a decision on that fallback.
- **The plugin holds `symMu` across the WebSocket handshake and the subscribe frames.** That is what makes a change land either in the handshake or on the live client; both are bounded by the client's timeouts.
- **`market.` is written out in `refsync`'s SQL** while `refdata` uses the `Schema` constant. Replacing 57 literals with string concatenation would make the SQL harder to read for no gain.
