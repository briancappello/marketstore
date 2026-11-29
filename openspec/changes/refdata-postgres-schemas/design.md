## Context

See proposal.md (Why). The current state that shapes the approach:

- **One database, `fa_techan`, all tables in `public`.** `fin`'s alembic history creates them (6 revisions). `fa-techan`'s history (1 revision: `user`, `access_token`) is stitched in by `migrations/cli.py`, which concatenates both `version_locations` into one `alembic_version` table with two heads.
- **marketstore touches Postgres in three places, all from plugin config:**
  - `contrib/massive` reads the universe once in `NewBgWorker` (`FetchSymbolsFromDB`, `symbols_query`).
  - `contrib/massive` reads and writes backfill coverage in `asset_data_vendor` through `sync_queries` SQL strings in `mkts.yml`. They are keyed by `asset.id`.
  - The `marketstore-watchlists` plugin loads sector and industry mappings (`dsn`/`query` per strategy) with a background hourly reload.
  - The massive backfill commands (`contrib/massive/backfill/flatfiles/cmd`, `backfill/rest/cmd`) are separate binaries. They read `mkts.yml`, call `FetchSymbolsFromDB`, and the flat-files command writes coverage through `sync_queries`.
- **marketstore connects as `fa_techan`,** the same role as the Python stack. That role owns every table today.
- **Master or replica is decided by `replication.master_host`** (`ReplicationSetting.IsReplica()`).
- **The massive plugin has no WebSocket connection overnight.** `streamWithRestart` closes it after extended hours, runs the overnight backfill at 03:00 and reconnects at 03:58. Each connect builds a new `ws.Client` from the plugin's topics and symbols.
- **The universe carries a listing date.** `SymbolInfo.ListingDate` (from `asset.listed`) overrides `query_start` per symbol for backfill.
- **`marketstore-watchlists` is a separate Go module** (built with `replace => ../marketstore`). It cannot import marketstore's `internal/` packages.
- **`pgx/v5` is already a module dependency** (`go.mod`), used by `contrib/massive`.
- **Assets use joined-table inheritance** (`asset` plus `equity`/`etf`/`adr`/`bond`, discriminated by `type`). Sector and industry are columns on `equity`.
- **Python domain tables reference securities by ticker string** (`position.ticker`, `order.ticker`, `trading_signal.ticker`, `research_hit.symbol`), except `watchlist_asset.asset_id`.
- **fa-techan authenticates with fastapi-users**, which expects one `User` model carrying `email`, `hashed_password`, `is_active`, `is_superuser` and `is_verified`.
- **Plugins are Go `.so` files built against the marketstore module.** A package they import from marketstore shares its state with the host process.
- **The Python sync being ported** is `fin/cli/sync.py` (`fin` `b9455e2`). Its behaviour, verified on an empty database and on a copy of taichi's, is the reference for the Go port.

## Goals / Non-Goals

**Goals:**
- Every table has exactly one writer. Between marketstore and Python, the database's roles enforce it, not just a convention. Between `fin` and `web` (one role) it stays a convention.
- The cut-over fits in one weekend with markets closed, and changes as few credentials as possible.
- A fresh database and taichi's existing one converge to the same schema through the same migrations.
- Ids are preserved throughout, so backfill coverage and `watchlist_asset` survive.
- `fin` stays usable headless: `fin`'s migrations and models work without `fa-techan` installed.

**Non-Goals:**
- **Separating marketstore bar series on ticker reuse or ticker renames.** This change records listing periods, which makes a later change possible. Bars stay keyed by ticker here.
- **Moving bar data into Postgres.** marketstore remains the time-series store.
- **A public HTTP API for reference data.** Consumers read Postgres directly.
- **High availability for Postgres.** One master database, as today.

## Decisions

### D1. Three schemas in one database, owned by roles

| Schema | Owner role | Migrations | Readers |
|---|---|---|---|
| `market` | `marketstore` (new) | marketstore (Go) | `fa_techan` (SELECT, REFERENCES), `market_reader` (SELECT) |
| `fin` | `fa_techan` | `fin` (alembic) | `fa_techan` |
| `web` | `fa_techan` | `fa-techan` (alembic) | `fa_techan` |

Foreign keys run `web → fin → market` and never back. Ownership is enforced by grants: `fa_techan` has no `INSERT`/`UPDATE`/`DELETE` on `market`, so a Python write to a market table fails in Postgres, whatever the ORM allows.

- **`REFERENCES` is required.** Postgres checks it when a foreign key is created, and `SELECT` does not include it. Without it, `fin`'s `security_id` foreign keys fail with `permission denied`.
- **The Python role stays `fa_techan`.** It already owns the `fin` and `web` tables and is in fa-techan's `.env`. Keeping it means no ownership change on the Python side and no credential change in fa-techan.

**Bootstrap, not migrations, for roles.** Roles are cluster-wide, so a migration that creates them collides on every test database, and it would need `CREATEROLE` and a password in SQL. `refdata/bootstrap.sql` is run once with `psql` as the superuser. It is idempotent and does this:
1. It creates the `marketstore` and `market_reader` login roles if they do not exist. Passwords are set afterwards with `\password`, never in the file.
2. It runs `CREATE SCHEMA IF NOT EXISTS market AUTHORIZATION marketstore`.
3. It transfers ownership of the `public` tables that move to `market` (the D4 inventory) to `marketstore`. `ALTER TABLE ... OWNER TO` takes the owned sequences with it.

The grants are at the end of `00001_adopt` (D3), which marketstore runs as the owner. Privileges stay on a table through `SET SCHEMA` and `RENAME`, and default privileges cover the tables that later migrations create:
- `USAGE` on schema `market` to `fa_techan` and `market_reader`.
- `SELECT, REFERENCES ON ALL TABLES` to `fa_techan`, and `SELECT ON ALL TABLES` to `market_reader`.
- `ALTER DEFAULT PRIVILEGES` with the same grants, so that tables created by later migrations are covered.

If a role does not exist, the migration fails with Postgres's own error, which names the role.

*Alternatives:*
- **Separate databases.** This loses cross-schema foreign keys, the property that lets a watchlist entry point at a security.
- **One schema with a naming convention** (the status quo). Ownership would stay unenforced.

### D2. marketstore migrates `market` with embedded SQL and goose

- **Format.** Migrations are plain `.sql` files in `refdata/migrations/`, embedded with `go:embed` and applied with `pressly/goose/v3`. goose takes an `embed.FS`, a custom version table (`market.goose_db_version`), and a Postgres advisory lock, so two starting processes cannot race.
- **When they run.** On the master at startup, before any plugin loads, and through a new `marketstore tool refdata migrate|status` command for CI and manual use. The master is an instance without `replication.master_host`.
- **Replicas** never migrate. They check that the schema version is at least the one they were built for, and log an error if it is not. The backfill commands and `tool refdata sync` do the same check and never migrate.

*Alternatives:*
- **golang-migrate.** It is equivalent, but has a heavier driver/source abstraction.
- **A hand-written runner.** It is small, but means reimplementing locking and version bookkeeping.
- **Keeping alembic for `market`.** That puts the schema in a different repo, and a different language, from its only writer.

### D3. Baseline that adopts existing tables

Migration `00001_adopt` creates schema `market` if it does not exist (the bootstrap normally has). Then, for the D4 inventory's 18 reference tables, it is all or nothing:
- **All 18 exist in `public`** (taichi, p1): `ALTER TABLE public.<t> SET SCHEMA market` for each.
- **None exists** (a fresh database): it creates them, from `refdata/adopt/fresh.sql`.
- **Only some exist:** it fails, naming the present and the missing tables. No `fin` revision produces that state, so guessing would be wrong.

It is a goose **Go** migration (`refdata/adopt.go`), because plain goose SQL cannot branch, and wrapping 400 lines of DDL in `EXECUTE` strings inside a `DO` block would be unreadable. `fresh.sql` is taichi's schema of those tables (`pg_dump -s`), with `public.` replaced by `market.`. That schema was verified identical to what `fin`'s alembic history creates (`notes.md`, 1.3). `00001_adopt` ends with the grants (D1).

The runner refuses to migrate as any role but the schema's owner. A migration's tables belong to the role that runs it, and the default privileges cover only the owner's tables. A superuser run would leave tables that `marketstore` cannot alter and readers cannot see.

Ids and sequences move with the tables. Later migrations (D4) reshape `market` identically on both paths.

On the Python side, `fin`'s existing six revisions are replaced by a new baseline for schema `fin` that adopts its tables the same way. It also drops the junk tables (`intraday_bar`, `data_item`, `data_item_vendor`, `stats`) if they exist. `fa_techan` owns those tables, so this needs no ownership change. The old `public.alembic_version` is dropped after the stamp.

### D4. The `market` data model

- **`security`.** This is the renamed `asset`, ids preserved, single-table: `kind` (equity, etf, adr, bond), `name`, `description`, `market_id`, `composite_figi`, `cik`, `share_class_figi`, `first_listed`, `in_universe`, `universe_changed_at`. The subtype tables fold in; the few kind-specific columns become nullable columns.
  - *Why:* joined inheritance across a schema boundary makes every reader join four tables for one row.
  - `first_listed` is the former `asset.listed`. It is the backfill start that `SymbolInfo.ListingDate` carries today, and a rename does not change it.
  - `in_universe` is the former `is_active`.
- **`security_listing`.** Fields: `security_id`, `ticker`, `valid_from`, `valid_to`; the period is half-open, `[valid_from, valid_to)`. The listing has no exchange of its own: `security.market_id` already names it (through `market.exchange_id`), and a second copy could disagree. Exchange history is not tracked. Two partial unique indexes:
  - On `ticker WHERE valid_to IS NULL`: at most one security holds a ticker at a time.
  - On `security_id WHERE valid_to IS NULL`: a security has at most one open ticker. A composite FIGI identifies one share class on one exchange, so this holds for the vendor data, and it makes a rename unambiguous.

  An adopted `asset` row becomes one listing: `valid_from = listed` (null when unknown), and `valid_to = delisted`.
  - **Delisting** closes the listing.
  - **A ticker rename** closes one listing and opens another for the same security.
- **The universe** is the open listings of securities with `in_universe`: what marketstore ingests. `in_universe = false` is the reversible "deactivated" state. The view `market.universe` (`security_id`, `ticker`, `first_listed`, `kind`) is its one definition, and every reader uses it.
- **`classification`.** Fields: `security_id` (PK), `sector_id`, `industry_id`, `source` (yahoo, inferred_sic, inferred_nasdaq; null for an unclassified security with a SIC code), `sic_code`, `classified_at`. It is filled from `equity` and `adr`, which both carry sector and industry today. `fin` wrote the inferred sources as `sic` and `nasdaq-industry`, and the migration maps them. Plus `sector` and `industry`.
- **`yahoo_profile_cache`.** Fields: `symbol`, `fetched_at`, `status`, `sector`, `industry`. It replaces `~/.fin/yahoo-info.jsonl`, so a resumed or repeated run reuses answers, and the cache lives with the data.
- **`index`, `index_membership`.** `index_membership` is the former `equity_index`, with these fields: `index_id`, `security_id`, `valid_from`, `valid_to`. Adopted rows get `valid_from` = the migration date, because earlier history is unknown. `index` is a non-reserved keyword in Postgres and works unquoted as a table name, as it does today.
- **`security_vendor_coverage`.** This is the renamed `asset_data_vendor`, unchanged in content.
- **`broker_tradability`.** This is today's `asset_broker`.
- **`sync_run`.** Fields: `started_at`, `finished_at`, `vendor_sizes` and `counts` (jsonb), `error`. A dry run writes no row (D6), so there is no `dry_run` column.
- **Kept:** `exchange`, `market`, `country`, `currency`, `data_vendor`, `index_data_vendor`, `broker`.
- **Reference rows.** Migration `00005_reference_rows` creates the rows the sync and the coverage store need: the `USD` currency, the `US` country, the `alpaca` broker and the `massive` data vendor. `fin` made them by hand. An adopted database keeps its own.
- **Coverage follows the ticker, not only the security.** `security_vendor_coverage` is keyed by security, but bars are stored by ticker. When a security takes a ticker it did not hold before (a rename, or a return under another ticker), the sync deletes its coverage rows, so the new ticker is backfilled in full. A return under the same ticker keeps them.

**Table inventory.** Every table in `public` today has one fate:

| Today (`public`) | Becomes | Done by |
|---|---|---|
| `asset`, `equity`, `etf`, `adr`, `bond` | `market.security` (+ `security_listing`, `classification`) | marketstore |
| `asset_data_vendor` | `market.security_vendor_coverage` | marketstore |
| `asset_broker` | `market.broker_tradability` | marketstore |
| `equity_index` | `market.index_membership` | marketstore |
| `exchange`, `market`, `country`, `currency`, `sector`, `industry`, `data_vendor`, `index`, `index_data_vendor`, `broker` | same name in `market` | marketstore |
| `watchlist`, `strategy`, `strategy_run`, `run_snapshot`, `trading_signal`, `position`, `order`, `research_run`, `research_hit` | same name in `fin` | `fin` |
| `watchlist_asset` | `fin.watchlist_security` | `fin` |
| `intraday_bar`, `data_item`, `data_item_vendor`, `stats` | dropped | `fin` |
| `user` | `fin.user` + `web.user_auth` | `fin`, `fa-techan` |
| `access_token` | same name in `web` | `fa-techan` |
| `alembic_version` | dropped after the new stamps | `fin` |

The bootstrap transfers ownership of the marketstore rows of this table only.

### D5. Identity resolution

**Where the FIGI comes from.** Massive has no composite FIGI for 11% of the universe (`notes.md`, 0.2). The gaps include long-listed companies such as `ACGL`, not only new listings. So each Massive ticker gets an *effective FIGI*:
1. **Massive's composite FIGI**, when it gives one.
2. **Otherwise OpenFIGI's.** The sync looks the ticker up in OpenFIGI's mapping API (`idType: TICKER`, `exchCode: US`) on every run, for every ticker without a Massive FIGI. That is about 1,300 tickers today: 14 requests with an API key, or about 6 minutes without one. Massive and OpenFIGI agree where both answer (`AAPL`: `BBG000B9XRY4`).
   - A lookup that returns several securities gives no FIGI.
   - When OpenFIGI fails or throttles after retries, those tickers have no FIGI for this run. That is not an error: it only means the CIK rule below decides them.
   - After three requests fail in a row, OpenFIGI is taken to be down, and the remaining tickers are not asked. An outage then costs at most about 3.5 minutes, not hours of retries across 135 batches.

Together the two sources cover 97.55% of the universe, with no collisions (`notes.md`). The remaining 2.5% is mostly preferred shares and exchange-listed bonds.

**Matching.** The sync matches each Massive ticker to a security in this order:
1. **The effective FIGI matches a security.** It is the same security.
   - Its open listing for that ticker continues.
   - If the security holds a different open ticker, that is a **rename**: close the old listing and open the new one.
2. **No FIGI match, but the ticker's open listing belongs to a security without a FIGI** (legacy rows before the first sync). It is the same security, and the FIGI is recorded. The exception is a CIK mismatch (below), which makes it rule 3.
   - **A legacy security that returns.** When no security holds the ticker open, a delisted security without a FIGI whose *last* listing had that ticker is the same security, and gets a new open listing (taichi's PSNYW, found by the parity run, 6.7). A CIK mismatch makes it rule 3. When two such securities share the last ticker, it is too ambiguous: rule 3.
     - **Only within 365 days of the delisting.** A legacy security never gets a FIGI, because the vendors no longer list it. Without a limit, any company that lists under its ticker years later would revive it: the reuse this model exists to prevent. After the window, the ticker makes a new security. taichi has about 978 such rows; none can be revived after 2027-11-28.
3. **Otherwise** it is a **new security.** If another security still holds the ticker's open listing, that listing is closed first. That is ticker reuse: the old security keeps its history and stops matching the ticker.

**No usable FIGI: the CIK decides.** A ticker has no usable FIGI when neither source gives one, or when one FIGI is effective for two or more tickers in the same run (a collision, counted as `figi_collision`). For such a ticker:
- **It is reuse** when the ticker's open listing belongs to a security whose CIK is known and differs from Massive's CIK for the ticker. A different SEC registrant is a different company. The result is a new security, as in rule 3.
- **Otherwise it is the same security** as the ticker's open listing, whatever FIGI that security has, or a new security when there is no open listing. The run counts it as `identity_unverified`.

So a FIGI that is missing for a day never splits a security. A collision cannot make tickers "rename" back and forth. And a recycled ticker is caught even without a FIGI, as long as the new company has a different CIK.

CIK cannot tell apart two securities of one company (a share class reusing a sibling's ticker). Without a FIGI that case is matched by ticker, and counted as unverified.

**Delisting is decided per security, after identity.** All Massive tickers are resolved first. A security is on Massive when some Massive ticker resolved to it. Alpaca has no FIGI, so a security is on Alpaca when its resolved open ticker is tradable there. After FB→META, the security is therefore renamed, not delisted.

*Alternatives:*
- **Match by CIK alone.** CIK identifies the issuer, not the security. One company has several share classes and warrants (PSNY, PSNYW), so CIK alone would merge them. That is why it is only the tiebreaker when there is no FIGI.
- **Massive's FIGI only, ticker as the fallback.** That leaves 11% of the universe, including S&P 500 members, with no protection against a recycled ticker.
- **Massive's `list_date` as a reuse signal.** It was not measured, and a rename's `list_date` behaviour is unknown.

### D6. The sync is a core service on the master

- **Location.** `refdata/sync` lives in the marketstore binary, not in a plugin.
  - *Why:* both the massive plugin and the watchlist plugin consume its output, and a plugin's lifetime and config are its own.
  - *How it runs:* it runs when `sql.sync.enabled` is true and the instance is the master (no `replication.master_host`).
- **Vendor clients.** They are ported from `fin`, plus OpenFIGI (new, D5): Massive reference tickers and ticker details (SIC), OpenFIGI mapping, Alpaca assets (raw JSON, so an exchange that is new to the vendor cannot fail the sync), the Nasdaq screener, Yahoo `quoteSummary` (`assetProfile`, with the cookie-and-crumb handshake that yfinance performs), and the Wikipedia index tables (parsed with `golang.org/x/net/html`).
  - *Limits:* every request ends after 60 s, and a run after 3 h. A run that is cut short closes its `sync_run` row and releases the sync lock.
  - *Secrets:* an error never carries a request URL. Massive's API key is a query parameter, and errors are logged and stored in `sync_run.error`, which the reader roles can read.
  - *Yahoo's handshake:* when Yahoo refuses the crumb, no new handshake is tried for a wait that doubles (up to 5 minutes), and lookups in that time fail without a request. The 5% guard then skips classification.
  - *Where they live:* under `refdata/vendors/`, separate from `contrib/massive/api`, so the sync does not depend on a plugin package.
- **Schedule.** Daily at `sql.sync.time` (America/New_York, default `01:30`). It also runs at startup when the last successful `sync_run` is older than 24 h. A run takes about 30 minutes, most of it Yahoo, and finishes well before the 03:00 overnight backfill and the 04:00 premarket.
  - *"Successful"* means the universe phase succeeded. Each run records it in `sync_run.counts.universe_ok`.
  - *The sync date* is the date in America/New_York, whatever the host's time zone. Listings and index memberships start and end on it. taichi is in America/Denver, where the 01:30 New York run happens the evening before.
- **Phases and transactions:**
  1. **Universe and identity:** one transaction. The plan is made before it opens, because planning asks Massive for the details of each new security. The transaction first checks that the securities are still the ones the plan was made from; if not, it writes nothing and the run records the error.
  2. **Classification:** its own transaction.
  3. **Indexes:** their own transaction.

  A failed later phase never rolls back an earlier one, as in `fin sync`. Each run writes a `sync_run` row.
- **Dry run.** `marketstore tool refdata sync --dry-run` runs the same plan against the configured database, prints it, and writes nothing (not even `sync_run`). That is the review step before a first real run. If the database's schema is older than the binary's, it stops with an error naming both versions and does not migrate.
- **Supported types.** These are the Massive ticker types that `fin sync` maps today (`MODEL_TICKER_TYPES` in `fin/cli/sync.py`):
  - equity: CS, OS, PFD;
  - bond: BOND, AGEN, EQLK, SP;
  - etf: ETF, ETN, ETS, ETV, FUND, BASKET;
  - adr: ADRC, ADRP, GDR, NYRS.

### D7. The vendor-response check replaces the percentage cap

Before any universe change, the sync checks every vendor list:
- **Abort the universe phase** when a list is empty, or has fewer than `sql.sync.min_vendor_fraction` (default 0.9) times the current universe size. The run records the reason in `sync_run.error`.
- **Then apply all changes**, whatever their count.

The failure the old cap guarded against is a truncated vendor response. Delisting already needs both vendors to agree, and a truncated list is visible directly in its size. A backlog of genuine delistings, such as the 351 on taichi after four months without a sync, is never blocked.

The classification phase keeps its own guard: it skips, writing nothing, when Yahoo fails for more than 5% of equities after a retry.

### D8. One `sql:` section and a `refdata` package in core

```yaml
sql:
  dsn: "postgres://marketstore:...@localhost:5432/fa_techan"
  sync:
    enabled: true
    time: "01:30"
    min_vendor_fraction: 0.9
    massive_api_key: ...
    alpaca_api_key: ...
    alpaca_api_secret: ...
    openfigi_api_key: ...   # optional; raises OpenFIGI's rate limit
```

- **No `mode` key.** Master or reader follows `replication.master_host` (`IsReplica()`), so the two settings cannot disagree.
- **Typed API.** `refdata` exposes `Universe()` (a snapshot), `SubscribeUniverse()` (the universe together with a channel of the add/remove deltas after it), `Classifications()`, and `Coverage` (read and write for the massive plugin).
  - *Why the subscription returns the universe:* a subscriber that reads first and subscribes later misses a change published in between. The deltas are therefore relative to the universe the subscription returns, and a subscriber that read earlier applies `DiffUniverse(earlier, returned)`.
  - *Opening:* the master calls `OpenAndMigrate`. Replicas and tools call `Open`, which never migrates. Each universe entry carries the security id, the ticker and `first_listed`, which is what `SymbolInfo` holds today.
- **Process-wide instance.** Startup opens it, and `internal/di` wires it. Plugins get it from the public `refdata.Default()`, which returns nil when `refdata` is disabled. `marketstore-watchlists` is a separate module, so it cannot import `internal/di`. A plugin shares the host's package state (see Context), so `Default()` returns the host's instance.
- **Backfill commands.** `backfill/flatfiles/cmd` and `backfill/rest/cmd` already parse the whole `mkts.yml`. They open their own instance from its `sql:` section with `refdata.Open` (through `massiveconfig.OpenRefdata`), check the schema version, never migrate, and use `Universe()` and `Coverage` instead of `FetchSymbolsFromDB` and `sync_queries`.
- **No SQL in config.** The removed keys (proposal, BREAKING) fail startup, and fail the backfill commands, with an error that names the key and its replacement, the same style as `backfill_adjusted` in `massive/raw-bars`.
- **Startup on the master.** `refdata` opens before anything else and migrates. If Postgres is unreachable or a migration fails, startup fails with the error: a master without its reference data would ingest the wrong universe. systemd's `Restart=on-failure` (taichi: every 5 s) retries until Postgres is back. A replica never fails on the schema version: it logs the mismatch and starts.
- **Without `sql:`,** `refdata` is disabled. The massive plugin then uses its static `symbols` list, and the aggregates are empty, as today without a DSN.

### D9. Live universe changes on the master

The massive plugin subscribes to universe deltas. The 01:30 sync normally finishes while the connection is down for the night, so a delta first updates the plugin's own symbol set:
- **Its symbol set.** The `SymbolInfos` and stream topics change under a lock. The 03:00 overnight backfill and the 03:58 connect read this set, so an added ticker is backfilled and streamed from then on, and a removed one is not.
- **The live connection, when there is one.** It gets `AddTickers` for added tickers, plus a backfill request from `query_start` (or `first_listed`, if that is later). It gets `RemoveTickers` for removed tickers. That happens when a sync runs during extended hours, for example the stale-at-startup run.
- **Removed tickers** keep their stored bars.
- **A renamed ticker** arrives as the old ticker removed and the new one added, for the same security. Its coverage was reset by the sync (D4), so the backfill fetches the new ticker's whole history.

The plugin reads the universe when it is built and subscribes when it runs. It applies the difference between the two first (D8), so a change in between is not lost.

No restart or reconnect is needed. Split ingestion (`massive/split-ingestion`) tracks the same set.

### D10. Replicas read `market` as `market_reader`

- **What runs.** A replica (an instance with `replication.master_host`) runs `refdata` as a reader, against the master's database: no migrations and no sync.
- **What it reads.** Classifications, for the aggregates, with the existing hourly reload and backoff.
- **`docs/replication/replica-postgres.md`** changes: `sector_reader` becomes `market_reader`, created by the bootstrap and granted by `00001_adopt` (D1), and the config becomes one `sql:` section.

### D11. Python ORM: one registry, read-only market mapping, contract test

- **One registry.** `fin.db` exports one SQLAlchemy registry (`Base`, one `MetaData`). Every model sets `__table_args__ = {"schema": ...}`. With a single `MetaData`, string foreign keys across schemas (`ForeignKey("market.security.id")`) resolve, and relationships work.
- **`fin.db.market`** maps the `market` tables read-only:
  - A `before_flush` listener raises on any pending market object, so the mistake fails in tests with a clear message.
  - The grants (D1) are the real guard.
- **Autogenerate.** It never sees `market`: each alembic env's `include_object` keeps only its own schema.
- **Contract test** in `fin`'s CI: start Postgres, run `marketstore tool refdata migrate` (from a pinned marketstore release, or a container image), reflect `market`, and compare it with `fin.db.market`'s metadata (tables, columns, types, nullability). A marketstore schema change then fails `fin`'s CI, not production.
- **Domain tables get `security_id`.** `position`, `order`, `trading_signal` and `research_hit` gain `security_id → market.security`. Their ticker columns stay, as the symbol recorded at the time. `watchlist_asset` becomes `watchlist_security`.

*Alternative:* expose `market` to Python as views. That would give a stable API that marketstore can refactor behind, but it adds a layer to maintain. It is deferred until marketstore actually needs to refactor; the contract test makes the need visible.

### D12. Two alembic environments with their own version tables

- **`fin`** has its own env: version table `fin.alembic_version`, history in `fin/migrations/versions`. A headless deployment runs fin's `db upgrade` alone.
- **`fa-techan`** has its own env: version table `web.alembic_version`. Its `db upgrade` upgrades `fin` first, then `web`.
- **Cross-schema dependencies.** A `web` revision that needs a `fin` table declares it in a module-level `requires_fin = "<rev>"`. `fa-techan`'s `env.py` refuses to run that revision unless `fin.alembic_version` contains it or a descendant.

This replaces the current stitched setup, and corrects the shared-table, branch-label approach discussed earlier. Alembic resolves every revision in its version table against its script directories. With one shared table, `fin`'s env would fail on `web`'s revisions, so `fin` could not migrate headless.

*Alternative:* one shared history with branch labels and `depends_on`. It is simpler to order, but loses headless `fin` migrations, which is the reason the library/server split exists.

### D13. `user` identity in `fin`, authentication in `web`

- **`fin.user`:** `id` (integer, as fa-techan's `SQLAlchemyBaseUserTable[int]` uses today, ids preserved), `email` (unique), `first_name`, `last_name`, `created_at`, `updated_at`: the identity columns of today's `public.user`.
- **`web.user_auth`:** `user_id` (PK, FK `fin.user`), `hashed_password`, `is_active`, `is_superuser`, `is_verified`.
- **One model for fastapi-users.** `fa-techan`'s `User` subclasses `fin`'s `User` with joined-table inheritance over `web.user_auth`, so fastapi-users still sees one model with every field it expects.
- **Elsewhere in `web`:** `access_token` references `fin.user`. fa-techan has no OAuth table today.
- **Ownership.** Watchlists, portfolios and positions reference `fin.user`, so a headless script can create a user's curated watchlist, and the webapp adds only the ability to log in as that user.

*Alternative:* keep `user` in `web` and use an unconstrained `owner_id` in `fin`. That loses referential integrity on every user-owned row.

## Risks / Trade-offs

- **[A ticker added while the stream is live gets bars before its backfill]** → With flat files configured (taichi), history comes from the flat-file pass, which plans by coverage, so it is complete. Without flat files, the REST pass starts a symbol that has no coverage from its newest local bar, so such a ticker would get no history. Not fixed here: it needs a decision on that fallback (`backfillForward`).
- **[The flat-file path re-downloads its last covered date]** → Known, and unchanged here (`notes.md`, 3.1): coverage timestamps mean a date in one path and an instant in the other. Reading them in UTC instead would make the REST path's 20:00 New York stamps read as the next day, and skip a day. It needs one meaning for both paths.

- **[Yahoo's crumb handshake changes, and there is no yfinance to absorb it in Go]** → The handshake lives in one small client with a recorded-response test. A Yahoo outage only skips classification (D7), and the previous classification stays in place.
- **[Porting the sync to Go loses `fin sync`'s verified behaviour]** → Parity test: restore the pre-cut-over dump twice. Run `fin sync` on one copy, still in the old layout. Migrate the other copy and run the Go sync on it. Then require identical universes and classifications before `fin sync` is removed.
- **[The universe is frozen from the cut-over until the Go sync ships]** → Accepted, to keep the cut-over to one weekend. At the cut-over `fin sync` is disabled: it targets the old tables, and the grants would reject its writes anyway. While the universe is frozen, delisted tickers stream nothing and cost nothing, and new listings are missed until the first Go sync, whose additions are backfilled from `query_start`. If the gap grows past about two weeks, the user decides whether to add tickers by hand through a `tool refdata` command.
- **[The cut-over misses a reader of the old tables]** → Every marketstore reader is listed in Context, including the backfill commands. A removed config key fails startup, so a forgotten `mkts.yml` key fails loudly, not silently.
- **[FIGI coverage is incomplete, so identity falls back to tickers]** → Measured (`notes.md`): Massive alone covers 88.97%, Massive then OpenFIGI 97.55%. The rest is decided by CIK, and only same-company cases stay unverified. `identity_unverified` and `figi_collision` are counted per run, so a drop in coverage is visible.
- **[OpenFIGI is a new outside dependency, rate-limited, free]** → It is only consulted for Massive's gaps, and its failure degrades identity to the CIK rule for one run; it never fails the sync. An API key (`sql.sync.openfigi_api_key`) raises the limit from 25 requests per minute to 25 per 6 seconds.
- **[A schema move breaks a running reader]** → The move runs with marketstore stopped and fa-techan stopped, on a weekend. Every reader is in this change's scope, and they switch together.
- **[Ticker-keyed bars mix two securities after reuse]** → A non-goal here. Listing periods (D4) record when it happened, so a later change can split the series. Until then, `sync_run` counts reuse events so they are visible.
- **[Python cannot write reference data any more, e.g. a manual fix in the admin]** → The intended effect. Fixes go through marketstore (a `tool refdata` command) so that the next sync does not undo them.
- **[A core Postgres dependency in a fork of upstream marketstore]** → `refdata` is disabled without `sql:`, and core does not import it outside `internal/di` and the startup path. Upstream-style deployments are unaffected.

## Migration Plan

1. **Measure:** FIGI/CIK coverage of taichi's universe from Massive and OpenFIGI (read-only). Done: `notes.md`.
2. **marketstore `refdata` baseline:**
   - `00001_adopt` and the reshaping migrations (D3, D4).
   - The `tool refdata migrate|status` command.
   - Test both paths (fresh, and taichi's dump restored) on p1 scratch databases.
3. **marketstore readers switch to `refdata`:** universe, coverage and classifications, in the plugins and the backfill commands. Removed config keys fail startup.
4. **`fin` and `fa-techan`:** schema-aware models, a new `fin` baseline, separate alembic envs, `user` split, junk models and tables deleted, and the contract test.
5. **Cut-over on taichi** (this weekend, markets closed, approved by the user):
   1. Back up (`pg_dump -Fc`).
   2. Stop marketstore and fa-techan, and disable any scheduled `fin sync`.
   3. Run `refdata/bootstrap.sql` with `psql` as the superuser, then set the `marketstore` and `market_reader` passwords with `\password`.
   4. Run `marketstore tool refdata migrate`.
   5. Run the `fin`/`fa-techan` upgrades.
   6. Update `mkts.yml`: remove the SQL keys, and add `sql:` with the `marketstore` role. fa-techan's `.env` is unchanged.
   7. Start both.
   8. Compare the universe with the pre-cut-over `asset WHERE is_active AND delisted IS NULL`.
6. **Go sync** (after the cut-over; the universe is frozen until then):
   - Port it with the parity test.
   - Dry run on taichi for review.
   - Enable the daily schedule.
   - Remove `fin sync`.
7. **p1 (replica):** a `sql:` section with `market_reader`, once the user's network design is in place.

**Rollback:**
- Before step 5 nothing on taichi has changed.
- During or after step 5, restore the dump into a fresh database and start the previous builds (the marketstore commit and the `fin` branch head are recorded in `notes.md` before the cut-over). Restore the old `mkts.yml` too. The new roles can stay: the old builds connect as `fa_techan` and never use them.

## Open Questions

- Should `market_reader`'s password come from `mkts.yml` or from a `PGPASSFILE`? Both work with pgx. This is decided when the replica is set up.
- Should `yahoo_profile_cache` keep only the latest answer per symbol or a history? The latest only is enough for the sync. A history would show classification drift.
