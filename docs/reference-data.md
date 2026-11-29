# Reference data (`sql:`)

MarketStore stores bars, trades and quotes. What those series are *about* is
reference data: which securities exist, their tickers over time, their sector
and industry, and which indexes they belong to. It lives in Postgres, in the
schema `market`, and marketstore owns it:

- **The master** migrates the schema at startup and keeps it current with a
  daily sync from Massive, Alpaca, OpenFIGI, Yahoo, the Nasdaq screener and
  Wikipedia.
- **Plugins** read it through the `refdata` package: the massive plugin takes
  its symbol universe from it and records backfill coverage in it, and the
  watchlist plugin's sector and industry aggregates read their mappings from
  it.
- **A replica** only reads, from the master's database. See
  [replication/replica-postgres.md](replication/replica-postgres.md).

Without a `sql:` section none of this is enabled: the massive plugin uses its
static `symbols` list, and the aggregates are empty.

## The database: three schemas, three owners

The reference data shares one Postgres database with the Python stack. Each
schema has one owner, and only the owner migrates it:

| Schema | Owner role | Migrated by | Holds |
|---|---|---|---|
| `market` | `marketstore` | marketstore (goose, embedded) | securities, ticker listings, classification, indexes, vendor coverage, sync runs |
| `fin` | `fa_techan` | the `fin` library (alembic) | users (identity), watchlists, positions, orders, strategies, research |
| `web` | `fa_techan` | fa-techan (alembic) | authentication and the web app's own tables |

`fa_techan` has `SELECT` and `REFERENCES` on `market`: the Python stack reads
the reference data and points its rows at `market.security`, but cannot write
it. `market_reader` has `SELECT` only, for replicas.

The main tables and views:

- **`market.security`**: one row per security, whatever its tickers:
  `kind` (equity, etf, adr, bond), name, market, `composite_figi`, `cik`,
  `first_listed`, and `in_universe`.
- **`market.security_listing`**: the tickers a security held, each over
  `[valid_from, valid_to)`. At most one open listing per ticker and per
  security. A rename ends one listing and opens another; ticker reuse ends
  the old holder's listing.
- **`market.universe`** (a view): the securities the master ingests, by their
  open ticker. Every reader of the universe reads this view.
- **`market.classification`**: sector, industry, their `source` (`yahoo`,
  `inferred_sic`, `inferred_nasdaq`) and the SEC SIC code.
- **`market.index_membership`**: index members over periods.
- **`market.security_vendor_coverage`**: the backfill window confirmed per
  security and data vendor (`minutely_*`, `daily_*`).
- **`market.sync_run`**: one row per sync, with the vendor list sizes, the
  counts of every kind of change, and the errors.

## Setting up a database

1. **Bootstrap** (once per database, as a Postgres superuser). It creates the
   roles `marketstore` and `market_reader` (with `LOGIN`, without passwords)
   and the schema `market`, and hands marketstore the reference tables that
   an older layout kept in `public`. It is idempotent.

   ```bash
   sudo -u postgres psql -d fa_techan -v ON_ERROR_STOP=1 -f refdata/bootstrap.sql
   sudo -u postgres psql -d fa_techan -c '\password marketstore'
   ```

2. **Migrate.** The master does it at startup. To do it by hand, or in CI:

   ```bash
   marketstore tool refdata migrate --dsn postgres://marketstore@localhost:5432/fa_techan
   marketstore tool refdata status  --dsn postgres://marketstore@localhost:5432/fa_techan
   ```

   An existing database in the old layout (fin's tables in `public`) is
   adopted by the first migration: the tables move with their rows and ids.
   It must be at fin revision `a3c5e7f9b1d2` first; the migration refuses
   any other and says how to get there.

   A fresh database gets the tables and the few rows everything else builds
   on (the `US` country and its currency, the `alpaca` broker, the `massive`
   data vendor). Its universe is empty until the first sync, and the massive
   plugin refuses an empty universe: run `tool refdata sync` once (see below)
   before the first start with the plugin.

3. **Then the Python side:** `uv run db upgrade head` in fa-techan migrates
   `fin`, then `web`. Both need `market` to exist.

## Configuration

`mkts.yml` gets a top-level `sql:` section:

```yaml
sql:
  # The master connects as marketstore; a replica as market_reader.
  dsn: "postgres://marketstore:PASSWORD@localhost:5432/fa_techan?sslmode=disable"
  sync:
    enabled: true            # the master only; ignored on a replica
    time: "01:30"            # daily, HH:MM America/New_York
    min_vendor_fraction: 0.9 # see "Safety" below
    massive_api_key: "..."
    alpaca_api_key: "..."
    alpaca_api_secret: "..."
    openfigi_api_key: ""     # optional: raises OpenFIGI's rate limit
```

| Key | Default | Meaning |
|---|---|---|
| `sql.dsn` | (required) | the database. Keep the file readable only by marketstore's user: it holds a credential |
| `sql.sync.enabled` | `false` | run the daily sync on this master |
| `sql.sync.time` | `01:30` | when, in America/New_York |
| `sql.sync.min_vendor_fraction` | `0.9` | a vendor list smaller than this share of the universe is treated as truncated |
| `sql.sync.massive_api_key`, `alpaca_api_key`, `alpaca_api_secret` | | required when the sync is enabled |
| `sql.sync.openfigi_api_key` | | optional |

**Startup.** The master opens the database before anything else and applies
pending migrations. If it cannot, it does not start: a master without its
reference data would ingest the wrong universe. A replica never migrates; it
logs a schema older than its binary and starts anyway.

**Removed keys.** The massive plugin's `symbols_dsn`, `symbols_query` and
`sync_queries`, and `dsn` and `query` in any watchlist `strategy_config`
entry, are gone. A config that still has them fails to parse, with the key
named.

## The sync

It runs on the master when `sql.sync.enabled` is true: daily at
`sql.sync.time`, and at startup when the last successful run is more than
24 hours old. A run takes a few minutes with Yahoo's answers cached (they are
reused for 20 hours), and about half an hour without. It has three phases,
each in its own transaction; a failed phase never undoes an earlier one:

1. **Universe and identity.** The universe is every security Massive lists as
   active, with a supported type, that Alpaca reports as tradable.
   - **Identity:** a ticker is matched to a security by its composite FIGI
     (Massive's, else OpenFIGI's), then by the ticker's open listing, unless
     the CIK differs, which is ticker reuse. Otherwise it is a new security.
     A security delisted before the first sync has no FIGI; it comes back
     under its last ticker only within 365 days of its delisting.
   - **A rename** (the same FIGI under another ticker) ends one listing and
     starts another for the same security. Its backfill coverage is dropped,
     because bars are stored by ticker: the new ticker is backfilled in full.
   - **Leaving:** a security gone from both vendors is delisted (its listing
     ends); one on only one vendor is deactivated (out of the universe, the
     listing kept). It comes back when it is on both again.
   - **Dates:** listings and index memberships start and end on the date in
     America/New_York, whatever the host's time zone.
   - The master's ingest follows the change at once, without a restart: the
     massive plugin subscribes new tickers, backfills their history and
     unsubscribes removed ones.
2. **Classification** of the universe's equities, in Yahoo's sector and
   industry scheme. Where Yahoo has no answer, the sector is inferred from
   the SIC code or the Nasdaq screener industry.
3. **Index memberships** of the Dow Jones Industrial, Transportation and
   Utility Averages, the NASDAQ-100 and the S&P 500.

**Safety.**
- **The universe phase** changes nothing when a vendor list is empty, or
  smaller than `min_vendor_fraction` of the current universe: that is a
  truncated response, not a mass delisting. Any other change is applied,
  however large.
- **Classification** is skipped, writing nothing, when Yahoo fails for more
  than 5% of the equities.
- **An index** whose source fails, or lists fewer than half its current
  members, stays as it was; the other indexes still sync.
- **Time limits.** A vendor request ends after 60 seconds, and a run after
  3 hours; such a run closes its `sync_run` row with the error.
- **OpenFIGI** is optional. After three failed requests in a row the sync
  stops asking it for that run, and the CIK decides those tickers.
- **Yahoo.** When it refuses the handshake that every lookup needs, the sync
  waits before another handshake (doubling, up to 5 minutes); the lookups in
  that time fail, and the 5% rule skips classification.
- **Secrets.** Errors name a vendor's host, never a request URL: Massive's
  API key is a query parameter, and `sync_run.error` is readable by every
  role that reads `market`.

Each run is recorded in `market.sync_run`:

```sql
SELECT started_at, finished_at - started_at AS took, counts->'universe_ok' AS ok,
       error, counts->'universe'
FROM market.sync_run ORDER BY id DESC LIMIT 5;
```

`counts.universe_ok` says whether the universe phase succeeded. The run at
startup happens when the last run with it is more than 24 hours old.

**On demand.** `tool refdata sync` runs it once with the `sql:` section of
`mkts.yml`. `--dry-run` computes the same universe plan and prints every
count and the affected tickers, writing nothing, not even `sync_run`. Review
a dry run before the first real sync. Its classification and index sections
are computed on today's universe, because the dry run applies none of the
universe changes. A sync already running makes the command fail.

```bash
marketstore tool refdata sync --config mkts.yml --dry-run
marketstore tool refdata sync --config mkts.yml
```

## Tests

The package's tests run against a real Postgres. They need
`REFDATA_TEST_DSN`, a URL-form DSN of a superuser (the bootstrap creates
roles); each test creates and drops its own database. Without the variable
they skip, and `make unit-test` passes without them.

```bash
REFDATA_TEST_DSN=postgres://tester@127.0.0.1:5432/postgres make refdata-test
```
