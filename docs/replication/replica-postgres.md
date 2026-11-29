# Replicas and the master's Postgres

A replica mirrors the master's market data through replication
(see [logical_replication_design.md](../design/logical_replication_design.md)).
The reference data does not travel that way. It lives in the master's
Postgres database, in the schema `market`, which the master migrates and its
daily sync maintains (see [../reference-data.md](../reference-data.md)). This
page explains what a replica reads from it, and how.

## What a replica reads from Postgres

| Reader | Data | On a replica |
|---|---|---|
| `SECTOR_AGGREGATE` watchlist | each universe equity's sector | reads the **master's** `market` schema |
| `INDUSTRY_AGGREGATE` watchlist | each universe equity's industry and sector | reads the **master's** `market` schema |
| massive bgworker | the symbol universe and backfill coverage | **not used**: ingest runs on the master only, and a replica receives its output through replication |

A replica never writes to Postgres and never migrates it. It connects as
`market_reader`, which can only read `market`.

## One source of truth

The master's database is the only copy of the reference data. Do not give a
replica a Postgres of its own. Two databases classify differently: they cover
different symbols and were refreshed at different times. The replica's sector
and industry lists would then differ from the master's for reasons that have
nothing to do with replication.

## What the master must provide

The network layer (addresses, names, routing, firewall policy) belongs to
the network design, not to MarketStore. The requirements below say *what*
must be true. *How* it is done is up to that design.

1. **A stable name for the master's database host.** The replica's DSN uses
   it. Do not hard-code IP addresses: a host on DHCP changes address, and an
   address in a DSN, `pg_hba.conf` or a firewall rule then silently stops
   matching.
2. **The `market_reader` role, with a password.** `refdata/bootstrap.sql`
   creates it (with `LOGIN`), and the first migration grants it `SELECT` on
   `market`, including tables that later migrations add. Only the password is
   left, as a Postgres superuser on the master:

   ```bash
   sudo -u postgres psql -d fa_techan -c '\password market_reader'
   ```

   Never give a replica the `marketstore` or `fa_techan` credentials. Those
   can write the data the master ingests from.
3. **Postgres reachable from the replicas.** `listen_addresses` must
   include an interface the replicas can reach (changing it needs a
   Postgres restart). `pg_hba.conf` needs a `host` (or `hostssl`) entry for
   `market_reader` from the replicas' network, using `scram-sha-256`. The
   firewall must allow 5432/tcp from the replicas only.
4. **Optionally, TLS.** The data is not sensitive, and `scram-sha-256`
   never sends the password. But without TLS the query results cross the
   network in plain text. Use `hostssl` and `sslmode=verify-full` when that
   matters, or reach Postgres through an encrypted tunnel or overlay network.

Restarting the master's Postgres is safe for replicas. See "Behaviour"
below.

## Replica configuration

In the replica's `mkts.yml`, add a `sql:` section with the master's database,
the `market_reader` role and the master's stable name, written here as
`MASTER_DB_HOST`. The aggregates need no keys of their own besides `refresh`.
See [examples/replication/mkts-replica.yml](../../examples/replication/mkts-replica.yml).

```yaml
sql:
  dsn: "postgres://market_reader:PASSWORD@MASTER_DB_HOST:5432/fa_techan?sslmode=require"

bgworkers:
  - module: /path/to/marketstore-watchlists/watchlist.so
    name: WatchlistBaselines
    config:
      strategy_config:
        SECTOR_AGGREGATE:
          refresh: "1h"   # optional reload interval (Go duration), default 1h
        INDUSTRY_AGGREGATE:
          refresh: "1h"
```

- **Replica or master** follows `replication.master_host`, as for the rest of
  replication: with it set, the instance only reads, and `sql.sync` is
  ignored (the log says so).
- **`sslmode`.** Use `require` (or `verify-full`) when the master offers
  TLS, and `disable` when the connection runs inside an encrypted tunnel or
  overlay.
- **The password.** `mkts.yml` now holds a credential. Keep it out of version
  control, as the master's `mkts.yml` already is, and readable only by the
  user that runs MarketStore.
- **Removed keys.** The aggregates' former `dsn` and `query` keys are gone; a
  config that still has them fails to parse.

## Behaviour

- **Startup.** The replica connects as a reader and never migrates. When the
  master's schema is older than the replica's binary, it logs
  `schema market is at version N, older than this binary's M` and starts
  anyway: upgrade the master first, then the replicas.
- **Mappings.** They load in the background, so the server starts even when
  Postgres is unreachable. Until the first load succeeds, both lists are
  empty. A failed load is retried after 30 s, then 1 min, doubling up to the
  refresh interval. The log shows each failure as
  `[sector_aggregate] load failed, retrying in ...`.
- **Steady state.** Every `refresh` the mappings reload. A reclassification
  by the master's sync reaches replicas within that interval, without a
  restart. When a reload fails, the last good mapping stays in use.
- **Log line on success:** `[sector_aggregate] loaded N mappings; next
  reload in 1h0m0s` (and the same for `industry_aggregate`).

## Verifying a replica

1. Both log lines show the same `N` on the master and on the replica.
2. At a quiet time (a weekend, or after 20:00 ET), the sector and industry
   lists match:

   ```bash
   for h in MASTER REPLICA; do curl -s "http://$h:5993/v1/watchlists/SECTOR_AGGREGATE" > "/tmp/sector-$h.json"; done
   cmp /tmp/sector-MASTER.json /tmp/sector-REPLICA.json && echo identical
   ```

   During a session the lists can differ by a few milliseconds of tick
   timing. Compare at a quiet time.
3. To check the role, run `psql` as `market_reader` against the master and
   try an `UPDATE market.sector SET name = name`: it must fail with
   `permission denied`.
