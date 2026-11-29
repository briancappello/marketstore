## Purpose

Keeps the universe of tradable securities current from Massive and Alpaca every day before premarket, on the master, and makes the master ingest the new universe without a restart.

## ADDED Requirements

### Requirement: The universe is Massive and tradable on Alpaca
The sync SHALL put in the universe every security Massive lists as active with a supported type and Alpaca reports as tradable. The supported types SHALL be the ones `fin sync` maps today: CS, OS, PFD, BOND, AGEN, EQLK, SP, ETF, ETN, ETS, ETV, FUND, BASKET, ADRC, ADRP, GDR and NYRS. A security is listed by Massive when a Massive ticker is identified as that security (`refdata/securities`). It is listed by Alpaca when its open ticker is among Alpaca's active assets, tradable or not. A security that leaves the universe SHALL be:
- **delisted** (its listing ends) when neither Massive nor Alpaca lists it;
- **deactivated** (out of the universe, listing still open) otherwise.

A deactivated security SHALL return to the universe when it is again on both. An empty database SHALL be populated by the same sync: the migrations SHALL create every row the sync needs to exist.

Listings SHALL start and end on the sync date, which is the date in America/New_York, whatever the host's time zone.

When a security takes a ticker it did not hold before, its recorded backfill coverage SHALL be dropped, so that the new ticker's history is backfilled in full. A security that returns under its last ticker SHALL keep its coverage.

#### Scenario: Gone from both vendors
- **WHEN** a security in the universe is listed by neither Massive nor Alpaca
- **THEN** its listing ends with the sync date

#### Scenario: On one vendor only
- **WHEN** a security in the universe is listed by Massive but not by Alpaca
- **THEN** it is deactivated, and its listing stays open

#### Scenario: Back on both
- **WHEN** a deactivated security is listed by Massive and tradable on Alpaca again
- **THEN** it is back in the universe

#### Scenario: Empty database
- **WHEN** the sync runs against a database that only the bootstrap and the migrations have touched
- **THEN** afterwards the universe equals Massive's active tickers that are tradable on Alpaca

#### Scenario: A host in another time zone
- **WHEN** the 01:30 New York sync of December 1 runs on a host in America/Denver, where it is 23:30 on November 30, and finds a delisting
- **THEN** the listing ends on December 1

#### Scenario: A renamed ticker gets its history
- **WHEN** a security with daily coverage from 2015 to yesterday is renamed from `FB` to `META`
- **THEN** the security has no recorded coverage after the sync, and the next backfill fetches `META` from its start

### Requirement: A truncated vendor response changes nothing
Before changing the universe, the sync SHALL check each vendor's list. If either list is empty, or smaller than the configured fraction (default 0.9) of the current universe, the sync SHALL make no universe change in that run and SHALL record the reason. Otherwise it SHALL apply every change, regardless of how many securities are delisted or deactivated.

#### Scenario: Truncated Massive list
- **WHEN** the universe has 12,000 securities and Massive returns 3,000 tickers
- **THEN** no security is added, delisted, deactivated or reactivated, and the run records that Massive's list was too small

#### Scenario: A large genuine backlog
- **WHEN** both vendor lists are complete and 351 securities are gone from both
- **THEN** all 351 are delisted

### Requirement: Vendor quirks do not fail the sync
An asset with an exchange code the sync does not know SHALL still be read. A security with no exchange from Massive SHALL take its exchange from Alpaca.

#### Scenario: A new exchange
- **WHEN** Alpaca returns assets on `TXSE`
- **THEN** the sync completes, and universe securities listed only on TXSE are added with that exchange

### Requirement: Daily schedule on the master
The sync SHALL run only on a master with sync enabled. It SHALL run daily at a configured time (America/New_York, default 01:30), and at startup when the last successful run is more than 24 hours old. Each run SHALL record when it started and finished, the vendor list sizes, the count of each kind of change, whether its universe phase succeeded, and any error. A successful run is one whose universe phase succeeded. Every vendor request and the run itself SHALL have a time limit; a run that reaches its limit SHALL end, record that, and let the next run start. A recorded error SHALL NOT contain a vendor API key. A failure in classification or index membership SHALL NOT undo the universe changes of the same run.

#### Scenario: Missed run
- **WHEN** the master starts and the last successful sync finished 30 hours ago
- **THEN** a sync starts without waiting for the scheduled time

#### Scenario: A vendor that never answers
- **WHEN** a vendor accepts a connection during a sync and never responds
- **THEN** the request fails after its time limit, and the sync goes on as for any failed request

#### Scenario: Replica
- **WHEN** a replica (an instance with `replication.master_host`) reaches the sync time
- **THEN** no sync runs

### Requirement: Dry run
`marketstore tool refdata sync --dry-run` SHALL compute the same plan as a real run and print every count and the affected tickers. It SHALL write nothing to the database. When the database's schema is older than the binary's, it SHALL stop with an error naming both versions and SHALL NOT migrate.

#### Scenario: Review before the first run
- **WHEN** the dry run is run against taichi's database
- **THEN** it prints the additions, delistings, deactivations, reactivations, renames and reuses, and the database is unchanged

### Requirement: The master ingests the new universe without a restart
After a sync changes the universe, the master's ingest SHALL update the symbol set that its backfills and its next connection use. A change made after the ingest read the universe and before it started to follow changes SHALL NOT be lost. If a connection is live, it SHALL also subscribe to added tickers and unsubscribe from removed ones on that connection, and schedule a history backfill for added tickers. A removed ticker's stored data SHALL be kept.

#### Scenario: New listing overnight
- **WHEN** the 01:30 sync adds a ticker while the connection is down for the night
- **THEN** the 03:00 overnight backfill covers it, and the 03:58 connection streams it, without a restart

#### Scenario: A change while the ingest starts
- **WHEN** a sync adds a ticker after the ingest read the universe at startup, and before the ingest follows universe changes
- **THEN** the ingest adds that ticker when it starts to follow, without a restart

#### Scenario: New listing during extended hours
- **WHEN** a sync adds a ticker while the connection is live
- **THEN** the ticker is subscribed on that connection without a reconnect, and its history is backfilled
