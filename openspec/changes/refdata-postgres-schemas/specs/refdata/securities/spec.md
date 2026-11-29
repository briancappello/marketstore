## Purpose

Gives every security a stable identity independent of its ticker, so that ticker reuse, ticker renames and delistings are recorded faithfully and references to a security never silently move to another one.

## ADDED Requirements

### Requirement: Securities have a stable identity
Each security SHALL have a permanent id and SHALL record its composite FIGI and CIK when a vendor provides them. A security's id SHALL never change and SHALL never be reassigned to another security. Ids existing before this change SHALL be preserved.

#### Scenario: Existing ids survive the migration
- **WHEN** taichi's database is migrated
- **THEN** every former `asset.id` identifies the same security, and backfill coverage rows keyed by it are unchanged

### Requirement: Tickers are listings with a validity period
A security's tickers SHALL be recorded as listings, each with a start (null when unknown) and an optional end. At most one security SHALL hold an open listing for a given ticker at any time, and a security SHALL hold at most one open listing. A delisting SHALL end the security's open listing; it SHALL NOT delete the security or its earlier listings. Each security SHALL record the date it was first listed; a rename SHALL NOT change it.

#### Scenario: Delisting keeps history
- **WHEN** a security is delisted
- **THEN** its listing has an end date, and the security and its classification history remain readable

#### Scenario: Two securities cannot hold one ticker
- **WHEN** a write would open a second listing for a ticker that already has an open listing
- **THEN** the database rejects it

#### Scenario: One security cannot hold two open tickers
- **WHEN** a write would open a second listing for a security that already has an open listing
- **THEN** the database rejects it

### Requirement: Identity decides reuse, renames and returns
When the sync sees a ticker, it SHALL identify the security by its effective FIGI: Massive's composite FIGI, or else the composite FIGI that OpenFIGI maps the ticker to. An OpenFIGI lookup that returns several securities, fails or is throttled SHALL give no FIGI for that run, and SHALL NOT fail the sync. When OpenFIGI requests fail several times in a row, the sync SHALL stop asking it for that run.
- A FIGI that matches a security means that security, even if it now trades under a different ticker. That is a rename: the old listing ends and a new one starts for the same security.
- A FIGI that matches no security, for a ticker whose open listing belongs to a security without a FIGI, means that security, and the FIGI SHALL be recorded. The exception is that both CIKs are known and differ; then it is a new security.
- Any other FIGI that matches no security means a new security. If another security holds that ticker's open listing, that listing SHALL end first.

A ticker without a usable FIGI SHALL be decided by CIK. It is a new security when the security holding its open listing has a known CIK that differs from the vendor's CIK for the ticker; that listing SHALL end first. Otherwise it SHALL match the security holding its open listing, whatever FIGI that security has, or else be a new security, and the run SHALL count it as identity-unverified. A FIGI is not usable when neither Massive nor OpenFIGI gives one, or when the same FIGI is effective for more than one ticker in the same run.

A ticker that no security holds open SHALL bring back a delisted security that has no FIGI and whose last listing had that ticker, when that listing ended at most 365 days before, both CIKs are not known to differ, and no other such security shares the ticker. Otherwise such a ticker is a new security.

Delisting and deactivation SHALL be decided per security, after every ticker is identified.

#### Scenario: A recycled ticker
- **WHEN** PSNYW was delisted for security A (FIGI `F1`), and Massive now lists PSNYW with FIGI `F2`
- **THEN** a new security B is created with an open PSNYW listing, and A is unchanged

#### Scenario: A returning security
- **WHEN** PSNYW was delisted for security A (FIGI `BBG017H4W5K7`), and Massive lists PSNYW again with FIGI `BBG017H4W5K7`
- **THEN** A gets a new open PSNYW listing, and no new security is created

#### Scenario: A legacy security returns
- **WHEN** PSNYW was delisted for security A, which has no recorded FIGI or CIK (a row from before the first sync), no security holds PSNYW, and Massive lists PSNYW again
- **THEN** A gets a new open PSNYW listing and Massive's FIGI and CIK, and no new security is created

#### Scenario: A rename
- **WHEN** security A holds an open listing for `FB`, and Massive lists A's FIGI under `META`
- **THEN** A's `FB` listing ends and A gets an open `META` listing, A is not delisted, and A's first-listed date is unchanged

#### Scenario: A legacy ticker taken long after
- **WHEN** security A, which has no recorded FIGI, was delisted from `OLDCO` 19 months ago, and Massive lists `OLDCO` now
- **THEN** a new security gets the open `OLDCO` listing, and A is unchanged

#### Scenario: FIGI from OpenFIGI
- **WHEN** Massive lists `ACGL` with no FIGI, OpenFIGI maps `ACGL` to `BBG000HXNN20`, and the security holding `ACGL`'s open listing has no FIGI
- **THEN** that security's FIGI becomes `BBG000HXNN20`, and no new security is created

#### Scenario: A FIGI missing for a day
- **WHEN** security A (FIGI `F1`, CIK `C1`) holds an open listing for `XYZ`, and Massive lists `XYZ` with no FIGI and CIK `C1`, and OpenFIGI has no answer
- **THEN** `XYZ` stays A's listing, no new security is created, and the run counts one identity-unverified ticker

#### Scenario: A recycled ticker without a FIGI
- **WHEN** security A (CIK `C1`) holds an open listing for `XYZ`, and Massive lists `XYZ` with no FIGI and CIK `C2`, and OpenFIGI has no answer
- **THEN** A's `XYZ` listing ends, and a new security B with CIK `C2` gets an open `XYZ` listing

#### Scenario: OpenFIGI is down
- **WHEN** every OpenFIGI request fails during a sync
- **THEN** the sync stops asking OpenFIGI after a few failed requests and completes, the tickers without a Massive FIGI are decided by CIK, and the run counts them as identity-unverified unless their CIK changed

#### Scenario: A FIGI collision
- **WHEN** `ABC` and `ABCW` have the same effective FIGI in one run
- **THEN** each is decided by CIK, no rename happens, and the run counts both as collisions

### Requirement: The universe
The universe SHALL be the open-listed tickers of securities marked in the universe. marketstore SHALL ingest exactly the universe, and the universe SHALL be readable by every role with access to `market`.

#### Scenario: A deactivated security is not ingested
- **WHEN** a security is marked out of the universe but its listing is open
- **THEN** it is not in the universe and marketstore does not subscribe to it
