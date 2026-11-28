-- Tables of the Go sync (design D4, D6): the Yahoo answer cache and the
-- audit row of every run.

-- +goose Up

-- The latest Yahoo profile answer per symbol, reused while younger than the
-- sync's cache age (20 h). status is the outcome: found, unclassified,
-- not_found or failed.
CREATE TABLE market.yahoo_profile_cache (
    symbol character varying NOT NULL,
    fetched_at timestamp with time zone NOT NULL,
    status character varying(16) NOT NULL,
    sector character varying(64),
    industry character varying(128),
    CONSTRAINT pk_yahoo_profile_cache PRIMARY KEY (symbol),
    CONSTRAINT ck_yahoo_profile_cache_status CHECK (status IN ('found', 'unclassified', 'not_found', 'failed'))
);

-- One row per sync run; a dry run writes none. counts holds the number of
-- each kind of change (added, delisted, deactivated, reactivated, renamed,
-- reused, identity_unverified, figi_collision, ...), and vendor_sizes the
-- size of each vendor list.
CREATE TABLE market.sync_run (
    id bigint GENERATED ALWAYS AS IDENTITY,
    started_at timestamp with time zone NOT NULL,
    finished_at timestamp with time zone,
    vendor_sizes jsonb NOT NULL DEFAULT '{}',
    counts jsonb NOT NULL DEFAULT '{}',
    error text,
    CONSTRAINT pk_sync_run PRIMARY KEY (id)
);
CREATE INDEX ix_sync_run_started_at ON market.sync_run (started_at);
