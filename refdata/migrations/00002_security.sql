-- The security model (design D4): asset and its four subtype tables become
-- one market.security; tickers become listings with a validity period;
-- classification gets its own table; equity_index becomes index_membership
-- with periods. Ids are preserved throughout.

-- +goose Up

-- security: the renamed asset.
ALTER TABLE market.asset RENAME TO security;
ALTER SEQUENCE market.asset_id_seq RENAME TO security_id_seq;
ALTER TABLE market.security RENAME CONSTRAINT pk_asset TO pk_security;
ALTER TABLE market.security RENAME CONSTRAINT fk_asset_market_id_market TO fk_security_market_id_market;
ALTER INDEX market.ix_asset_name RENAME TO ix_security_name;

ALTER TABLE market.security ADD COLUMN kind character varying(8);
UPDATE market.security SET kind = lower(type);
ALTER TABLE market.security
    ALTER COLUMN kind SET NOT NULL,
    ADD CONSTRAINT ck_security_kind CHECK (kind IN ('equity', 'etf', 'adr', 'bond')),
    DROP COLUMN type;

-- first_listed is the backfill start (SymbolInfo.ListingDate); a rename does
-- not change it. in_universe = false is the reversible "deactivated" state.
ALTER TABLE market.security RENAME COLUMN listed TO first_listed;
ALTER TABLE market.security RENAME COLUMN is_active TO in_universe;
ALTER TABLE market.security
    ADD COLUMN composite_figi character varying(12),
    ADD COLUMN share_class_figi character varying(12),
    ADD COLUMN cik character varying(10),
    ADD COLUMN universe_changed_at timestamp with time zone;
-- A composite FIGI identifies one security (design D5).
CREATE UNIQUE INDEX ux_security_composite_figi ON market.security (composite_figi)
    WHERE composite_figi IS NOT NULL;

-- security_listing: a ticker held over [valid_from, valid_to). valid_from is
-- null when unknown; valid_to is null while the listing is open.
CREATE TABLE market.security_listing (
    id bigint GENERATED ALWAYS AS IDENTITY,
    security_id bigint NOT NULL,
    ticker character varying NOT NULL,
    valid_from date,
    valid_to date,
    CONSTRAINT pk_security_listing PRIMARY KEY (id),
    CONSTRAINT fk_security_listing_security_id_security FOREIGN KEY (security_id) REFERENCES market.security (id),
    CONSTRAINT ck_security_listing_period CHECK (valid_to IS NULL OR valid_from IS NULL OR valid_from <= valid_to)
);
-- At most one security holds a ticker, and a security holds at most one
-- ticker, at a time.
CREATE UNIQUE INDEX ux_security_listing_open_ticker ON market.security_listing (ticker)
    WHERE valid_to IS NULL;
CREATE UNIQUE INDEX ux_security_listing_open_security ON market.security_listing (security_id)
    WHERE valid_to IS NULL;
CREATE INDEX ix_security_listing_ticker ON market.security_listing (ticker);

INSERT INTO market.security_listing (security_id, ticker, valid_from, valid_to)
    SELECT id, ticker, first_listed, delisted FROM market.security ORDER BY id;

ALTER TABLE market.security DROP COLUMN ticker, DROP COLUMN delisted;

-- classification: one row per classified security. source is null for a
-- security that is unclassified but has a SIC code. fin wrote 'sic' and
-- 'nasdaq-industry' for the inferred sources.
CREATE TABLE market.classification (
    security_id bigint NOT NULL,
    sector_id bigint,
    industry_id bigint,
    source character varying(16),
    sic_code character varying(4),
    classified_at timestamp with time zone,
    CONSTRAINT pk_classification PRIMARY KEY (security_id),
    CONSTRAINT fk_classification_security_id_security FOREIGN KEY (security_id) REFERENCES market.security (id),
    CONSTRAINT fk_classification_sector_id_sector FOREIGN KEY (sector_id) REFERENCES market.sector (id),
    CONSTRAINT fk_classification_industry_id_industry FOREIGN KEY (industry_id) REFERENCES market.industry (id),
    CONSTRAINT ck_classification_source CHECK (source IN ('yahoo', 'inferred_sic', 'inferred_nasdaq'))
);
CREATE INDEX ix_classification_sector_id ON market.classification (sector_id);
CREATE INDEX ix_classification_industry_id ON market.classification (industry_id);

INSERT INTO market.classification (security_id, sector_id, industry_id, source, sic_code, classified_at)
    SELECT id, sector_id, industry_id,
           CASE classification_source
               WHEN 'sic' THEN 'inferred_sic'
               WHEN 'nasdaq-industry' THEN 'inferred_nasdaq'
               ELSE classification_source
           END,
           sic_code, classified_at
    FROM market.equity
    WHERE sector_id IS NOT NULL OR industry_id IS NOT NULL
       OR classification_source IS NOT NULL OR sic_code IS NOT NULL;
INSERT INTO market.classification (security_id, sector_id, industry_id)
    SELECT id, sector_id, industry_id FROM market.adr
    WHERE sector_id IS NOT NULL OR industry_id IS NOT NULL;

-- index_membership: the former equity_index, with periods. Earlier history is
-- unknown, so adopted memberships start on the migration date.
ALTER TABLE market.equity_index RENAME TO index_membership;
ALTER TABLE market.index_membership RENAME COLUMN equity_id TO security_id;
ALTER TABLE market.index_membership DROP CONSTRAINT fk_equity_index_equity_id_equity;
ALTER TABLE market.index_membership RENAME CONSTRAINT fk_equity_index_index_id_index TO fk_index_membership_index_id_index;
ALTER TABLE market.index_membership DROP CONSTRAINT pk_equity_index;
ALTER TABLE market.index_membership
    ADD COLUMN valid_from date NOT NULL DEFAULT current_date,
    ADD COLUMN valid_to date,
    ADD CONSTRAINT fk_index_membership_security_id_security FOREIGN KEY (security_id) REFERENCES market.security (id),
    ADD CONSTRAINT pk_index_membership PRIMARY KEY (index_id, security_id, valid_from),
    ADD CONSTRAINT ck_index_membership_period CHECK (valid_to IS NULL OR valid_from <= valid_to);
ALTER TABLE market.index_membership ALTER COLUMN valid_from DROP DEFAULT;
CREATE UNIQUE INDEX ux_index_membership_open ON market.index_membership (index_id, security_id)
    WHERE valid_to IS NULL;

-- The subtype tables are folded in.
DROP TABLE market.equity, market.etf, market.adr, market.bond;

-- The universe (design D4): what the master ingests. Every reader of the
-- universe reads this view, so the definition lives in one place.
CREATE VIEW market.universe AS
    SELECT s.id AS security_id, l.ticker, s.first_listed, s.kind
    FROM market.security s
    JOIN market.security_listing l ON l.security_id = s.id AND l.valid_to IS NULL
    WHERE s.in_universe;
