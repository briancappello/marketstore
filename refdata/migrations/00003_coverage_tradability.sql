-- Vendor coverage and broker tradability keyed by security (design D4).
-- Contents are unchanged.

-- +goose Up

ALTER TABLE market.asset_data_vendor RENAME TO security_vendor_coverage;
ALTER TABLE market.security_vendor_coverage RENAME COLUMN asset_id TO security_id;
ALTER TABLE market.security_vendor_coverage RENAME CONSTRAINT pk_asset_data_vendor TO pk_security_vendor_coverage;
ALTER TABLE market.security_vendor_coverage
    RENAME CONSTRAINT fk_asset_data_vendor_asset_id_asset TO fk_security_vendor_coverage_security_id_security;
ALTER TABLE market.security_vendor_coverage
    RENAME CONSTRAINT fk_asset_data_vendor_data_vendor_id_data_vendor TO fk_security_vendor_coverage_data_vendor_id_data_vendor;

ALTER TABLE market.asset_broker RENAME TO broker_tradability;
ALTER TABLE market.broker_tradability RENAME COLUMN asset_id TO security_id;
ALTER TABLE market.broker_tradability RENAME CONSTRAINT pk_asset_broker TO pk_broker_tradability;
ALTER TABLE market.broker_tradability
    RENAME CONSTRAINT fk_asset_broker_asset_id_asset TO fk_broker_tradability_security_id_security;
ALTER TABLE market.broker_tradability
    RENAME CONSTRAINT fk_asset_broker_broker_id_broker TO fk_broker_tradability_broker_id_broker;
