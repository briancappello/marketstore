-- The reference rows the sync and the coverage store need to exist: the
-- United States and its currency (every market the sync creates is there),
-- the Alpaca broker (tradability) and the Massive data vendor (coverage).
-- fin created them by hand; without them a fresh database could not sync.
-- An adopted database already has them, and keeps its own.

-- +goose Up

INSERT INTO market.currency (iso_code, iso_name, name, symbol)
    SELECT 'USD', 'United States dollar', 'dollar', '$'
    WHERE NOT EXISTS (SELECT 1 FROM market.currency WHERE iso_code = 'USD');

INSERT INTO market.country (iso_code, iso_code3, iso_name, name, currency_id)
    SELECT 'US', 'USA', 'United States of America', 'United States', c.id
    FROM market.currency c
    WHERE c.iso_code = 'USD'
      AND NOT EXISTS (SELECT 1 FROM market.country WHERE iso_code = 'US');

INSERT INTO market.broker (key, name, priority)
    SELECT 'alpaca', 'Alpaca Markets', 1
    WHERE NOT EXISTS (SELECT 1 FROM market.broker WHERE key = 'alpaca');

INSERT INTO market.data_vendor (key, name, priority)
    SELECT 'massive', 'Massive', 1
    WHERE NOT EXISTS (SELECT 1 FROM market.data_vendor WHERE key = 'massive');
