-- The 18 reference tables of fin's last alembic revision (a3c5e7f9b1d2),
-- in schema market: what 00001_adopt creates on a database that has none of
-- them in public. Generated from taichi's schema with
--   pg_dump -s --no-owner --no-privileges -t public.<table> ...
-- with public. replaced by market. That schema was verified identical to the
-- one fin's alembic history creates (openspec notes, task 1.3).
-- Never edit: later migrations change these tables.

CREATE TABLE market.adr (
    id bigint NOT NULL,
    sector_id bigint,
    industry_id bigint
);

CREATE TABLE market.asset (
    id bigint NOT NULL,
    type character varying NOT NULL,
    ticker character varying NOT NULL,
    name character varying NOT NULL,
    description text,
    is_active boolean NOT NULL,
    listed date,
    delisted date,
    market_id bigint NOT NULL
);

CREATE TABLE market.asset_broker (
    asset_id bigint NOT NULL,
    broker_id bigint NOT NULL,
    ticker character varying,
    is_tradable boolean NOT NULL,
    last_seen timestamp with time zone NOT NULL
);

CREATE TABLE market.asset_data_vendor (
    asset_id bigint NOT NULL,
    data_vendor_id bigint NOT NULL,
    ticker character varying,
    minutely_newest timestamp with time zone,
    daily_newest timestamp with time zone,
    minutely_oldest timestamp with time zone,
    daily_oldest timestamp with time zone
);

CREATE SEQUENCE market.asset_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE market.asset_id_seq OWNED BY market.asset.id;

CREATE TABLE market.bond (
    id bigint NOT NULL
);

CREATE TABLE market.broker (
    id bigint NOT NULL,
    key character varying(16) NOT NULL,
    name character varying(64) NOT NULL,
    priority bigint NOT NULL
);

CREATE SEQUENCE market.broker_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE market.broker_id_seq OWNED BY market.broker.id;

CREATE TABLE market.country (
    id bigint NOT NULL,
    iso_code character varying(2) NOT NULL,
    iso_code3 character varying(3) NOT NULL,
    iso_name character varying(64) NOT NULL,
    name character varying(64),
    native_name character varying(64),
    currency_id bigint NOT NULL
);

CREATE SEQUENCE market.country_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE market.country_id_seq OWNED BY market.country.id;

CREATE TABLE market.currency (
    id bigint NOT NULL,
    iso_code character varying(3) NOT NULL,
    iso_name character varying(32) NOT NULL,
    name character varying(32),
    plural character varying(32),
    symbol character varying(8)
);

CREATE SEQUENCE market.currency_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE market.currency_id_seq OWNED BY market.currency.id;

CREATE TABLE market.data_vendor (
    id bigint NOT NULL,
    key character varying(16) NOT NULL,
    name character varying(64) NOT NULL,
    priority bigint NOT NULL
);

CREATE SEQUENCE market.data_vendor_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE market.data_vendor_id_seq OWNED BY market.data_vendor.id;

CREATE TABLE market.equity (
    id bigint NOT NULL,
    sector_id bigint,
    industry_id bigint,
    classification_source character varying(16),
    classified_at timestamp with time zone,
    sic_code character varying(4)
);

CREATE TABLE market.equity_index (
    equity_id bigint NOT NULL,
    index_id bigint NOT NULL
);

CREATE TABLE market.etf (
    id bigint NOT NULL
);

CREATE TABLE market.exchange (
    id bigint NOT NULL,
    abbrev character varying(16) NOT NULL,
    mic character varying(8),
    name character varying(64) NOT NULL
);

CREATE SEQUENCE market.exchange_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE market.exchange_id_seq OWNED BY market.exchange.id;

CREATE TABLE market.index (
    id bigint NOT NULL,
    ticker character varying(16) NOT NULL,
    name character varying(64) NOT NULL
);

CREATE TABLE market.index_data_vendor (
    index_id bigint NOT NULL,
    data_vendor_id bigint NOT NULL,
    ticker character varying(16)
);

CREATE SEQUENCE market.index_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE market.index_id_seq OWNED BY market.index.id;

CREATE TABLE market.industry (
    id bigint NOT NULL,
    name character varying(64) NOT NULL,
    sector_id bigint
);

CREATE SEQUENCE market.industry_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE market.industry_id_seq OWNED BY market.industry.id;

CREATE TABLE market.market (
    id bigint NOT NULL,
    abbrev character varying(16) NOT NULL,
    name character varying(64) NOT NULL,
    country_id bigint NOT NULL,
    exchange_id bigint NOT NULL
);

CREATE SEQUENCE market.market_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE market.market_id_seq OWNED BY market.market.id;

CREATE TABLE market.sector (
    id bigint NOT NULL,
    name character varying(32) NOT NULL
);

CREATE SEQUENCE market.sector_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

ALTER SEQUENCE market.sector_id_seq OWNED BY market.sector.id;

ALTER TABLE ONLY market.asset ALTER COLUMN id SET DEFAULT nextval('market.asset_id_seq'::regclass);

ALTER TABLE ONLY market.broker ALTER COLUMN id SET DEFAULT nextval('market.broker_id_seq'::regclass);

ALTER TABLE ONLY market.country ALTER COLUMN id SET DEFAULT nextval('market.country_id_seq'::regclass);

ALTER TABLE ONLY market.currency ALTER COLUMN id SET DEFAULT nextval('market.currency_id_seq'::regclass);

ALTER TABLE ONLY market.data_vendor ALTER COLUMN id SET DEFAULT nextval('market.data_vendor_id_seq'::regclass);

ALTER TABLE ONLY market.exchange ALTER COLUMN id SET DEFAULT nextval('market.exchange_id_seq'::regclass);

ALTER TABLE ONLY market.index ALTER COLUMN id SET DEFAULT nextval('market.index_id_seq'::regclass);

ALTER TABLE ONLY market.industry ALTER COLUMN id SET DEFAULT nextval('market.industry_id_seq'::regclass);

ALTER TABLE ONLY market.market ALTER COLUMN id SET DEFAULT nextval('market.market_id_seq'::regclass);

ALTER TABLE ONLY market.sector ALTER COLUMN id SET DEFAULT nextval('market.sector_id_seq'::regclass);

ALTER TABLE ONLY market.adr
    ADD CONSTRAINT pk_adr PRIMARY KEY (id);

ALTER TABLE ONLY market.asset
    ADD CONSTRAINT pk_asset PRIMARY KEY (id);

ALTER TABLE ONLY market.asset_broker
    ADD CONSTRAINT pk_asset_broker PRIMARY KEY (asset_id, broker_id);

ALTER TABLE ONLY market.asset_data_vendor
    ADD CONSTRAINT pk_asset_data_vendor PRIMARY KEY (asset_id, data_vendor_id);

ALTER TABLE ONLY market.bond
    ADD CONSTRAINT pk_bond PRIMARY KEY (id);

ALTER TABLE ONLY market.broker
    ADD CONSTRAINT pk_broker PRIMARY KEY (id);

ALTER TABLE ONLY market.country
    ADD CONSTRAINT pk_country PRIMARY KEY (id);

ALTER TABLE ONLY market.currency
    ADD CONSTRAINT pk_currency PRIMARY KEY (id);

ALTER TABLE ONLY market.data_vendor
    ADD CONSTRAINT pk_data_vendor PRIMARY KEY (id);

ALTER TABLE ONLY market.equity
    ADD CONSTRAINT pk_equity PRIMARY KEY (id);

ALTER TABLE ONLY market.equity_index
    ADD CONSTRAINT pk_equity_index PRIMARY KEY (equity_id, index_id);

ALTER TABLE ONLY market.etf
    ADD CONSTRAINT pk_etf PRIMARY KEY (id);

ALTER TABLE ONLY market.exchange
    ADD CONSTRAINT pk_exchange PRIMARY KEY (id);

ALTER TABLE ONLY market.index
    ADD CONSTRAINT pk_index PRIMARY KEY (id);

ALTER TABLE ONLY market.index_data_vendor
    ADD CONSTRAINT pk_index_data_vendor PRIMARY KEY (index_id, data_vendor_id);

ALTER TABLE ONLY market.industry
    ADD CONSTRAINT pk_industry PRIMARY KEY (id);

ALTER TABLE ONLY market.market
    ADD CONSTRAINT pk_market PRIMARY KEY (id);

ALTER TABLE ONLY market.sector
    ADD CONSTRAINT pk_sector PRIMARY KEY (id);

ALTER TABLE ONLY market.country
    ADD CONSTRAINT uq_country_native_name UNIQUE (native_name);

ALTER TABLE ONLY market.currency
    ADD CONSTRAINT uq_currency_plural UNIQUE (plural);

ALTER TABLE ONLY market.exchange
    ADD CONSTRAINT uq_exchange_abbrev UNIQUE (abbrev);

ALTER TABLE ONLY market.exchange
    ADD CONSTRAINT uq_exchange_mic UNIQUE (mic);

ALTER TABLE ONLY market.exchange
    ADD CONSTRAINT uq_exchange_name UNIQUE (name);

CREATE INDEX ix_asset_name ON market.asset USING btree (name);

CREATE UNIQUE INDEX ix_asset_ticker ON market.asset USING btree (ticker);

CREATE UNIQUE INDEX ix_broker_key ON market.broker USING btree (key);

CREATE UNIQUE INDEX ix_broker_name ON market.broker USING btree (name);

CREATE UNIQUE INDEX ix_country_iso_code ON market.country USING btree (iso_code);

CREATE UNIQUE INDEX ix_country_iso_code3 ON market.country USING btree (iso_code3);

CREATE UNIQUE INDEX ix_country_iso_name ON market.country USING btree (iso_name);

CREATE UNIQUE INDEX ix_country_name ON market.country USING btree (name);

CREATE UNIQUE INDEX ix_currency_iso_code ON market.currency USING btree (iso_code);

CREATE UNIQUE INDEX ix_currency_iso_name ON market.currency USING btree (iso_name);

CREATE UNIQUE INDEX ix_currency_name ON market.currency USING btree (name);

CREATE UNIQUE INDEX ix_data_vendor_key ON market.data_vendor USING btree (key);

CREATE UNIQUE INDEX ix_data_vendor_name ON market.data_vendor USING btree (name);

CREATE UNIQUE INDEX ix_index_name ON market.index USING btree (name);

CREATE UNIQUE INDEX ix_index_ticker ON market.index USING btree (ticker);

CREATE UNIQUE INDEX ix_industry_name ON market.industry USING btree (name);

CREATE UNIQUE INDEX ix_sector_name ON market.sector USING btree (name);

ALTER TABLE ONLY market.adr
    ADD CONSTRAINT fk_adr_id_asset FOREIGN KEY (id) REFERENCES market.asset(id);

ALTER TABLE ONLY market.adr
    ADD CONSTRAINT fk_adr_industry_id_industry FOREIGN KEY (industry_id) REFERENCES market.industry(id);

ALTER TABLE ONLY market.adr
    ADD CONSTRAINT fk_adr_sector_id_sector FOREIGN KEY (sector_id) REFERENCES market.sector(id);

ALTER TABLE ONLY market.asset_broker
    ADD CONSTRAINT fk_asset_broker_asset_id_asset FOREIGN KEY (asset_id) REFERENCES market.asset(id);

ALTER TABLE ONLY market.asset_broker
    ADD CONSTRAINT fk_asset_broker_broker_id_broker FOREIGN KEY (broker_id) REFERENCES market.broker(id);

ALTER TABLE ONLY market.asset_data_vendor
    ADD CONSTRAINT fk_asset_data_vendor_asset_id_asset FOREIGN KEY (asset_id) REFERENCES market.asset(id);

ALTER TABLE ONLY market.asset_data_vendor
    ADD CONSTRAINT fk_asset_data_vendor_data_vendor_id_data_vendor FOREIGN KEY (data_vendor_id) REFERENCES market.data_vendor(id);

ALTER TABLE ONLY market.asset
    ADD CONSTRAINT fk_asset_market_id_market FOREIGN KEY (market_id) REFERENCES market.market(id);

ALTER TABLE ONLY market.bond
    ADD CONSTRAINT fk_bond_id_asset FOREIGN KEY (id) REFERENCES market.asset(id);

ALTER TABLE ONLY market.country
    ADD CONSTRAINT fk_country_currency_id_currency FOREIGN KEY (currency_id) REFERENCES market.currency(id);

ALTER TABLE ONLY market.equity
    ADD CONSTRAINT fk_equity_id_asset FOREIGN KEY (id) REFERENCES market.asset(id);

ALTER TABLE ONLY market.equity_index
    ADD CONSTRAINT fk_equity_index_equity_id_equity FOREIGN KEY (equity_id) REFERENCES market.equity(id);

ALTER TABLE ONLY market.equity_index
    ADD CONSTRAINT fk_equity_index_index_id_index FOREIGN KEY (index_id) REFERENCES market.index(id);

ALTER TABLE ONLY market.equity
    ADD CONSTRAINT fk_equity_industry_id_industry FOREIGN KEY (industry_id) REFERENCES market.industry(id);

ALTER TABLE ONLY market.equity
    ADD CONSTRAINT fk_equity_sector_id_sector FOREIGN KEY (sector_id) REFERENCES market.sector(id);

ALTER TABLE ONLY market.etf
    ADD CONSTRAINT fk_etf_id_asset FOREIGN KEY (id) REFERENCES market.asset(id);

ALTER TABLE ONLY market.index_data_vendor
    ADD CONSTRAINT fk_index_data_vendor_data_vendor_id_data_vendor FOREIGN KEY (data_vendor_id) REFERENCES market.data_vendor(id);

ALTER TABLE ONLY market.index_data_vendor
    ADD CONSTRAINT fk_index_data_vendor_index_id_index FOREIGN KEY (index_id) REFERENCES market.index(id);

ALTER TABLE ONLY market.industry
    ADD CONSTRAINT fk_industry_sector_id_sector FOREIGN KEY (sector_id) REFERENCES market.sector(id);

ALTER TABLE ONLY market.market
    ADD CONSTRAINT fk_market_country_id_country FOREIGN KEY (country_id) REFERENCES market.country(id);

ALTER TABLE ONLY market.market
    ADD CONSTRAINT fk_market_exchange_id_exchange FOREIGN KEY (exchange_id) REFERENCES market.exchange(id);
