-- Bootstrap of the market schema: roles, the schema, and ownership of the
-- reference tables that marketstore adopts. Run it once per database, as a
-- Postgres superuser, before marketstore first migrates:
--
--   sudo -u postgres psql -d fa_techan -v ON_ERROR_STOP=1 -f refdata/bootstrap.sql
--
-- It is idempotent. It sets no passwords: set them afterwards with \password
-- marketstore and \password market_reader. Grants are not here; the first
-- migration (00001_adopt) makes them.

-- Roles are cluster-wide. A concurrent run can create one between the check
-- and the CREATE, hence the exception handler.
DO $$
DECLARE
    r text;
BEGIN
    FOREACH r IN ARRAY ARRAY['marketstore', 'market_reader'] LOOP
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = r) THEN
            BEGIN
                EXECUTE format('CREATE ROLE %I LOGIN', r);
            EXCEPTION WHEN duplicate_object OR unique_violation THEN
                NULL;
            END;
        END IF;
        -- Also for a role that existed without it. Only then: an ALTER of
        -- the shared role row collides with a concurrent bootstrap of another
        -- database ("tuple concurrently updated").
        IF NOT (SELECT rolcanlogin FROM pg_roles WHERE rolname = r) THEN
            EXECUTE format('ALTER ROLE %I LOGIN', r);
        END IF;
    END LOOP;
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO marketstore, market_reader', current_database());
END
$$;

CREATE SCHEMA IF NOT EXISTS market AUTHORIZATION marketstore;
ALTER SCHEMA market OWNER TO marketstore;

-- The reference tables still in public (design D4, the inventory's
-- marketstore rows) become marketstore's, so that 00001_adopt can move them.
-- ALTER TABLE ... OWNER TO also transfers the sequences their columns own.
DO $$
DECLARE
    t text;
BEGIN
    FOREACH t IN ARRAY ARRAY[
        'asset', 'equity', 'etf', 'adr', 'bond',
        'asset_data_vendor', 'asset_broker', 'equity_index',
        'exchange', 'market', 'country', 'currency', 'sector', 'industry',
        'data_vendor', 'index', 'index_data_vendor', 'broker'
    ] LOOP
        IF to_regclass(format('public.%I', t)) IS NOT NULL THEN
            EXECUTE format('ALTER TABLE public.%I OWNER TO marketstore', t);
        END IF;
    END LOOP;
END
$$;

-- 00001_adopt checks the fin revision of the tables it adopts.
DO $$
BEGIN
    IF to_regclass('public.alembic_version') IS NOT NULL THEN
        GRANT SELECT ON public.alembic_version TO marketstore;
    END IF;
END
$$;
