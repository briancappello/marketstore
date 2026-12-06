package refdata

import (
	"context"
	"database/sql"
	_ "embed" // for freshSchema
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/pressly/goose/v3"
)

// freshSchema creates the reference tables in market on a database that has
// none of them (design D3).
//
//go:embed adopt/fresh.sql
var freshSchema string

// adoptedTables are the reference tables that 00001_adopt takes over from
// public: design D4's inventory, marketstore's rows. bootstrap.sql hands the
// same list to the owner role.
var adoptedTables = []string{
	"asset", "equity", "etf", "adr", "bond",
	"asset_data_vendor", "asset_broker", "equity_index",
	"exchange", "market", "country", "currency", "sector", "industry",
	"data_vendor", "index", "index_data_vendor", "broker",
}

// adoptGrants give the Python role and the reader role read access, now and
// for tables later migrations create. REFERENCES lets fin's tables hold
// foreign keys into market. Default privileges apply to tables the current
// role creates, which Migrate checks is the schema's owner.
var adoptGrants = fmt.Sprintf(`
GRANT USAGE ON SCHEMA %[1]s TO %[3]s;
GRANT SELECT ON ALL TABLES IN SCHEMA %[1]s TO %[3]s;
ALTER DEFAULT PRIVILEGES IN SCHEMA %[1]s GRANT SELECT ON TABLES TO %[3]s;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '%[2]s') THEN
        EXECUTE 'GRANT USAGE ON SCHEMA %[1]s TO %[2]s';
        EXECUTE 'GRANT SELECT, REFERENCES ON ALL TABLES IN SCHEMA %[1]s TO %[2]s';
        EXECUTE 'ALTER DEFAULT PRIVILEGES IN SCHEMA %[1]s GRANT SELECT, REFERENCES ON TABLES TO %[2]s';
    END IF;
END
$$;
`, Schema, AppRole, ReaderRole)

// finRevision is fin's last alembic revision before this change. fresh.sql
// and the later migrations assume the adopted tables have its shape.
const finRevision = "a3c5e7f9b1d2"

// checkFinRevision refuses to adopt tables of any other fin revision: a later
// migration would fail halfway (goose commits each migration on its own),
// leaving the reference tables moved but not reshaped.
func checkFinRevision(ctx context.Context, tx *sql.Tx) error {
	var revisions []string
	var hasTable bool
	if err := tx.QueryRowContext(ctx, "SELECT to_regclass('public.alembic_version') IS NOT NULL").Scan(&hasTable); err != nil {
		return fmt.Errorf("look up public.alembic_version: %w", err)
	}
	if hasTable {
		rows, err := tx.QueryContext(ctx, "SELECT version_num FROM public.alembic_version ORDER BY 1")
		if err != nil {
			return fmt.Errorf("read public.alembic_version: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var v string
			if err := rows.Scan(&v); err != nil {
				return fmt.Errorf("read public.alembic_version: %w", err)
			}
			if v == finRevision {
				return nil
			}
			revisions = append(revisions, v)
		}
		if err := rows.Err(); err != nil {
			return fmt.Errorf("read public.alembic_version: %w", err)
		}
	}
	return fmt.Errorf("the reference tables in public are not at fin revision %s (public.alembic_version: %v): "+
		"upgrade them with fin 26829a2 (cd fa-techan && uv run db upgrade heads) as their owner, "+
		"before refdata/bootstrap.sql hands them to %s; then bootstrap and migrate again",
		finRevision, revisions, OwnerRole)
}

// adoptMigration is version 1, 00001_adopt. It is a Go migration because it
// branches: an existing database's tables move, a fresh one's are created.
func adoptMigration() *goose.Migration {
	m := goose.NewGoMigration(1, &goose.GoFunc{RunTx: adopt}, nil)
	m.Source = "00001_adopt.go"
	return m
}

// adopt moves every reference table from public into market, or creates them
// all when none exists. Ids, rows, sequences, indexes and constraints move
// with the tables. A database with only some of them is refused: that is no
// state any fin revision produces.
func adopt(ctx context.Context, tx *sql.Tx) error {
	var present, missing []string
	for _, t := range adoptedTables {
		var exists bool
		q := "SELECT to_regclass($1) IS NOT NULL"
		if err := tx.QueryRowContext(ctx, q, pgx.Identifier{"public", t}.Sanitize()).Scan(&exists); err != nil {
			return fmt.Errorf("look up public.%s: %w", t, err)
		}
		if exists {
			present = append(present, t)
		} else {
			missing = append(missing, t)
		}
	}

	switch {
	case len(missing) == 0:
		if err := checkFinRevision(ctx, tx); err != nil {
			return err
		}
		for _, t := range adoptedTables {
			stmt := fmt.Sprintf("ALTER TABLE %s SET SCHEMA %s",
				pgx.Identifier{"public", t}.Sanitize(), pgx.Identifier{Schema}.Sanitize())
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return fmt.Errorf("adopt public.%s (has refdata/bootstrap.sql run?): %w", t, err)
			}
		}
	case len(present) == 0:
		if _, err := tx.ExecContext(ctx, freshSchema); err != nil {
			return fmt.Errorf("create the reference tables: %w", err)
		}
	default:
		return fmt.Errorf("public has only some of the reference tables: present %s; missing %s",
			strings.Join(present, ", "), strings.Join(missing, ", "))
	}

	if _, err := tx.ExecContext(ctx, adoptGrants); err != nil {
		return fmt.Errorf("grant read access to %s and %s: %w", AppRole, ReaderRole, err)
	}
	return nil
}
