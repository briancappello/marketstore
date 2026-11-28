package refdata_test

import (
	"context"
	"database/sql"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alpacahq/marketstore/v4/refdata"
	"github.com/alpacahq/marketstore/v4/refdata/refdatatest"
)

// roles makes sure the roles the migrations grant to exist on the cluster.
func roles(t *testing.T, db *sql.DB) {
	t.Helper()
	for _, r := range []string{refdata.OwnerRole, refdata.ReaderRole, refdata.AppRole} {
		refdatatest.EnsureRole(t, db, r)
	}
}

// legacySchema creates all the reference tables in public as fa_techan, as
// fin's alembic history does, with a few rows.
func legacySchema(t *testing.T, db *sql.DB) {
	t.Helper()
	roles(t, db)
	fresh, err := os.ReadFile("adopt/fresh.sql")
	require.NoError(t, err)
	_, err = db.Exec("GRANT CREATE ON SCHEMA public TO fa_techan; SET ROLE fa_techan;\n" +
		inPublic(string(fresh)) + "\nRESET ROLE;")
	require.NoError(t, err)
	_, err = db.Exec(`
		INSERT INTO public.currency (id, iso_code, iso_name, name, symbol)
			SELECT 7, 'USD', 'United States dollar', 'dollar', '$';
		INSERT INTO public.sector (name) VALUES ('Technology'), ('Energy');`)
	require.NoError(t, err)
	finAtRevision(t, db, "a3c5e7f9b1d2")
}

// finAtRevision records the alembic revisions fin and fa-techan left in
// public.alembic_version.
func finAtRevision(t *testing.T, db *sql.DB, finRev string) {
	t.Helper()
	_, err := db.Exec(`SET ROLE fa_techan;
		CREATE TABLE public.alembic_version (version_num varchar(32) PRIMARY KEY);
		INSERT INTO public.alembic_version VALUES ('bd1e56f14382'), ('` + finRev + `');
		RESET ROLE;`)
	require.NoError(t, err)
}

// inPublic rewrites fresh.sql's schema qualifiers from market to public. Only
// the qualifier: "market.market.id" names the market table's id column.
var inPublic = strings.NewReplacer(" market.", " public.", "(market.", "(public.", "'market.", "'public.").Replace

func bootstrapAndMigrate(t *testing.T, dsn string) error {
	t.Helper()
	db := refdatatest.Open(t, dsn)
	_, err := db.Exec(refdata.BootstrapSQL)
	require.NoError(t, err)
	_, err = refdata.Migrate(context.Background(), refdatatest.Open(t, refdatatest.AsRole(t, dsn, refdata.OwnerRole)))
	return err
}

// fingerprint describes every table, column, constraint, index and sequence
// in schema market, sorted, so two schemas can be compared.
func fingerprint(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.Query(`
		SELECT 'table ' || c.relname || ' owner=' || pg_get_userbyid(c.relowner)
		FROM pg_class c WHERE c.relnamespace = 'market'::regnamespace AND c.relkind = 'r'
		UNION ALL
		SELECT 'sequence ' || c.relname || ' owner=' || pg_get_userbyid(c.relowner)
		FROM pg_class c WHERE c.relnamespace = 'market'::regnamespace AND c.relkind = 'S'
		UNION ALL
		SELECT 'column ' || table_name || '.' || column_name || ' ' || data_type || ' null=' || is_nullable
			|| ' default=' || coalesce(column_default, '')
		FROM information_schema.columns WHERE table_schema = 'market'
		UNION ALL
		SELECT 'constraint ' || conrelid::regclass || ' ' || conname || ' ' || pg_get_constraintdef(oid)
		FROM pg_constraint WHERE connamespace = 'market'::regnamespace
		UNION ALL
		SELECT 'index ' || pg_get_indexdef(indexrelid)
		FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE c.relnamespace = 'market'::regnamespace
		UNION ALL
		SELECT 'acl ' || c.relname || ' ' || coalesce(array_to_string(c.relacl, ','), '')
		FROM pg_class c WHERE c.relnamespace = 'market'::regnamespace AND c.relkind = 'r'
		ORDER BY 1`)
	require.NoError(t, err)
	defer rows.Close()
	var out []string
	for rows.Next() {
		var s string
		require.NoError(t, rows.Scan(&s))
		out = append(out, s)
	}
	require.NoError(t, rows.Err())
	return out
}

func TestAdoptCreatesTheReferenceTablesOnAFreshDatabase(t *testing.T) {
	dsn := refdatatest.NewDatabase(t)
	db := refdatatest.Open(t, dsn)
	roles(t, db)
	require.NoError(t, bootstrapAndMigrate(t, dsn))

	var n int
	require.NoError(t, db.QueryRow(
		"SELECT count(*) FROM pg_tables WHERE schemaname = 'market' AND tablename <> 'goose_db_version'").Scan(&n))
	assert.Equal(t, 18, n)
}

func TestAdoptMovesTheTablesWithTheirRowsAndIds(t *testing.T) {
	dsn := refdatatest.NewDatabase(t)
	db := refdatatest.Open(t, dsn)
	legacySchema(t, db)
	require.NoError(t, bootstrapAndMigrate(t, dsn))

	var publicLeft int
	require.NoError(t, db.QueryRow(
		"SELECT count(*) FROM pg_tables WHERE schemaname = 'public' AND tablename <> 'alembic_version'").Scan(&publicLeft))
	assert.Zero(t, publicLeft, "every reference table left public (fin's baseline drops alembic_version)")

	var code string
	require.NoError(t, db.QueryRow("SELECT iso_code FROM market.currency WHERE id = 7").Scan(&code))
	assert.Equal(t, "USD", code)
	// The sequence moved with its table and continues where it was.
	var next int
	require.NoError(t, db.QueryRow(
		"INSERT INTO market.sector (name) VALUES ('Utilities') RETURNING id").Scan(&next))
	assert.Equal(t, 3, next)
}

func TestAdoptedAndFreshSchemasAreIdentical(t *testing.T) {
	fresh := refdatatest.NewDatabase(t)
	roles(t, refdatatest.Open(t, fresh))
	require.NoError(t, bootstrapAndMigrate(t, fresh))

	adopted := refdatatest.NewDatabase(t)
	legacySchema(t, refdatatest.Open(t, adopted))
	require.NoError(t, bootstrapAndMigrate(t, adopted))

	want := fingerprint(t, refdatatest.Open(t, fresh))
	require.Greater(t, len(want), 100, "the fingerprint covers the schema")
	assert.Equal(t, want, fingerprint(t, refdatatest.Open(t, adopted)))
}

func TestAdoptRefusesAPartialSetOfTables(t *testing.T) {
	dsn := refdatatest.NewDatabase(t)
	db := refdatatest.Open(t, dsn)
	roles(t, db)
	legacyTables(t, db) // asset, sector, equity only
	err := bootstrapAndMigrate(t, dsn)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "present asset, equity, sector")
	assert.Contains(t, err.Error(), "missing etf")
}

func TestMigrateRefusesARoleThatDoesNotOwnTheSchema(t *testing.T) {
	dsn := refdatatest.NewDatabase(t)
	db := refdatatest.Open(t, dsn)
	roles(t, db)
	_, err := db.Exec(refdata.BootstrapSQL)
	require.NoError(t, err)

	_, err = refdata.Migrate(context.Background(), db) // the superuser
	require.Error(t, err)
	assert.Contains(t, err.Error(), "as its owner marketstore")
}

func TestAdoptRefusesTablesOfAnOlderFinRevision(t *testing.T) {
	// p1's database was at fin 880dbe47a5b7, before the classification
	// columns: migration 2 would have failed after migration 1 moved the
	// tables.
	dsn := refdatatest.NewDatabase(t)
	db := refdatatest.Open(t, dsn)
	roles(t, db)
	fresh, err := os.ReadFile("adopt/fresh.sql")
	require.NoError(t, err)
	_, err = db.Exec("GRANT CREATE ON SCHEMA public TO fa_techan; SET ROLE fa_techan;\n" +
		inPublic(string(fresh)) + "\nRESET ROLE;")
	require.NoError(t, err)
	finAtRevision(t, db, "880dbe47a5b7")

	err = bootstrapAndMigrate(t, dsn)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "not at fin revision a3c5e7f9b1d2")

	var moved bool
	require.NoError(t, db.QueryRow("SELECT to_regclass('market.asset') IS NOT NULL").Scan(&moved))
	assert.False(t, moved, "nothing moved")
	var applied int
	require.NoError(t, db.QueryRow("SELECT count(*) FROM market.goose_db_version WHERE version_id > 0").Scan(&applied))
	assert.Zero(t, applied)
}
