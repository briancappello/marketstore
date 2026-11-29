package refdata_test

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alpacahq/marketstore/v4/refdata"
	"github.com/alpacahq/marketstore/v4/refdata/refdatatest"
)

// legacyTables creates, as the Python role, a few of today's public tables:
// reference tables marketstore adopts, and one the fin library keeps.
func legacyTables(t *testing.T, db *sql.DB) {
	t.Helper()
	refdatatest.EnsureRole(t, db, refdata.AppRole)
	_, err := db.Exec(`
		GRANT CREATE ON SCHEMA public TO fa_techan;
		SET ROLE fa_techan;
		CREATE TABLE public.asset (id serial PRIMARY KEY, ticker text UNIQUE);
		CREATE TABLE public.sector (id serial PRIMARY KEY, name text);
		CREATE TABLE public.equity (id int PRIMARY KEY REFERENCES public.asset, sector_id int REFERENCES public.sector);
		CREATE TABLE public.watchlist (id serial PRIMARY KEY, name text);
		RESET ROLE;`)
	require.NoError(t, err)
}

func owner(t *testing.T, db *sql.DB, relation string) string {
	t.Helper()
	var o string
	require.NoError(t, db.QueryRow(
		"SELECT pg_get_userbyid(relowner) FROM pg_class WHERE oid = $1::regclass", relation).Scan(&o))
	return o
}

func TestBootstrapIsIdempotentAndHandsOverTheReferenceTables(t *testing.T) {
	dsn := refdatatest.NewDatabase(t)
	db := refdatatest.Open(t, dsn)
	legacyTables(t, db)
	// A role that exists without LOGIN (as refdatatest.EnsureRole creates
	// them) gets it.
	refdatatest.EnsureRole(t, db, refdata.ReaderRole)
	unlock := refdatatest.LockRoles(t)
	_, err := db.Exec("ALTER ROLE " + refdata.ReaderRole + " NOLOGIN")
	require.NoError(t, err)
	_, err = db.Exec(refdata.BootstrapSQL) // under the lock: no other test sees NOLOGIN
	unlock()
	require.NoError(t, err)

	for run := 1; run <= 2; run++ {
		err = refdatatest.Bootstrap(t, db)
		require.NoError(t, err, "run %d", run)
	}

	for _, rel := range []string{"public.asset", "public.asset_id_seq", "public.sector", "public.sector_id_seq", "public.equity"} {
		assert.Equal(t, refdata.OwnerRole, owner(t, db, rel), rel)
	}
	assert.Equal(t, refdata.AppRole, owner(t, db, "public.watchlist"), "fin's tables stay with fa_techan")

	var schemaOwner string
	require.NoError(t, db.QueryRow(
		"SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = 'market'").Scan(&schemaOwner))
	assert.Equal(t, refdata.OwnerRole, schemaOwner)

	for _, role := range []string{refdata.OwnerRole, refdata.ReaderRole} {
		var login bool
		require.NoError(t, db.QueryRow("SELECT rolcanlogin FROM pg_roles WHERE rolname = $1", role).Scan(&login))
		assert.True(t, login, role)
	}
}

func TestMigrateAsTheOwnerAfterBootstrap(t *testing.T) {
	// On taichi the marketstore role has no CREATE on the database: it relies
	// on the schema the bootstrap made.
	dsn := refdatatest.NewDatabase(t)
	db := refdatatest.Open(t, dsn)
	legacyTables(t, db)
	err := refdatatest.Bootstrap(t, db)
	require.NoError(t, err)
	_, err = db.Exec("REVOKE CREATE ON DATABASE " + dbName(t, db) + " FROM PUBLIC")
	require.NoError(t, err)

	owned := refdatatest.Open(t, refdatatest.AsRole(t, dsn, refdata.OwnerRole))
	var who string
	require.NoError(t, owned.QueryRow("SELECT current_user").Scan(&who))
	require.Equal(t, refdata.OwnerRole, who)
	_, err = refdata.MigrateFS(context.Background(), owned, history(2))
	require.NoError(t, err)
}

func dbName(t *testing.T, db *sql.DB) string {
	t.Helper()
	var name string
	require.NoError(t, db.QueryRow("SELECT quote_ident(current_database())").Scan(&name))
	return name
}
