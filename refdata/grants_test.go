package refdata_test

import (
	"context"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alpacahq/marketstore/v4/refdata"
	"github.com/alpacahq/marketstore/v4/refdata/refdatatest"
)

func TestThePythonRoleReadsButCannotWriteReferenceData(t *testing.T) {
	dsn := refdatatest.NewDatabase(t)
	roles(t, refdatatest.Open(t, dsn))
	require.NoError(t, bootstrapAndMigrate(t, dsn))
	app := refdatatest.Open(t, refdatatest.AsRole(t, dsn, refdata.AppRole))

	var n int
	require.NoError(t, app.QueryRow("SELECT count(*) FROM market.security").Scan(&n))
	require.NoError(t, app.QueryRow("SELECT count(*) FROM market.universe").Scan(&n))

	for _, stmt := range []string{
		"UPDATE market.security SET name = 'x'",
		"INSERT INTO market.sector (name) VALUES ('x')",
		"DELETE FROM market.classification",
	} {
		_, err := app.Exec(stmt)
		require.Error(t, err, stmt)
		assert.Contains(t, err.Error(), "permission denied", stmt)
	}
}

func TestThePythonRoleCanReferenceSecurities(t *testing.T) {
	// fin's tables hold foreign keys into market: that needs REFERENCES.
	dsn := refdatatest.NewDatabase(t)
	db := refdatatest.Open(t, dsn)
	roles(t, db)
	require.NoError(t, bootstrapAndMigrate(t, dsn))
	_, err := db.Exec("CREATE SCHEMA fin AUTHORIZATION fa_techan")
	require.NoError(t, err)

	app := refdatatest.Open(t, refdatatest.AsRole(t, dsn, refdata.AppRole))
	_, err = app.Exec(`CREATE TABLE fin.watchlist_security (
		watchlist_id bigint NOT NULL,
		security_id bigint NOT NULL REFERENCES market.security (id))`)
	require.NoError(t, err)
}

func TestTheReaderSeesTablesOfLaterMigrations(t *testing.T) {
	dsn := refdatatest.NewDatabase(t)
	roles(t, refdatatest.Open(t, dsn))
	require.NoError(t, bootstrapAndMigrate(t, dsn))

	owner := refdatatest.Open(t, refdatatest.AsRole(t, dsn, refdata.OwnerRole))
	later := fstest.MapFS{"00999_later.sql": &fstest.MapFile{Data: []byte(
		"-- +goose Up\nCREATE TABLE market.later (id int);\nINSERT INTO market.later VALUES (1);\n")}}
	applied, err := refdata.MigrateWith(context.Background(), owner, later)
	require.NoError(t, err)
	require.Equal(t, []int64{999}, applied)

	for _, role := range []string{refdata.ReaderRole, refdata.AppRole} {
		var id int
		db := refdatatest.Open(t, refdatatest.AsRole(t, dsn, role))
		require.NoError(t, db.QueryRow("SELECT id FROM market.later").Scan(&id), role)
		assert.Equal(t, 1, id)
	}
	_, err = refdatatest.Open(t, refdatatest.AsRole(t, dsn, refdata.ReaderRole)).Exec("UPDATE market.later SET id = 2")
	assert.ErrorContains(t, err, "permission denied")
}
