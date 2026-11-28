// Package refdatatest gives tests a throwaway Postgres database.
package refdatatest

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx" database/sql driver

	"github.com/alpacahq/marketstore/v4/refdata"
)

// EnvDSN names the environment variable with the server to create test
// databases on. It must be a URL-form DSN for a role that can create
// databases, for example postgres://user:pass@127.0.0.1:5432/postgres.
const EnvDSN = "REFDATA_TEST_DSN"

// NewDatabase creates an empty database for the test and drops it when the
// test ends. It returns the database's DSN. The test is skipped when EnvDSN is
// not set.
func NewDatabase(t testing.TB) string {
	t.Helper()
	base := os.Getenv(EnvDSN)
	if base == "" {
		t.Skipf("%s is not set: no Postgres to test against", EnvDSN)
	}
	u, err := url.Parse(base)
	if err != nil || u.Scheme == "" {
		t.Fatalf("%s must be a URL-form DSN (postgres://...): %v", EnvDSN, err)
	}

	var suffix [6]byte
	if _, err := rand.Read(suffix[:]); err != nil {
		t.Fatal(err)
	}
	name := "refdata_test_" + hex.EncodeToString(suffix[:])

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatalf("connect to %s: %v", EnvDSN, err)
	}
	defer admin.Close(ctx)
	// template0: template1 may carry objects or a stale collation version.
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name+" TEMPLATE template0"); err != nil {
		t.Fatalf("create test database: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		admin, err := pgx.Connect(ctx, base)
		if err != nil {
			t.Errorf("drop test database %s: %v", name, err)
			return
		}
		defer admin.Close(ctx)
		if _, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
			t.Errorf("drop test database %s: %v", name, err)
		}
	})

	u.Path = "/" + name
	return u.String()
}

// AsRole returns dsn with the session's role set to role, so a superuser DSN
// can act as a role that has no password.
func AsRole(t testing.TB, dsn, role string) string {
	t.Helper()
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("options", "-c role="+role)
	u.RawQuery = q.Encode()
	return u.String()
}

// EnsureRole creates a NOLOGIN role if the cluster has none of that name.
// Roles are cluster-wide, so it is not dropped afterwards.
func EnsureRole(t testing.TB, db *sql.DB, role string) {
	t.Helper()
	_, err := db.Exec(`DO $$ BEGIN
		CREATE ROLE ` + pgx.Identifier{role}.Sanitize() + ` NOLOGIN;
	EXCEPTION WHEN duplicate_object OR unique_violation THEN NULL;
	END $$`)
	if err != nil {
		t.Fatalf("ensure role %s: %v", role, err)
	}
}

// Open opens dsn with database/sql and closes it when the test ends.
func Open(t testing.TB, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// NewMigratedDatabase creates a test database at the latest market schema,
// bootstrapped and migrated as the owner role, and returns the owner's DSN.
// It needs a superuser EnvDSN: the bootstrap creates roles.
func NewMigratedDatabase(t testing.TB) string {
	t.Helper()
	dsn := NewDatabase(t)
	db := Open(t, dsn)
	for _, r := range []string{refdata.OwnerRole, refdata.ReaderRole, refdata.AppRole} {
		EnsureRole(t, db, r)
	}
	if _, err := db.Exec(refdata.BootstrapSQL); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	owner := AsRole(t, dsn, refdata.OwnerRole)
	if _, err := refdata.Migrate(context.Background(), Open(t, owner)); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return owner
}
