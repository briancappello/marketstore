// Package refdatatest gives tests a throwaway Postgres database.
package refdatatest

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"net/url"
	"os"
	"sync"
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

// EnvRequirePostgres, when set to "1", causes missing EnvDSN to fail the test
// instead of skipping it (fail-closed CI / refdata-test verification).
const EnvRequirePostgres = "REFDATA_REQUIRE_POSTGRES_TESTS"

// NewDatabase creates an empty database for the test and drops it when the
// test ends. It returns the database's DSN. The test is skipped when EnvDSN is
// not set, unless EnvRequirePostgres=1 is set (in which case it fails closed).
func NewDatabase(t testing.TB) string {
	t.Helper()
	base := os.Getenv(EnvDSN)
	if base == "" {
		if os.Getenv(EnvRequirePostgres) == "1" {
			t.Fatalf("%s is not set while %s=1: Postgres is required", EnvDSN, EnvRequirePostgres)
		}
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
	_, owner := NewMigrated(t)
	return owner
}

// NewMigrated is NewMigratedDatabase, also returning the superuser's DSN of
// the database (for pg_dump, say).
func NewMigrated(t testing.TB) (admin, owner string) {
	t.Helper()
	dsn := NewDatabase(t)
	db := Open(t, dsn)
	for _, r := range []string{refdata.OwnerRole, refdata.ReaderRole, refdata.AppRole} {
		EnsureRole(t, db, r)
	}
	if err := Bootstrap(t, db); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	owner = AsRole(t, dsn, refdata.OwnerRole)
	if _, err := refdata.Migrate(context.Background(), Open(t, owner)); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	return dsn, owner
}

// rolesLockKey serializes the tests' changes to the cluster-wide roles.
const rolesLockKey = 0x7265_6664_7465_7374 // "refdtest"

// LockRoles holds a cluster-wide lock until the returned function is called
// (or the test ends). Roles are shared by every database, so two packages'
// tests bootstrapping at once collide on the role rows ("tuple concurrently
// updated") when one of them changes a role. Advisory locks are per
// database, so the lock is taken in EnvDSN's database, which every test
// process shares.
func LockRoles(t testing.TB) func() {
	t.Helper()
	conn, err := pgx.Connect(context.Background(), os.Getenv(EnvDSN))
	if err != nil {
		t.Fatalf("lock roles: %v", err)
	}
	if _, err := conn.Exec(context.Background(), "SELECT pg_advisory_lock($1)", rolesLockKey); err != nil {
		conn.Close(context.Background())
		t.Fatalf("lock roles: %v", err)
	}
	var once sync.Once
	unlock := func() {
		once.Do(func() {
			_, _ = conn.Exec(context.Background(), "SELECT pg_advisory_unlock($1)", rolesLockKey)
			conn.Close(context.Background())
		})
	}
	t.Cleanup(unlock)
	return unlock
}

// Bootstrap runs refdata/bootstrap.sql on db under LockRoles.
func Bootstrap(t testing.TB, db *sql.DB) error {
	t.Helper()
	defer LockRoles(t)()
	_, err := db.Exec(refdata.BootstrapSQL)
	return err
}
