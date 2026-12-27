package ungatedrefdataskip

import (
	"os"
	"testing"
)

func TestPostgresUngated(t *testing.T) {
	if os.Getenv("REFDATA_TEST_DSN") == "" {
		t.Skip("set REFDATA_TEST_DSN") // want "refdata Postgres test calls t.Skip without checking REFDATA_REQUIRE_POSTGRES_TESTS"
	}
}

func TestPostgresGated(t *testing.T) {
	if os.Getenv("REFDATA_TEST_DSN") == "" {
		if os.Getenv("REFDATA_REQUIRE_POSTGRES_TESTS") == "1" {
			t.Fatal("REFDATA_TEST_DSN is required")
		}
		t.Skip("set REFDATA_TEST_DSN")
	}
}
