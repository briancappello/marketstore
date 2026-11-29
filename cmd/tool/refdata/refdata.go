// Package refdata implements `marketstore tool refdata`: the reference-data
// schema in Postgres.
package refdata

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	goio "io"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // registers the "pgx" database/sql driver
	"github.com/spf13/cobra"

	"github.com/alpacahq/marketstore/v4/refdata"
)

// Cmd is the refdata tool group.
var Cmd = &cobra.Command{
	Use:   "refdata",
	Short: "Manage the reference-data schema in Postgres",
}

var dsn string

const dsnHelp = "Postgres DSN of the database. Leave the password out to use PGPASSWORD or ~/.pgpass"

var migrateCmd = &cobra.Command{
	Use:   "migrate",
	Short: "Apply pending migrations of the market schema",
	Long: `Apply every pending migration of the market schema. The master does the same
at startup; this command is for CI and manual use. Concurrent runs are safe:
a Postgres advisory lock serializes them.`,
	Example: "marketstore tool refdata migrate --dsn postgres://marketstore@localhost:5432/fa_techan",
	Args:    cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error {
		cmd.SilenceUsage = true
		return withDB(cmd.Context(), func(ctx context.Context, db *sql.DB) error {
			applied, err := refdata.Migrate(ctx, db)
			if err != nil {
				return err
			}
			return printMigrated(cmd.OutOrStdout(), applied)
		})
	},
}

var statusCmd = &cobra.Command{
	Use:     "status",
	Short:   "List the market schema's migrations, applied and pending",
	Example: "marketstore tool refdata status --dsn postgres://marketstore@localhost:5432/fa_techan",
	Args:    cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error {
		cmd.SilenceUsage = true
		return withDB(cmd.Context(), func(ctx context.Context, db *sql.DB) error {
			versions, err := refdata.Status(ctx, db)
			if err != nil {
				return err
			}
			return printStatus(cmd.OutOrStdout(), versions)
		})
	},
}

// nolint:gochecknoinits // cobra's standard way to initialize flags
func init() {
	for _, c := range []*cobra.Command{migrateCmd, statusCmd} {
		c.Flags().StringVar(&dsn, "dsn", "", dsnHelp)
		_ = c.MarkFlagRequired("dsn")
		Cmd.AddCommand(c)
	}
}

func withDB(ctx context.Context, fn func(context.Context, *sql.DB) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer db.Close()
	pingCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		return fmt.Errorf("connect to database: %w", err)
	}
	return fn(ctx, db)
}

func printMigrated(w goio.Writer, applied []int64) error {
	if len(applied) == 0 {
		_, err := fmt.Fprintf(w, "schema %s is up to date\n", refdata.Schema)
		return err
	}
	_, err := fmt.Fprintf(w, "applied %d migration(s) to schema %s: %v\n", len(applied), refdata.Schema, applied)
	return err
}

func printStatus(w goio.Writer, versions []refdata.Version) error {
	if len(versions) == 0 {
		_, err := fmt.Fprintln(w, "no migrations")
		return err
	}
	var errs []error
	for _, v := range versions {
		state := "pending"
		if v.Applied {
			// Server-local wall time; goose stores no zone (see Version).
			state = "applied " + v.AppliedAt.Format("2006-01-02 15:04:05")
		}
		_, err := fmt.Fprintf(w, "%5d  %-40s  %s\n", v.Version, v.Name, state)
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}
