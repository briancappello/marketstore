package refdata

import (
	"context"
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/alpacahq/marketstore/v4/refdata"
	"github.com/alpacahq/marketstore/v4/refdata/refsync"
	"github.com/alpacahq/marketstore/v4/utils"
)

var (
	configPath string
	dryRun     bool
)

var syncCmd = &cobra.Command{
	Use:   "sync",
	Short: "Run the reference-data sync once",
	Long: `Run the reference-data sync once against the sql: section of mkts.yml: the
universe and security identity, classification, then index memberships.

With --dry-run it computes the same plan, prints every count and the affected
tickers, and writes nothing. Review a dry run before the first real sync. It
never migrates: when the database's schema is older than this binary's it
stops. A sync already running (the server's schedule) makes it fail.`,
	Example: "marketstore tool refdata sync --config mkts.yml --dry-run",
	Args:    cobra.NoArgs,
	RunE: func(cmd *cobra.Command, _ []string) error {
		cmd.SilenceUsage = true
		ctx := cmd.Context()
		if ctx == nil {
			ctx = context.Background()
		}
		data, err := os.ReadFile(configPath)
		if err != nil {
			return fmt.Errorf("read %s: %w", configPath, err)
		}
		cfg, err := utils.ParseConfig(data)
		if err != nil {
			return fmt.Errorf("parse %s: %w", configPath, err)
		}
		if cfg.SQL == nil {
			return fmt.Errorf("%s has no sql: section", configPath)
		}
		s := cfg.SQL.Sync
		for key, v := range map[string]string{
			"massive_api_key": s.MassiveAPIKey, "alpaca_api_key": s.AlpacaAPIKey, "alpaca_api_secret": s.AlpacaAPISecret,
		} {
			if v == "" {
				return fmt.Errorf("sql.sync.%s is required", key)
			}
		}
		store, err := refdata.Open(ctx, cfg.SQL.DSN, true) // a reader: never migrates
		if err != nil {
			return err
		}
		defer store.Close()
		if err := store.CheckVersion(ctx); err != nil {
			return err
		}
		r := refsync.NewRunner(store.Pool(), s.MassiveAPIKey, s.AlpacaAPIKey, s.AlpacaAPISecret,
			s.OpenFIGIAPIKey, s.MinVendorFraction)
		rep, err := r.Run(ctx, dryRun)
		if err != nil {
			return err
		}
		rep.Print(cmd.OutOrStdout())
		return nil
	},
}

// nolint:gochecknoinits // cobra's standard way to initialize flags
func init() {
	syncCmd.Flags().StringVar(&configPath, "config", "mkts.yml", "marketstore's configuration, with the sql: section")
	syncCmd.Flags().BoolVar(&dryRun, "dry-run", false, "print the plan and write nothing")
	Cmd.AddCommand(syncCmd)
}
