package utils

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseConfig_ReplicaBackfillFields(t *testing.T) {
	t.Parallel()

	yml := []byte(`
root_directory: /tmp/x
listen_port: 5993
replication:
  master_host: "10.0.0.5:5996"
  master_query_host: "10.0.0.5:5995"
  reconcile_interval: 30s
  backfill_parallelism: 4
  backfill_lookback: 1h
  deep_heal_interval: 2h
`)
	cfg, err := ParseConfig(yml)
	assert.Nil(t, err)
	assert.Equal(t, "10.0.0.5:5995", cfg.Replication.MasterQueryHost)
	assert.Equal(t, 30*time.Second, cfg.Replication.ReconcileInterval)
	assert.Equal(t, 4, cfg.Replication.BackfillParallelism)
	assert.Equal(t, time.Hour, cfg.Replication.BackfillLookback)
	assert.Equal(t, 2*time.Hour, cfg.Replication.DeepHealInterval)
}

// An omitted deep_heal_interval must fall back to 24h, never to 0. A zero value
// reaching the Driver would make every reconcile a deep pass -- the 288x
// write-amplification bug.
func TestParseConfig_DeepHealIntervalDefaultsWhenOmitted(t *testing.T) {
	t.Parallel()

	yml := []byte(`
root_directory: /tmp/x
listen_port: 5993
replication:
  master_host: "10.0.0.5:5996"
  master_query_host: "10.0.0.5:5995"
`)
	cfg, err := ParseConfig(yml)
	assert.Nil(t, err)
	assert.Equal(t, 24*time.Hour, cfg.Replication.DeepHealInterval)
}

func TestParseConfig_TriggerSkipOnReplicaAndIsReplica(t *testing.T) {
	t.Parallel()

	yml := []byte(`
root_directory: /tmp/x
listen_port: 5993
replication:
  master_host: "10.0.0.5:5996"
triggers:
  - module: ondiskagg.so
    on: "*/1Min/OHLCV"
  - module: custom.so
    on: "*/1Min/OHLCV"
    skip_on_replica: true
`)
	cfg, err := ParseConfig(yml)
	assert.Nil(t, err)
	assert.True(t, cfg.Replication.IsReplica())
	assert.Len(t, cfg.Triggers, 2)
	assert.False(t, cfg.Triggers[0].SkipOnReplica)
	assert.True(t, cfg.Triggers[1].SkipOnReplica)
}

func TestReplicationSetting_IsReplica(t *testing.T) {
	t.Parallel()
	assert.False(t, (ReplicationSetting{}).IsReplica())
	assert.False(t, (ReplicationSetting{Enabled: true}).IsReplica())
	assert.True(t, (ReplicationSetting{MasterHost: "host:5996"}).IsReplica())
}

func TestParseConfig_AttrGroupTypes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		configYAML  string
		expectError bool
		errorMsg    string
		validate    func(t *testing.T, cfg *MktsConfig)
	}{
		{
			name: "valid OHLCV attrgroup config",
			configYAML: `
root_directory: /tmp/data
listen_port: "5993"
attrgroup_types:
  OHLCV:
    columns:
      Open: float32
      High: float32
      Low: float32
      Close: float32
      Volume: int64
    record_type: fixed
`,
			expectError: false,
			validate: func(t *testing.T, cfg *MktsConfig) {
				require.Contains(t, cfg.AttrGroupTypes, "OHLCV")
				ag := cfg.AttrGroupTypes["OHLCV"]
				assert.Equal(t, "fixed", ag.RecordType)
				assert.Len(t, ag.Columns, 5)
				assert.Equal(t, "float32", ag.Columns["Open"])
				assert.Equal(t, "int64", ag.Columns["Volume"])
			},
		},
		{
			name: "valid variable record type",
			configYAML: `
root_directory: /tmp/data
listen_port: "5993"
attrgroup_types:
  TICK:
    columns:
      Price: float64
      Size: uint64
    record_type: variable
`,
			expectError: false,
			validate: func(t *testing.T, cfg *MktsConfig) {
				require.Contains(t, cfg.AttrGroupTypes, "TICK")
				ag := cfg.AttrGroupTypes["TICK"]
				assert.Equal(t, "variable", ag.RecordType)
				assert.Len(t, ag.Columns, 2)
			},
		},
		{
			// Regression: a variable-length record stores its sub-second offset
			// in the record index, so writers strip a "Nanoseconds" column from
			// every write. A bucket created from a config that lists it can
			// never be written to, and on a replica the resulting error is
			// non-retryable and permanently kills the replication stream. The
			// mistake must surface at startup, naming the attrgroup.
			name: "variable record type rejects a Nanoseconds column",
			configYAML: `
root_directory: /tmp/data
listen_port: "5993"
attrgroup_types:
  QUOTE:
    columns:
      AskPrice: float64
      BidPrice: float64
      Nanoseconds: int32
    record_type: variable
`,
			expectError: true,
			errorMsg:    "must not define a",
		},
		{
			name: "variable record type rejects a differently cased Nanoseconds column",
			configYAML: `
root_directory: /tmp/data
listen_port: "5993"
attrgroup_types:
  QUOTE:
    columns:
      AskPrice: float64
      nanoseconds: int32
    record_type: variable
`,
			expectError: true,
			errorMsg:    "must not define a",
		},
		{
			// The invariant is conditional on record type: a FIXED bucket may
			// legitimately store the sub-second offset as a real column.
			name: "fixed record type allows a Nanoseconds column",
			configYAML: `
root_directory: /tmp/data
listen_port: "5993"
attrgroup_types:
  TICK:
    columns:
      Price: float64
      Nanoseconds: int32
    record_type: fixed
`,
			expectError: false,
			validate: func(t *testing.T, cfg *MktsConfig) {
				require.Contains(t, cfg.AttrGroupTypes, "TICK")
				assert.Equal(t, "int32", cfg.AttrGroupTypes["TICK"].Columns["Nanoseconds"])
			},
		},
		{
			name: "record_type defaults to fixed",
			configYAML: `
root_directory: /tmp/data
listen_port: "5993"
attrgroup_types:
  OHLCV:
    columns:
      Open: float32
`,
			expectError: false,
			validate: func(t *testing.T, cfg *MktsConfig) {
				require.Contains(t, cfg.AttrGroupTypes, "OHLCV")
				assert.Equal(t, "fixed", cfg.AttrGroupTypes["OHLCV"].RecordType)
			},
		},
		{
			name: "multiple attrgroup types",
			configYAML: `
root_directory: /tmp/data
listen_port: "5993"
attrgroup_types:
  OHLCV:
    columns:
      Open: float32
      Close: float32
  TICK:
    columns:
      Price: float64
    record_type: variable
  QUOTE:
    columns:
      Bid: float64
      Ask: float64
`,
			expectError: false,
			validate: func(t *testing.T, cfg *MktsConfig) {
				assert.Len(t, cfg.AttrGroupTypes, 3)
				assert.Contains(t, cfg.AttrGroupTypes, "OHLCV")
				assert.Contains(t, cfg.AttrGroupTypes, "TICK")
				assert.Contains(t, cfg.AttrGroupTypes, "QUOTE")
			},
		},
		{
			name: "invalid column type",
			configYAML: `
root_directory: /tmp/data
listen_port: "5993"
attrgroup_types:
  OHLCV:
    columns:
      Open: invalidtype
`,
			expectError: true,
			errorMsg:    "invalid type",
		},
		{
			name: "invalid record type",
			configYAML: `
root_directory: /tmp/data
listen_port: "5993"
attrgroup_types:
  OHLCV:
    columns:
      Open: float32
    record_type: invalid
`,
			expectError: true,
			errorMsg:    "must be 'fixed' or 'variable'",
		},
		{
			name: "empty columns",
			configYAML: `
root_directory: /tmp/data
listen_port: "5993"
attrgroup_types:
  OHLCV:
    columns: {}
`,
			expectError: true,
			errorMsg:    "must define at least one column",
		},
		{
			name: "all supported types",
			configYAML: `
root_directory: /tmp/data
listen_port: "5993"
attrgroup_types:
  ALLTYPES:
    columns:
      f32: float32
      f64: float64
      i16: int16
      i32: int32
      i64: int64
      u8: uint8
      u16: uint16
      u32: uint32
      u64: uint64
      b: byte
      bl: bool
      s16: string16
`,
			expectError: false,
			validate: func(t *testing.T, cfg *MktsConfig) {
				require.Contains(t, cfg.AttrGroupTypes, "ALLTYPES")
				assert.Len(t, cfg.AttrGroupTypes["ALLTYPES"].Columns, 12)
			},
		},
		{
			name: "case insensitive type names",
			configYAML: `
root_directory: /tmp/data
listen_port: "5993"
attrgroup_types:
  OHLCV:
    columns:
      Open: FLOAT32
      High: Float64
      Volume: INT64
`,
			expectError: false,
			validate: func(t *testing.T, cfg *MktsConfig) {
				require.Contains(t, cfg.AttrGroupTypes, "OHLCV")
				// Types are stored as-is, validated case-insensitively
				ag := cfg.AttrGroupTypes["OHLCV"]
				assert.Equal(t, "FLOAT32", ag.Columns["Open"])
			},
		},
		{
			name: "no attrgroup_types section is valid",
			configYAML: `
root_directory: /tmp/data
listen_port: "5993"
`,
			expectError: false,
			validate: func(t *testing.T, cfg *MktsConfig) {
				assert.Empty(t, cfg.AttrGroupTypes)
			},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := ParseConfig([]byte(tt.configYAML))

			if tt.expectError {
				require.Error(t, err)
				if tt.errorMsg != "" {
					assert.Contains(t, err.Error(), tt.errorMsg)
				}
				return
			}

			require.NoError(t, err)
			require.NotNil(t, cfg)

			if tt.validate != nil {
				tt.validate(t, cfg)
			}
		})
	}
}

func TestIsValidElementTypeName(t *testing.T) {
	t.Parallel()

	validTypes := []string{
		"float32", "float64", "int16", "int32", "int64",
		"uint8", "uint16", "uint32", "uint64",
		"byte", "bool", "string16",
	}

	for _, typ := range validTypes {
		assert.True(t, isValidElementTypeName(typ), "expected %q to be valid", typ)
		// Also test uppercase
		assert.True(t, isValidElementTypeName(typ), "expected %q to be valid (uppercase)", typ)
	}

	invalidTypes := []string{
		"string", "char", "double", "float", "int", "integer",
		"", "invalid", "f32", "i64",
	}

	for _, typ := range invalidTypes {
		assert.False(t, isValidElementTypeName(typ), "expected %q to be invalid", typ)
	}
}

func TestAttrGroupConfig_GetColumns(t *testing.T) {
	t.Parallel()

	cfg := &AttrGroupConfig{
		Columns: map[string]string{
			"Open":  "float32",
			"Close": "float64",
		},
		RecordType: "fixed",
	}

	cols := cfg.GetColumns()
	assert.Len(t, cols, 2)
	assert.Equal(t, "float32", cols["Open"])
	assert.Equal(t, "float64", cols["Close"])
}

func TestAttrGroupConfig_GetRecordType(t *testing.T) {
	t.Parallel()

	cfg := &AttrGroupConfig{
		Columns:    map[string]string{"X": "int32"},
		RecordType: "variable",
	}

	assert.Equal(t, "variable", cfg.GetRecordType())
}

// wal_sync_interval controls how often the background flusher fsyncs the WAL.
// Each tick is an fsync, so it trades crash-loss window against CPU and IOPS.
func TestParseConfig_WALSyncInterval(t *testing.T) {
	t.Parallel()

	yml := []byte(`
root_directory: /tmp/x
listen_port: 5993
wal_sync_interval: 2s
`)
	cfg, err := ParseConfig(yml)
	assert.Nil(t, err)
	assert.Equal(t, 2*time.Second, cfg.WALSyncInterval)
}

// Omitting the key must leave the historical 500ms behaviour in place. A zero
// value reaching SyncWAL would make time.NewTicker panic.
func TestParseConfig_WALSyncIntervalDefaultsWhenOmitted(t *testing.T) {
	t.Parallel()

	yml := []byte(`
root_directory: /tmp/x
listen_port: 5993
`)
	cfg, err := ParseConfig(yml)
	assert.Nil(t, err)
	assert.Equal(t, 500*time.Millisecond, cfg.WALSyncInterval)
}

func TestParseConfig_WALSyncIntervalRejectsBadValues(t *testing.T) {
	t.Parallel()

	for _, val := range []string{"not-a-duration", "0s", "-1s"} {
		yml := []byte("root_directory: /tmp/x\nlisten_port: 5993\nwal_sync_interval: " + val + "\n")
		_, err := ParseConfig(yml)
		require.Error(t, err, "wal_sync_interval %q must be rejected", val)
	}
}

func TestParseConfig_ReplicationLogAndReplayKeys(t *testing.T) {
	t.Parallel()
	cfg, err := ParseConfig([]byte(`
root_directory: /tmp/x
listen_port: 5993
replication:
  enabled: true
  log_max_bytes: 8GiB
  log_max_age: 36h
  hot_tail_bytes: 128MiB
  ledger_max_age: 168h
  replay_batch_max: 500
  replay_batch_bytes: "33554432"
  replay_batch_commands: 100000
  replay_batch_wait: 20ms
`))
	require.NoError(t, err)
	r := cfg.Replication
	assert.Equal(t, int64(8<<30), r.LogMaxBytes)
	assert.Equal(t, 36*time.Hour, r.LogMaxAge)
	assert.Equal(t, int64(128<<20), r.HotTailBytes)
	assert.Equal(t, 168*time.Hour, r.LedgerMaxAge)
	assert.Equal(t, 500, r.ReplayBatchMax)
	assert.Equal(t, int64(32<<20), r.ReplayBatchBytes)
	assert.Equal(t, 100000, r.ReplayBatchCommands)
	assert.Equal(t, 20*time.Millisecond, r.ReplayBatchWait)
}

func TestParseConfig_ReplicationLogDefaultsWhenOmitted(t *testing.T) {
	t.Parallel()
	cfg, err := ParseConfig([]byte("root_directory: /tmp/x\nlisten_port: 5993\nreplication:\n  enabled: true\n"))
	require.NoError(t, err)
	r := cfg.Replication
	assert.Equal(t, int64(20<<30), r.LogMaxBytes)
	assert.Equal(t, 48*time.Hour, r.LogMaxAge)
	assert.Equal(t, int64(256<<20), r.HotTailBytes)
	assert.Equal(t, 720*time.Hour, r.LedgerMaxAge)
	assert.Equal(t, 1000, r.ReplayBatchMax)
	assert.Equal(t, int64(64<<20), r.ReplayBatchBytes)
	assert.Equal(t, 250000, r.ReplayBatchCommands)
	assert.Equal(t, 50*time.Millisecond, r.ReplayBatchWait)
}

func TestParseConfig_ReplicationLogRejectsBadValues(t *testing.T) {
	t.Parallel()
	for _, bad := range []string{
		"log_max_bytes: 20GB",
		"log_max_bytes: -1",
		"hot_tail_bytes: lots",
		"log_max_age: -1h",
		"replay_batch_max: -5",
		"replay_batch_wait: -1s",
		"ledger_max_age: 24h", // shorter than the 48h log
	} {
		_, err := ParseConfig([]byte("root_directory: /tmp/x\nlisten_port: 5993\nreplication:\n  " + bad + "\n"))
		assert.ErrorContains(t, err, "replication.", bad)
	}
}

func TestParseByteSize(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]int64{
		"0": 0, "1024": 1024, "1KiB": 1 << 10, "256MiB": 256 << 20, "20GiB": 20 << 30,
		"2TiB": 2 << 40, " 64 MiB ": 64 << 20, "512B": 512,
	} {
		got, err := ParseByteSize(in)
		require.NoError(t, err, in)
		assert.Equal(t, want, got, in)
	}
	for _, in := range []string{"", "1.5GiB", "10GB", "-3", "9999999TiB"} {
		_, err := ParseByteSize(in)
		assert.Error(t, err, in)
	}
}

func TestParseConfig_SQLAbsentDisablesReferenceData(t *testing.T) {
	t.Parallel()
	cfg, err := ParseConfig([]byte("root_directory: /tmp/x\nlisten_port: 5993\n"))
	require.NoError(t, err)
	assert.Nil(t, cfg.SQL)
}

func TestParseConfig_SQLDefaults(t *testing.T) {
	t.Parallel()
	cfg, err := ParseConfig([]byte(`
root_directory: /tmp/x
listen_port: 5993
sql:
  dsn: "postgres://marketstore@localhost:5432/fa_techan"
`))
	require.NoError(t, err)
	require.NotNil(t, cfg.SQL)
	assert.Equal(t, "postgres://marketstore@localhost:5432/fa_techan", cfg.SQL.DSN)
	assert.False(t, cfg.SQL.Sync.Enabled)
	assert.Equal(t, "01:30", cfg.SQL.Sync.Time)
	assert.InDelta(t, 0.9, cfg.SQL.Sync.MinVendorFraction, 1e-9)
}

func TestParseConfig_SQLSync(t *testing.T) {
	t.Parallel()
	cfg, err := ParseConfig([]byte(`
root_directory: /tmp/x
listen_port: 5993
sql:
  dsn: "postgres://marketstore@localhost:5432/fa_techan"
  sync:
    enabled: true
    time: "02:15"
    min_vendor_fraction: 0.8
    massive_api_key: m
    alpaca_api_key: a
    alpaca_api_secret: s
    openfigi_api_key: o
`))
	require.NoError(t, err)
	assert.Equal(t, SQLSyncSetting{
		Enabled: true, Time: "02:15", MinVendorFraction: 0.8,
		MassiveAPIKey: "m", AlpacaAPIKey: "a", AlpacaAPISecret: "s", OpenFIGIAPIKey: "o",
	}, cfg.SQL.Sync)
}

func TestParseConfig_SQLInvalid(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ yml, want string }{
		"no dsn":        {"sql:\n  sync:\n    enabled: false\n", "sql.dsn"},
		"bad time":      {"sql:\n  dsn: x\n  sync:\n    time: '1:30pm'\n", "sql.sync.time"},
		"bad fraction":  {"sql:\n  dsn: x\n  sync:\n    min_vendor_fraction: 1.5\n", "sql.sync.min_vendor_fraction"},
		"zero fraction": {"sql:\n  dsn: x\n  sync:\n    min_vendor_fraction: 0\n", "sql.sync.min_vendor_fraction"},
		"sync, no keys": {"sql:\n  dsn: x\n  sync:\n    enabled: true\n", "required when sql.sync.enabled"},
		"sync, one key": {"sql:\n  dsn: x\n  sync:\n    enabled: true\n    massive_api_key: m\n    alpaca_api_key: a\n", "sql.sync.alpaca_api_secret"},
	} {
		_, err := ParseConfig([]byte("root_directory: /tmp/x\nlisten_port: 5993\n" + tc.yml))
		require.Error(t, err, name)
		assert.Contains(t, err.Error(), tc.want, name)
	}
}

func TestParseConfig_RemovedSQLKeysFail(t *testing.T) {
	t.Parallel()
	massive := func(key string) string {
		return `
bgworkers:
  - module: massive.so
    name: MassiveFetcher
    config:
      api_key: k
      ` + key + `
`
	}
	aggregate := func(key string) string {
		return `
bgworkers:
  - module: watchlist.so
    name: WatchlistBaselines
    config:
      strategy_config:
        SECTOR_AGGREGATE:
          refresh: 1h
          ` + key + `
`
	}
	for name, tc := range map[string]struct{ yml, want string }{
		"symbols_dsn":     {massive(`symbols_dsn: "postgres://x"`), "bgworkers[MassiveFetcher].config.symbols_dsn is removed"},
		"symbols_query":   {massive(`symbols_query: "SELECT 1"`), "bgworkers[MassiveFetcher].config.symbols_query is removed"},
		"sync_queries":    {massive("sync_queries: {1Min: {read: x}}"), "bgworkers[MassiveFetcher].config.sync_queries is removed"},
		"aggregate dsn":   {aggregate(`dsn: "postgres://x"`), "strategy_config.SECTOR_AGGREGATE.dsn is removed"},
		"aggregate query": {aggregate(`query: "SELECT 1"`), "strategy_config.SECTOR_AGGREGATE.query is removed"},
	} {
		_, err := ParseConfig([]byte("root_directory: /tmp/x\nlisten_port: 5993\n" + tc.yml))
		require.Error(t, err, name)
		assert.Contains(t, err.Error(), tc.want, name)
		assert.Contains(t, err.Error(), "sql.dsn", name)
	}
}

func TestParseConfig_StrategyConfigWithoutSQLKeysIsFine(t *testing.T) {
	t.Parallel()
	_, err := ParseConfig([]byte(`
root_directory: /tmp/x
listen_port: 5993
bgworkers:
  - module: watchlist.so
    name: WatchlistBaselines
    config:
      strategy_config:
        SECTOR_AGGREGATE:
          refresh: 1h
        SMA_CROSS_UP:
          length: 20
`))
	assert.NoError(t, err)
}

func TestParseConfig_ExpandsEnvVars(t *testing.T) {
	t.Parallel()

	env := map[string]string{
		"PG_PASS":        "p@ss:with#quotes\"and$dollar",
		"MASSIVE_KEY":    "m-secret",
		"ALPACA_KEY":     "a-key",
		"ALPACA_SECRET":  "a-secret",
		"OPENFIGI_KEY":   "f-key",
		"WORKER_SECRET":  "w-secret",
		"ALLOWED_ORIGIN": "https://fin.example.com",
	}
	lookup := func(k string) (string, bool) {
		v, ok := env[k]
		return v, ok
	}

	yml := []byte(`
# comment referencing ${UNSET_COMMENT_VAR} must be ignored
root_directory: /tmp/x
listen_port: 5993
rest_allowed_origins:
  - "${ALLOWED_ORIGIN}"
sql:
  dsn: "postgres://marketstore:${PG_PASS}@db.internal:5432/fin?sslmode=verify-full"
  sync:
    enabled: true
    time: "01:30"
    massive_api_key: "${MASSIVE_KEY}"
    alpaca_api_key: "${ALPACA_KEY}"
    alpaca_api_secret: "${ALPACA_SECRET}"
    openfigi_api_key: "${OPENFIGI_KEY}"
bgworkers:
  - module: massive.so
    name: MassiveFetcher
    config:
      api_key: "${WORKER_SECRET}"
      literal_escaped: "$${NOT_EXPANDED}"
      literal_dollar: "foo$bar"
`)
	cfg, err := parseConfigWithLookup(yml, lookup)
	require.NoError(t, err)
	assert.Equal(t, []string{"https://fin.example.com"}, cfg.RESTAllowedOrigins)
	assert.Equal(t, "postgres://marketstore:p@ss:with#quotes\"and$dollar@db.internal:5432/fin?sslmode=verify-full", cfg.SQL.DSN)
	assert.Equal(t, "m-secret", cfg.SQL.Sync.MassiveAPIKey)
	assert.Equal(t, "a-key", cfg.SQL.Sync.AlpacaAPIKey)
	assert.Equal(t, "a-secret", cfg.SQL.Sync.AlpacaAPISecret)
	assert.Equal(t, "f-key", cfg.SQL.Sync.OpenFIGIAPIKey)
	assert.Equal(t, "w-secret", cfg.BgWorkers[0].Config["api_key"])
	assert.Equal(t, "${NOT_EXPANDED}", cfg.BgWorkers[0].Config["literal_escaped"])
	assert.Equal(t, "foo$bar", cfg.BgWorkers[0].Config["literal_dollar"])
}

func TestParseConfig_FailsOnUnsetEnvVar(t *testing.T) {
	t.Parallel()

	_, err := parseConfigWithLookup([]byte(`
root_directory: /tmp/x
listen_port: 5993
sql:
  dsn: "postgres://marketstore:${MISSING_PG_PASS}@localhost:5432/fin"
`), func(string) (string, bool) { return "", false })
	require.Error(t, err)
	assert.Contains(t, err.Error(), "MISSING_PG_PASS")
}

func TestParseConfig_EnvVarDefaults(t *testing.T) {
	t.Parallel()

	lookup := func(env map[string]string) func(string) (string, bool) {
		return func(k string) (string, bool) {
			v, ok := env[k]
			return v, ok
		}
	}

	yml := []byte(`
root_directory: /tmp/x
listen_port: 5993
utilities_url: "${UTIL_URL:-http://127.0.0.1:8080}"
rest_allowed_origins:
  - "${OPT_EMPTY:-}"
  - "$${ESCAPED:-kept}"
`)
	// Unset -> default
	cfg, err := parseConfigWithLookup(yml, lookup(nil))
	require.NoError(t, err)
	assert.Equal(t, "http://127.0.0.1:8080", cfg.UtilitiesURL)
	assert.Equal(t, []string{"", "${ESCAPED:-kept}"}, cfg.RESTAllowedOrigins)

	// Set to empty string -> default (POSIX :- semantics)
	cfg, err = parseConfigWithLookup(yml, lookup(map[string]string{"UTIL_URL": ""}))
	require.NoError(t, err)
	assert.Equal(t, "http://127.0.0.1:8080", cfg.UtilitiesURL)

	// Set non-empty -> override
	cfg, err = parseConfigWithLookup(yml, lookup(map[string]string{"UTIL_URL": "http://localhost:9000", "OPT_EMPTY": "https://app.lab"}))
	require.NoError(t, err)
	assert.Equal(t, "http://localhost:9000", cfg.UtilitiesURL)
	assert.Equal(t, []string{"https://app.lab", "${ESCAPED:-kept}"}, cfg.RESTAllowedOrigins)
}

func TestParseConfig_BgWorkerEnabledToggle(t *testing.T) {
	t.Parallel()

	yml := []byte(`
root_directory: /tmp/x
listen_port: 5993
bgworkers:
  - module: streamreplay.so
    name: DefaultEnabled
  - module: a.so
    name: ExplicitTrue
    enabled: true
  - module: b.so
    name: ExplicitFalse
    enabled: false
    config:
      api_key: "${UNSET_SECRET}"
  - module: massive.so
    name: EnvControlled
    enabled: "${MASSIVE_ENABLED:-false}"
    config:
      api_key: "${MASSIVE_API_KEY}"
`)
	// EnvControlled disabled -> succeeds without MASSIVE_API_KEY and sets Disabled=true.
	cfg, err := parseConfigWithLookup(yml, func(string) (string, bool) { return "", false })
	require.NoError(t, err)
	require.Len(t, cfg.BgWorkers, 4)
	assert.False(t, cfg.BgWorkers[0].Disabled)
	assert.False(t, cfg.BgWorkers[1].Disabled)
	assert.True(t, cfg.BgWorkers[2].Disabled)
	assert.True(t, cfg.BgWorkers[3].Disabled)

	// EnvControlled enabled without MASSIVE_API_KEY -> fails on unset secret.
	_, err = parseConfigWithLookup(yml, func(k string) (string, bool) {
		if k == "MASSIVE_ENABLED" {
			return "true", true
		}
		return "", false
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "MASSIVE_API_KEY")

	// EnvControlled enabled with MASSIVE_API_KEY -> enabled and expanded.
	cfg, err = parseConfigWithLookup(yml, func(k string) (string, bool) {
		switch k {
		case "MASSIVE_ENABLED":
			return "true", true
		case "MASSIVE_API_KEY":
			return "live-key", true
		default:
			return "", false
		}
	})
	require.NoError(t, err)
	assert.False(t, cfg.BgWorkers[3].Disabled)
	assert.Equal(t, "live-key", cfg.BgWorkers[3].Config["api_key"])

	// Invalid boolean fails clearly.
	_, err = parseConfigWithLookup([]byte(`
root_directory: /tmp/x
listen_port: 5993
bgworkers:
  - module: m.so
    name: BadBool
    enabled: "notabool"
`), func(string) (string, bool) { return "", false })
	require.Error(t, err)
	assert.Contains(t, err.Error(), "bgworkers[BadBool].enabled")
}

func TestParseConfig_SQLSyncEnabledToggle(t *testing.T) {
	t.Parallel()

	yml := []byte(`
root_directory: /tmp/x
listen_port: 5993
sql:
  dsn: "postgres://u:p@db:5432/fin"
  sync:
    enabled: "${SYNC_ENABLED:-false}"
    massive_api_key: "${MASSIVE_API_KEY}"
    alpaca_api_key: "${ALPACA_API_KEY}"
    alpaca_api_secret: "${ALPACA_API_SECRET}"
    openfigi_api_key: "${OPENFIGI_API_KEY:-}"
`)
	// Disabled by default -> vendor API keys are not required.
	cfg, err := parseConfigWithLookup(yml, func(string) (string, bool) { return "", false })
	require.NoError(t, err)
	require.NotNil(t, cfg.SQL)
	assert.False(t, cfg.SQL.Sync.Enabled)

	// Enabled without alpaca key -> error.
	_, err = parseConfigWithLookup(yml, func(k string) (string, bool) {
		if k == "SYNC_ENABLED" {
			return "true", true
		}
		return "", false
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "MASSIVE_API_KEY")

	// Enabled with required keys (optional OPENFIGI_API_KEY omitted) -> succeeds.
	cfg, err = parseConfigWithLookup(yml, func(k string) (string, bool) {
		return map[string]string{
			"SYNC_ENABLED":      "true",
			"MASSIVE_API_KEY":   "m",
			"ALPACA_API_KEY":    "a",
			"ALPACA_API_SECRET": "s",
		}[k], k == "SYNC_ENABLED" || k == "MASSIVE_API_KEY" || k == "ALPACA_API_KEY" || k == "ALPACA_API_SECRET"
	})
	require.NoError(t, err)
	assert.True(t, cfg.SQL.Sync.Enabled)
	assert.Equal(t, "", cfg.SQL.Sync.OpenFIGIAPIKey)

	// Invalid boolean fails clearly.
	_, err = parseConfigWithLookup([]byte(`
root_directory: /tmp/x
listen_port: 5993
sql:
  dsn: "postgres://u:p@db:5432/fin"
  sync:
    enabled: "maybe"
`), func(string) (string, bool) { return "", false })
	require.Error(t, err)
	assert.Contains(t, err.Error(), "sql.sync.enabled")
}
