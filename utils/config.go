package utils

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v2"

	"github.com/alpacahq/marketstore/v4/utils/log"
)

var InstanceConfig MktsConfig

func init() {
	InstanceConfig.Timezone = time.UTC
}

type ReplicationSetting struct {
	Enabled           bool
	TLSEnabled        bool
	CertFile          string
	KeyFile           string
	ListenPort        int
	MasterHost        string
	RetryInterval     time.Duration
	RetryBackoffCoeff int
	// MasterQueryHost is the master's MAIN gRPC address (e.g. "10.0.0.5:5995")
	// used by the replica's backfill client. Distinct from MasterHost (the
	// replication stream port). Empty disables backfill (live-only).
	MasterQueryHost string
	// ReconcileInterval is how often the replica re-pulls [watermark, now] for
	// every bucket to heal any gaps the best-effort live stream missed.
	ReconcileInterval time.Duration
	// BackfillParallelism bounds concurrent per-bucket backfill queries.
	BackfillParallelism int
	// BackfillLookback is the trailing window re-pulled on a DEEP reconcile,
	// healing master-side corrections to epochs at or below the watermark.
	// Re-pulling held data is harmless (idempotent by epoch) but is not free:
	// see DeepHealInterval.
	//
	// Note this window is NOT needed to heal gaps. The watermark is advanced
	// only by a successful backfill, never by the live stream, so the ordinary
	// [watermark+1, now] range already spans any stream outage.
	BackfillLookback time.Duration
	// DeepHealInterval is how often the lookback window is re-pulled. Ordinary
	// reconciles query [watermark+1, now]; only a deep pass subtracts the
	// lookback.
	//
	// This is the write-amplification knob: the replica rewrites its trailing
	// BackfillLookback of every fixed bucket once per DeepHealInterval, so the
	// amplification factor is BackfillLookback/DeepHealInterval. Setting it to
	// ReconcileInterval reproduces the pre-fix behaviour (24h/5m = 288x, which
	// cost ~7TB of writes per day on a ~11k-symbol replica).
	DeepHealInterval time.Duration

	// Replication log (master). The log keeps every committed transaction
	// group until it exceeds LogMaxBytes or an entry is older than LogMaxAge;
	// the newest HotTailBytes of it are also kept in memory.
	LogMaxBytes  int64
	LogMaxAge    time.Duration
	HotTailBytes int64
	// LedgerMaxAge is how long the master's change ledger remembers which
	// bucket ranges changed, for replicas offline past the log's retention.
	LedgerMaxAge time.Duration

	// Batched replay (replica). A batch closes at ReplayBatchMax entries,
	// ReplayBatchBytes, ReplayBatchCommands write commands, or ReplayBatchWait
	// after its first entry.
	ReplayBatchMax      int
	ReplayBatchBytes    int64
	ReplayBatchCommands int
	ReplayBatchWait     time.Duration
}

// SQLSetting is the top-level `sql:` section: the Postgres database that holds
// the reference data (package refdata). nil when the section is absent, which
// disables reference data.
type SQLSetting struct {
	DSN  string
	Sync SQLSyncSetting
}

// SQLSyncSetting configures the daily reference-data sync, which runs on the
// master only.
type SQLSyncSetting struct {
	Enabled bool
	// Time is the daily start, "HH:MM" in America/New_York.
	Time string
	// MinVendorFraction: a vendor list smaller than this share of the current
	// universe is treated as truncated, and the universe is left unchanged.
	MinVendorFraction float64
	MassiveAPIKey     string
	AlpacaAPIKey      string
	AlpacaAPISecret   string
	// OpenFIGIAPIKey is optional; it raises OpenFIGI's rate limit.
	OpenFIGIAPIKey string
}

const (
	defaultSQLSyncTime          = "01:30"
	defaultSQLMinVendorFraction = 0.9
)

type TriggerSetting struct {
	Module string
	On     string
	Config map[string]interface{}
	// SkipOnReplica, when true, prevents this trigger from loading on a replica
	// (an instance with master_host set). A replica already receives the
	// leader's trigger output via replication, so re-running a write-generating
	// trigger locally is redundant and can diverge. The on-disk aggregation
	// trigger is skipped on replicas regardless of this flag.
	SkipOnReplica bool
}

// IsReplica reports whether this instance is a read replica (i.e. a master_host
// is configured, which also disables the write API). Master/standalone
// instances return false.
func (r ReplicationSetting) IsReplica() bool { return r.MasterHost != "" }

type BgWorkerSetting struct {
	Module   string
	Name     string
	Disabled bool
	Config   map[string]interface{}
}

// AttrGroupConfig defines the schema template for an attribute group.
// When a bucket is created with a matching attrgroup name, this schema
// is used as the default. Columns defined here will use the configured types,
// while extra columns from feeders will use their inferred types.
type AttrGroupConfig struct {
	Columns    map[string]string // column name -> type string (e.g., "float32", "int64")
	RecordType string            // "fixed" or "variable", defaults to "fixed"
}

// GetColumns returns the column name to type mapping.
func (c *AttrGroupConfig) GetColumns() map[string]string {
	return c.Columns
}

// GetRecordType returns the record type string.
func (c *AttrGroupConfig) GetRecordType() string {
	return c.RecordType
}

type MktsConfig struct {
	// RootDirectory is the absolute path to the data directory
	RootDirectory      string
	ListenURL          string
	GRPCListenURL      string
	GRPCMaxSendMsgSize int // in bytes
	GRPCMaxRecvMsgSize int // in bytes
	UtilitiesURL       string
	// RESTAllowedOrigins is the CORS allow-list for the REST API. Empty
	// means no CORS headers are emitted and the API is same-origin only.
	// The literal "*" allows any origin.
	RESTAllowedOrigins []string
	Timezone           *time.Location
	StopGracePeriod    time.Duration
	WALRotateInterval  int
	// WALSyncInterval is how often the background flusher drains the write
	// channel to the WAL and fsyncs it. It bounds how much recently written
	// data a crash can lose, and each tick costs an fsync, so it trades
	// durability directly against CPU and IOPS.
	WALSyncInterval            time.Duration
	DisableVariableCompression bool
	InitCatalog                bool
	InitWALCache               bool
	BackgroundSync             bool
	WALBypass                  bool
	// NoBackfill disables automatic backfill on startup for background workers
	// like massive. Set via --no-backfill CLI flag.
	NoBackfill     bool
	StartTime      time.Time
	Replication    ReplicationSetting
	SQL            *SQLSetting
	Triggers       []*TriggerSetting
	BgWorkers      []*BgWorkerSetting
	AttrGroupTypes map[string]*AttrGroupConfig // attrgroup name -> schema config
}

const (
	// 2^20 = 1048576.
	megabyteToByte                     = 1 << 20
	defaultReplicationMasterListenPort = 5996
	defaultWALRotateInterval           = 5 // * DiskRefreshInterval
	defaultWALSyncInterval             = 500 * time.Millisecond
)

func NewDefaultConfig(rootDir string) *MktsConfig {
	return &MktsConfig{
		RootDirectory:              rootDir,
		ListenURL:                  "",
		GRPCListenURL:              "",
		GRPCMaxSendMsgSize:         1024 * megabyteToByte, // 1024MB
		GRPCMaxRecvMsgSize:         1024 * megabyteToByte, // 1024MB
		UtilitiesURL:               "",
		Timezone:                   time.UTC,
		StopGracePeriod:            5 * time.Second,
		WALRotateInterval:          defaultWALRotateInterval,
		WALSyncInterval:            defaultWALSyncInterval,
		DisableVariableCompression: false,
		InitCatalog:                true,
		InitWALCache:               true,
		BackgroundSync:             true,
		WALBypass:                  false,
		StartTime:                  time.Now(),
		Replication: ReplicationSetting{
			Enabled:    false,
			TLSEnabled: false,
			CertFile:   "",
			KeyFile:    "",
			ListenPort: defaultReplicationMasterListenPort,
			MasterHost: "",
			// default retry intervals are 10s -> 20s -> 40s -> ...
			RetryInterval:       10 * time.Second,
			RetryBackoffCoeff:   2,
			ReconcileInterval:   5 * time.Minute,
			BackfillParallelism: 8,
			BackfillLookback:    24 * time.Hour,
			DeepHealInterval:    24 * time.Hour,
			LogMaxBytes:         20 << 30,
			LogMaxAge:           48 * time.Hour,
			HotTailBytes:        256 << 20,
			LedgerMaxAge:        30 * 24 * time.Hour,
			ReplayBatchMax:      1000,
			ReplayBatchBytes:    64 << 20,
			ReplayBatchCommands: 250000,
			ReplayBatchWait:     50 * time.Millisecond,
		},
		Triggers:       nil,
		BgWorkers:      nil,
		AttrGroupTypes: make(map[string]*AttrGroupConfig),
	}
}

type aux struct {
	// RootDirectory can be either a relative or absolute path
	RootDirectory              string   `yaml:"root_directory"`
	ListenHost                 string   `yaml:"listen_host"`
	ListenPort                 string   `yaml:"listen_port"`
	GRPCListenPort             string   `yaml:"grpc_listen_port"`
	GRPCMaxSendMsgSize         int      `yaml:"grpc_max_send_msg_size"` // in MB
	GRPCMaxRecvMsgSize         int      `yaml:"grpc_max_recv_msg_size"` // in MB
	UtilitiesURL               string   `yaml:"utilities_url"`
	RESTAllowedOrigins         []string `yaml:"rest_allowed_origins"`
	Timezone                   string   `yaml:"timezone"`
	LogLevel                   string   `yaml:"log_level"`
	StopGracePeriod            int      `yaml:"stop_grace_period"`
	WALRotateInterval          int      `yaml:"wal_rotate_interval"`
	WALSyncInterval            string   `yaml:"wal_sync_interval"`
	DisableVariableCompression string   `yaml:"disable_variable_compression"`
	InitCatalog                string   `yaml:"init_catalog"`
	InitWALCache               string   `yaml:"init_wal_cache"`
	BackgroundSync             string   `yaml:"background_sync"`
	WALBypass                  string   `yaml:"wal_bypass"`
	Replication                struct {
		Enabled    bool   `yaml:"enabled"`
		TLSEnabled bool   `yaml:"tls_enabled"`
		CertFile   string `yaml:"cert_file"`
		KeyFile    string `yaml:"key_file"`
		// ListenPort is used for the replication protocol by the master instance
		ListenPort          int           `yaml:"listen_port"`
		MasterHost          string        `yaml:"master_host"`
		RetryInterval       time.Duration `yaml:"retry_interval"`
		RetryBackoffCoeff   int           `yaml:"retry_backoff_coeff"`
		MasterQueryHost     string        `yaml:"master_query_host"`
		ReconcileInterval   time.Duration `yaml:"reconcile_interval"`
		BackfillParallelism int           `yaml:"backfill_parallelism"`
		BackfillLookback    time.Duration `yaml:"backfill_lookback"`
		DeepHealInterval    time.Duration `yaml:"deep_heal_interval"`
		LogMaxBytes         string        `yaml:"log_max_bytes"`
		LogMaxAge           time.Duration `yaml:"log_max_age"`
		HotTailBytes        string        `yaml:"hot_tail_bytes"`
		LedgerMaxAge        time.Duration `yaml:"ledger_max_age"`
		ReplayBatchMax      int           `yaml:"replay_batch_max"`
		ReplayBatchBytes    string        `yaml:"replay_batch_bytes"`
		ReplayBatchCommands int           `yaml:"replay_batch_commands"`
		ReplayBatchWait     time.Duration `yaml:"replay_batch_wait"`
	} `yaml:"replication"`
	SQL *struct {
		DSN  string `yaml:"dsn"`
		Sync struct {
			Enabled           string   `yaml:"enabled"`
			Time              string   `yaml:"time"`
			MinVendorFraction *float64 `yaml:"min_vendor_fraction"`
			MassiveAPIKey     string   `yaml:"massive_api_key"`
			AlpacaAPIKey      string   `yaml:"alpaca_api_key"`
			AlpacaAPISecret   string   `yaml:"alpaca_api_secret"`
			OpenFIGIAPIKey    string   `yaml:"openfigi_api_key"`
		} `yaml:"sync"`
	} `yaml:"sql"`
	Triggers []struct {
		Module        string                 `yaml:"module"`
		On            string                 `yaml:"on"`
		Config        map[string]interface{} `yaml:"config"`
		SkipOnReplica bool                   `yaml:"skip_on_replica"`
	} `yaml:"triggers"`
	BgWorkers []struct {
		Module  string                 `yaml:"module"`
		Name    string                 `yaml:"name"`
		Enabled string                 `yaml:"enabled"`
		Config  map[string]interface{} `yaml:"config"`
	} `yaml:"bgworkers"`
	AttrGroupTypes map[string]struct {
		Columns    map[string]string `yaml:"columns"`
		RecordType string            `yaml:"record_type"`
	} `yaml:"attrgroup_types"`
}

var configEnvPattern = regexp.MustCompile(`\$\$\{([A-Za-z_][A-Za-z0-9_]*(?::-[^}]*)?)\}|\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-([^}]*))?\}`)

func expandEnvString(s string, lookup func(string) (string, bool)) (string, error) {
	if !strings.Contains(s, "$") {
		return s, nil
	}
	var missingErr error
	out := configEnvPattern.ReplaceAllStringFunc(s, func(match string) string {
		if missingErr != nil {
			return match
		}
		if strings.HasPrefix(match, "$${") {
			return match[1:]
		}
		sub := configEnvPattern.FindStringSubmatch(match)
		name := sub[2]
		hasDefault := strings.HasPrefix(match[2+len(name):], ":-")
		val, ok := lookup(name)
		if hasDefault {
			if ok && val != "" {
				return val
			}
			return sub[3]
		}
		if !ok {
			missingErr = fmt.Errorf("config references unset environment variable %q", name)
			return match
		}
		return val
	})
	if missingErr != nil {
		return "", missingErr
	}
	return out, nil
}

func parseBoolFlag(field, raw string, defaultVal bool) (bool, error) {
	if raw == "" {
		return defaultVal, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s: invalid boolean %q: %w", field, raw, err)
	}
	return v, nil
}

func expandAny(v interface{}, lookup func(string) (string, bool)) (interface{}, error) {
	switch x := v.(type) {
	case string:
		return expandEnvString(x, lookup)
	case []interface{}:
		out := make([]interface{}, len(x))
		for i, item := range x {
			expanded, err := expandAny(item, lookup)
			if err != nil {
				return nil, err
			}
			out[i] = expanded
		}
		return out, nil
	case map[string]interface{}:
		out := make(map[string]interface{}, len(x))
		for k, val := range x {
			expanded, err := expandAny(val, lookup)
			if err != nil {
				return nil, err
			}
			out[k] = expanded
		}
		return out, nil
	case map[interface{}]interface{}:
		out := make(map[interface{}]interface{}, len(x))
		for k, val := range x {
			expanded, err := expandAny(val, lookup)
			if err != nil {
				return nil, err
			}
			out[k] = expanded
		}
		return out, nil
	default:
		return v, nil
	}
}

func expandAuxEnv(a *aux, lookup func(string) (string, bool)) error {
	strFields := []*string{
		&a.RootDirectory,
		&a.ListenHost,
		&a.ListenPort,
		&a.GRPCListenPort,
		&a.UtilitiesURL,
		&a.Timezone,
		&a.Replication.CertFile,
		&a.Replication.KeyFile,
		&a.Replication.MasterHost,
		&a.Replication.MasterQueryHost,
	}
	for i := range a.RESTAllowedOrigins {
		strFields = append(strFields, &a.RESTAllowedOrigins[i])
	}
	if a.SQL != nil {
		for _, ptr := range []*string{&a.SQL.DSN, &a.SQL.Sync.Time, &a.SQL.Sync.Enabled} {
			expanded, err := expandEnvString(*ptr, lookup)
			if err != nil {
				return err
			}
			*ptr = expanded
		}
		syncEnabled, err := parseBoolFlag("sql.sync.enabled", a.SQL.Sync.Enabled, false)
		if err != nil {
			return err
		}
		if syncEnabled {
			strFields = append(strFields,
				&a.SQL.Sync.MassiveAPIKey,
				&a.SQL.Sync.AlpacaAPIKey,
				&a.SQL.Sync.AlpacaAPISecret,
				&a.SQL.Sync.OpenFIGIAPIKey,
			)
		}
	}
	for _, ptr := range strFields {
		expanded, err := expandEnvString(*ptr, lookup)
		if err != nil {
			return err
		}
		*ptr = expanded
	}
	for i := range a.Triggers {
		if a.Triggers[i].Config != nil {
			expanded, err := expandAny(a.Triggers[i].Config, lookup)
			if err != nil {
				return err
			}
			a.Triggers[i].Config = expanded.(map[string]interface{})
		}
	}
	for i := range a.BgWorkers {
		expandedEnabled, err := expandEnvString(a.BgWorkers[i].Enabled, lookup)
		if err != nil {
			return err
		}
		a.BgWorkers[i].Enabled = expandedEnabled
		enabled, err := parseBoolFlag(fmt.Sprintf("bgworkers[%s].enabled", a.BgWorkers[i].Name), a.BgWorkers[i].Enabled, true)
		if err != nil {
			return err
		}
		if enabled && a.BgWorkers[i].Config != nil {
			expanded, err := expandAny(a.BgWorkers[i].Config, lookup)
			if err != nil {
				return err
			}
			a.BgWorkers[i].Config = expanded.(map[string]interface{})
		}
	}
	return nil
}

func ParseConfig(data []byte) (*MktsConfig, error) {
	return parseConfigWithLookup(data, os.LookupEnv)
}

func parseConfigWithLookup(data []byte, lookup func(string) (string, bool)) (*MktsConfig, error) {
	var a aux
	if err := yaml.Unmarshal(data, &a); err != nil {
		return nil, err
	}
	if err := expandAuxEnv(&a, lookup); err != nil {
		return nil, err
	}

	absoluteRootDir, err := filepath.Abs(filepath.Clean(a.RootDirectory))
	if a.RootDirectory == "" || err != nil {
		return nil, fmt.Errorf("invalid root directory. rootDir=%s: %w", a.RootDirectory, err)
	}
	m := NewDefaultConfig(absoluteRootDir)

	if a.ListenPort == "" {
		return nil, errors.New("invalid listen port. Listen port can't be empty")
	}

	// GRPC is optional for now
	// if aux.GRPCListenPort == "" {
	// 	log.Error("Invalid GRPC listen port.")
	// 	return errors.New("Invalid GRPC listen port.")
	// }
	const (
		recommendedMinGRPCSendMsgSize = 64
		recommendedMinGRPCRecvMsgSize = 64
	)
	if a.GRPCMaxSendMsgSize != 0 {
		m.GRPCMaxSendMsgSize = a.GRPCMaxSendMsgSize * megabyteToByte
		if a.GRPCMaxSendMsgSize < recommendedMinGRPCSendMsgSize {
			log.Warn("WARNING: Low grpc_max_send_msg_size: %dMB (recommend at least 64MB)", a.GRPCMaxSendMsgSize)
		}
	}

	if a.GRPCMaxRecvMsgSize != 0 {
		m.GRPCMaxRecvMsgSize = a.GRPCMaxRecvMsgSize * megabyteToByte
		if a.GRPCMaxRecvMsgSize < recommendedMinGRPCRecvMsgSize {
			log.Warn("WARNING: Low grpc_max_recv_msg_size: %dMB (recommend at least 64MB)", a.GRPCMaxRecvMsgSize)
		}
	}

	// Giving "" to LoadLocation will be UTC anyway, which is our default too.
	m.Timezone, err = time.LoadLocation(a.Timezone)
	if err != nil {
		return nil, fmt.Errorf("invalid timezone:%s", a.Timezone)
	}

	if a.WALRotateInterval != 0 {
		m.WALRotateInterval = a.WALRotateInterval
	}

	if a.WALSyncInterval != "" {
		m.WALSyncInterval, err = time.ParseDuration(a.WALSyncInterval)
		if err != nil {
			return nil, fmt.Errorf("invalid wal_sync_interval %q: %w", a.WALSyncInterval, err)
		}
		if m.WALSyncInterval <= 0 {
			return nil, fmt.Errorf("wal_sync_interval must be positive, got %q", a.WALSyncInterval)
		}
	}

	if a.LogLevel != "" {
		switch strings.ToLower(a.LogLevel) {
		case "fatal":
			log.SetLevel(log.FATAL)
		case "error":
			log.SetLevel(log.ERROR)
		case "warning":
			log.SetLevel(log.WARNING)
		case "debug":
			log.SetLevel(log.DEBUG)
		default: // case "info":
			log.SetLevel(log.INFO)
		}
	}

	if a.StopGracePeriod > 0 {
		m.StopGracePeriod = time.Duration(a.StopGracePeriod) * time.Second
	}

	if a.DisableVariableCompression != "" {
		m.DisableVariableCompression, err = strconv.ParseBool(a.DisableVariableCompression)
		if err != nil {
			return nil, fmt.Errorf("invalid value for DisableVariableCompression: %w", err)
		}
	}

	if a.InitCatalog != "" {
		m.InitCatalog, err = strconv.ParseBool(a.InitCatalog)
		if err != nil {
			return nil, fmt.Errorf("invalid value for InitCatalog: %w", err)
		}
	}

	if a.InitWALCache != "" {
		m.InitWALCache, err = strconv.ParseBool(a.InitWALCache)
		if err != nil {
			return nil, fmt.Errorf("invalid value for InitWALCache: %w", err)
		}
	}

	if a.BackgroundSync != "" {
		m.BackgroundSync, err = strconv.ParseBool(a.BackgroundSync)
		if err != nil {
			return nil, fmt.Errorf("invalid value for BackgroundSync: %w", err)
		}
	}

	if a.WALBypass != "" {
		m.WALBypass, err = strconv.ParseBool(a.WALBypass)
		if err != nil {
			return nil, fmt.Errorf("invalid value for WALBypass: %w", err)
		}
	}

	if a.Replication.ListenPort != 0 {
		m.Replication.ListenPort = a.Replication.ListenPort
	}

	m.Replication.Enabled = a.Replication.Enabled
	m.Replication.TLSEnabled = a.Replication.TLSEnabled
	m.Replication.CertFile = a.Replication.CertFile
	m.Replication.KeyFile = a.Replication.KeyFile
	m.Replication.MasterHost = a.Replication.MasterHost
	if a.Replication.RetryInterval != 0 {
		m.Replication.RetryInterval = a.Replication.RetryInterval
	}

	if a.Replication.RetryBackoffCoeff != 0 {
		m.Replication.RetryBackoffCoeff = a.Replication.RetryBackoffCoeff
	}

	m.Replication.MasterQueryHost = a.Replication.MasterQueryHost
	if a.Replication.ReconcileInterval != 0 {
		m.Replication.ReconcileInterval = a.Replication.ReconcileInterval
	}
	if a.Replication.BackfillParallelism != 0 {
		m.Replication.BackfillParallelism = a.Replication.BackfillParallelism
	}
	if a.Replication.BackfillLookback != 0 {
		m.Replication.BackfillLookback = a.Replication.BackfillLookback
	}
	if a.Replication.DeepHealInterval != 0 {
		m.Replication.DeepHealInterval = a.Replication.DeepHealInterval
	}
	if err := parseReplicationLogSettings(&m.Replication, &a); err != nil {
		return nil, err
	}

	m.ListenURL = fmt.Sprintf("%v:%v", a.ListenHost, a.ListenPort)
	if a.GRPCListenPort != "" {
		m.GRPCListenURL = fmt.Sprintf("%v:%v", a.ListenHost, a.GRPCListenPort)
	}
	m.UtilitiesURL = a.UtilitiesURL
	m.RESTAllowedOrigins = a.RESTAllowedOrigins

	for _, trig := range a.Triggers {
		triggerSetting := &TriggerSetting{
			Module:        trig.Module,
			On:            trig.On,
			Config:        trig.Config,
			SkipOnReplica: trig.SkipOnReplica,
		}
		m.Triggers = append(m.Triggers, triggerSetting)
	}

	sql, err := parseSQLSetting(&a)
	if err != nil {
		return nil, err
	}
	m.SQL = sql

	for _, bg := range a.BgWorkers {
		if err := checkRemovedSQLKeys(bg.Name, bg.Config); err != nil {
			return nil, err
		}
		enabled, err := parseBoolFlag(fmt.Sprintf("bgworkers[%s].enabled", bg.Name), bg.Enabled, true)
		if err != nil {
			return nil, err
		}
		bgWorkerSetting := &BgWorkerSetting{
			Module:   bg.Module,
			Name:     bg.Name,
			Disabled: !enabled,
			Config:   bg.Config,
		}
		m.BgWorkers = append(m.BgWorkers, bgWorkerSetting)
	}

	// Parse and validate attrgroup_types
	for name, agCfg := range a.AttrGroupTypes {
		if len(agCfg.Columns) == 0 {
			return nil, fmt.Errorf("attrgroup_types[%s]: must define at least one column", name)
		}

		// Validate column types
		for colName, colType := range agCfg.Columns {
			if !isValidElementTypeName(colType) {
				return nil, fmt.Errorf("attrgroup_types[%s].columns[%s]: invalid type %q", name, colName, colType)
			}
		}

		// Validate record type
		recordType := agCfg.RecordType
		if recordType == "" {
			recordType = "fixed" // default
		}
		recordType = strings.ToLower(recordType)
		if recordType != "fixed" && recordType != "variable" {
			return nil, fmt.Errorf("attrgroup_types[%s].record_type: must be 'fixed' or 'variable', got %q", name, agCfg.RecordType)
		}

		// A variable-length record stores its sub-second offset inside the
		// variable record index, not as a column, so writers strip
		// "Nanoseconds" from every incoming ColumnSeries. A bucket header that
		// lists it can therefore never be satisfied by any write, and on a
		// replica the resulting error is non-retryable and permanently kills
		// the replication stream. Reject it here so the mistake surfaces at
		// startup, naming the attrgroup, rather than as a column-count
		// mismatch during replay much later.
		if recordType == "variable" {
			for colName := range agCfg.Columns {
				if strings.EqualFold(colName, "Nanoseconds") {
					return nil, fmt.Errorf(
						"attrgroup_types[%s].columns[%s]: a variable-length record must not define a "+
							"%q column; the sub-second offset is stored in the record index. Remove the column",
						name, colName, colName)
				}
			}
		}

		m.AttrGroupTypes[name] = &AttrGroupConfig{
			Columns:    agCfg.Columns,
			RecordType: recordType,
		}
	}

	return m, nil
}

// validElementTypeNames contains all valid type names for column definitions.
// This must match the names in utils/io/datatypes.go attributeMap.
var validElementTypeNames = map[string]bool{
	"float32":  true,
	"int32":    true,
	"float64":  true,
	"int64":    true,
	"byte":     true,
	"bool":     true,
	"int16":    true,
	"uint8":    true,
	"uint16":   true,
	"uint32":   true,
	"uint64":   true,
	"string16": true,
}

// isValidElementTypeName checks if a type name is valid for column definitions.
func isValidElementTypeName(name string) bool {
	return validElementTypeNames[strings.ToLower(name)]
}

// parseReplicationLogSettings applies the replication log, ledger and batched
// replay keys. Omitted (zero) keys keep their defaults; negative ones are
// rejected.
func parseReplicationLogSettings(r *ReplicationSetting, a *aux) error {
	sizes := []struct {
		key string
		raw string
		dst *int64
	}{
		{"log_max_bytes", a.Replication.LogMaxBytes, &r.LogMaxBytes},
		{"hot_tail_bytes", a.Replication.HotTailBytes, &r.HotTailBytes},
		{"replay_batch_bytes", a.Replication.ReplayBatchBytes, &r.ReplayBatchBytes},
	}
	for _, sz := range sizes {
		if sz.raw == "" {
			continue
		}
		n, err := ParseByteSize(sz.raw)
		if err != nil {
			return fmt.Errorf("replication.%s: %w", sz.key, err)
		}
		if n > 0 {
			*sz.dst = n
		}
	}
	durations := []struct {
		key string
		v   time.Duration
		dst *time.Duration
	}{
		{"log_max_age", a.Replication.LogMaxAge, &r.LogMaxAge},
		{"ledger_max_age", a.Replication.LedgerMaxAge, &r.LedgerMaxAge},
		{"replay_batch_wait", a.Replication.ReplayBatchWait, &r.ReplayBatchWait},
	}
	for _, d := range durations {
		if d.v < 0 {
			return fmt.Errorf("replication.%s must not be negative, got %v", d.key, d.v)
		}
		if d.v > 0 {
			*d.dst = d.v
		}
	}
	counts := []struct {
		key string
		v   int
		dst *int
	}{
		{"replay_batch_max", a.Replication.ReplayBatchMax, &r.ReplayBatchMax},
		{"replay_batch_commands", a.Replication.ReplayBatchCommands, &r.ReplayBatchCommands},
	}
	for _, c := range counts {
		if c.v < 0 {
			return fmt.Errorf("replication.%s must not be negative, got %d", c.key, c.v)
		}
		if c.v > 0 {
			*c.dst = c.v
		}
	}
	if r.LedgerMaxAge < r.LogMaxAge {
		return fmt.Errorf("replication.ledger_max_age (%v) must be at least log_max_age (%v): the ledger"+
			" heals replicas that fell past the log", r.LedgerMaxAge, r.LogMaxAge)
	}
	return nil
}

// ParseByteSize parses a byte count: a plain integer, or a number with a
// binary unit (KiB, MiB, GiB, TiB; "B" is optional), e.g. "20GiB", "256MiB".
func ParseByteSize(s string) (int64, error) {
	t := strings.TrimSpace(s)
	units := []struct {
		suffix string
		mult   int64
	}{{"TiB", 1 << 40}, {"GiB", 1 << 30}, {"MiB", 1 << 20}, {"KiB", 1 << 10}, {"B", 1}}
	mult := int64(1)
	for _, u := range units {
		if strings.HasSuffix(t, u.suffix) {
			t, mult = strings.TrimSpace(strings.TrimSuffix(t, u.suffix)), u.mult
			break
		}
	}
	n, err := strconv.ParseInt(t, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid byte size %q (use bytes or KiB/MiB/GiB/TiB)", s)
	}
	if n < 0 {
		return 0, fmt.Errorf("byte size %q must not be negative", s)
	}
	if n > (1<<63-1)/mult {
		return 0, fmt.Errorf("byte size %q is too large", s)
	}
	return n * mult, nil
}

func parseSQLSetting(a *aux) (*SQLSetting, error) {
	if a.SQL == nil {
		return nil, nil
	}
	if a.SQL.DSN == "" {
		return nil, fmt.Errorf("sql.dsn: required when the sql section is present")
	}
	in := a.SQL.Sync
	syncEnabled, err := parseBoolFlag("sql.sync.enabled", in.Enabled, false)
	if err != nil {
		return nil, err
	}
	out := &SQLSetting{DSN: a.SQL.DSN, Sync: SQLSyncSetting{
		Enabled:           syncEnabled,
		Time:              in.Time,
		MinVendorFraction: defaultSQLMinVendorFraction,
		MassiveAPIKey:     in.MassiveAPIKey,
		AlpacaAPIKey:      in.AlpacaAPIKey,
		AlpacaAPISecret:   in.AlpacaAPISecret,
		OpenFIGIAPIKey:    in.OpenFIGIAPIKey,
	}}
	if out.Sync.Time == "" {
		out.Sync.Time = defaultSQLSyncTime
	}
	if _, err := time.Parse("15:04", out.Sync.Time); err != nil {
		return nil, fmt.Errorf("sql.sync.time: want HH:MM (America/New_York), got %q", out.Sync.Time)
	}
	if in.MinVendorFraction != nil {
		out.Sync.MinVendorFraction = *in.MinVendorFraction
	}
	if f := out.Sync.MinVendorFraction; f <= 0 || f > 1 {
		return nil, fmt.Errorf("sql.sync.min_vendor_fraction: want a share in (0, 1], got %v", f)
	}
	if out.Sync.Enabled {
		for key, v := range map[string]string{
			"massive_api_key":   out.Sync.MassiveAPIKey,
			"alpaca_api_key":    out.Sync.AlpacaAPIKey,
			"alpaca_api_secret": out.Sync.AlpacaAPISecret,
		} {
			if v == "" {
				return nil, fmt.Errorf("sql.sync.%s: required when sql.sync.enabled is true", key)
			}
		}
	}
	return out, nil
}

// removedSQLKeys are plugin config keys that held Postgres DSNs or SQL before
// the top-level sql: section (refdata) replaced them.
var removedSQLKeys = map[string]string{
	"symbols_dsn":   "the universe is read from the top-level sql: section",
	"symbols_query": "the universe is read from the top-level sql: section (market.universe)",
	"sync_queries":  "backfill coverage is recorded through the top-level sql: section",
}

// checkRemovedSQLKeys fails on the removed keys, naming the key and its
// replacement: the massive plugin's symbols_dsn, symbols_query and
// sync_queries, and dsn or query in any strategy_config entry (the sector and
// industry aggregates).
func checkRemovedSQLKeys(worker string, config map[string]interface{}) error {
	for key, why := range removedSQLKeys {
		if _, ok := config[key]; ok {
			return fmt.Errorf("bgworkers[%s].config.%s is removed: %s; delete the key and configure sql.dsn",
				worker, key, why)
		}
	}
	strategies, ok := asStringMap(config["strategy_config"])
	if !ok {
		return nil
	}
	for name, raw := range strategies {
		sc, ok := asStringMap(raw)
		if !ok {
			continue
		}
		for _, key := range []string{"dsn", "query"} {
			if _, ok := sc[key]; ok {
				return fmt.Errorf("bgworkers[%s].config.strategy_config.%s.%s is removed: "+
					"sectors and industries are read from the top-level sql: section; delete the key and configure sql.dsn",
					worker, name, key)
			}
		}
	}
	return nil
}

// asStringMap reads a YAML mapping. yaml.v2 decodes nested mappings as
// map[interface{}]interface{}.
func asStringMap(v interface{}) (map[string]interface{}, bool) {
	switch m := v.(type) {
	case map[string]interface{}:
		return m, true
	case map[interface{}]interface{}:
		out := make(map[string]interface{}, len(m))
		for k, val := range m {
			out[fmt.Sprint(k)] = val
		}
		return out, true
	default:
		return nil, false
	}
}
