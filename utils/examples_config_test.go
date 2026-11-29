package utils

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// The example replication configs must parse, so their documented keys are
// real.
func TestReplicationExampleConfigsParse(t *testing.T) {
	for _, name := range []string{"mkts-master.yml", "mkts-replica.yml"} {
		b, err := os.ReadFile(filepath.Join("..", "examples", "replication", name))
		require.NoError(t, err)
		_, err = ParseConfig(b)
		require.NoError(t, err, name)
	}
}

// The replica example reads the master's reference data as a replica.
func TestReplicaExampleReadsTheMastersReferenceData(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "examples", "replication", "mkts-replica.yml"))
	require.NoError(t, err)
	cfg, err := ParseConfig(b)
	require.NoError(t, err)
	require.NotNil(t, cfg.SQL)
	require.True(t, cfg.Replication.IsReplica())
	require.Contains(t, cfg.SQL.DSN, "//market_reader:")
	require.False(t, cfg.SQL.Sync.Enabled)
}

func TestMassiveExampleConfigParses(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "contrib", "massive", "mkts.example.yml"))
	require.NoError(t, err)
	_, err = ParseConfig(b)
	require.NoError(t, err)
}
