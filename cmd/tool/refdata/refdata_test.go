package refdata

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alpacahq/marketstore/v4/refdata"
)

// goose stores the applied time without a zone; pgx reads it as UTC. Printing
// it as UTC labelled the server's local time as Z (taichi, America/Denver).
func TestStatusPrintsTheServersWallClockWithoutAZone(t *testing.T) {
	var out bytes.Buffer
	require.NoError(t, printStatus(&out, []refdata.Version{
		{Version: 1, Name: "00001_adopt.go", Applied: true, AppliedAt: time.Date(2026, 11, 28, 18, 19, 50, 0, time.UTC)},
		{Version: 5, Name: "00005_next.sql"},
	}))
	assert.Contains(t, out.String(), "applied 2026-11-28 18:19:50\n")
	assert.NotContains(t, out.String(), "Z\n")
	assert.Contains(t, out.String(), "00005_next.sql")
	assert.Contains(t, out.String(), "pending")
}
