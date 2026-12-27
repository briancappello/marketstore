package metrics_test

import (
	"os"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/alpacahq/marketstore/v4/metrics"
)

type mockMetricsSetter struct {
	mu    sync.Mutex
	value float64
}

func (m *mockMetricsSetter) Set(v float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.value = v
}

func (m *mockMetricsSetter) get() float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.value
}

type testCase struct {
	setFilesFunc func(tt testCase, rootDir string) error
}

func TestStartDiskUsageMonitor(t *testing.T) {
	t.Parallel()
	tests := map[string]testCase{
		"ok/ when some small bytes are written, only 1 blocksize is actually used and monitored as a diskUsage metric" +
			" regardless of the allocated filesize": {
			setFilesFunc: func(tt testCase, rootDir string) error {
				fileName := rootDir + "/example"
				fp, err := os.OpenFile(fileName, os.O_CREATE|os.O_RDWR, 0o600)
				assert.Nil(t, err)

				// truncate => allocate the filesize, writeBuffer => write actual data
				assert.Nil(t, fp.Truncate(1024*256))
				assert.Nil(t, writeBuffer(fp, 300))
				return nil
			},
		},
	}
	for name := range tests {
		tt := tests[name]
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// --- given ---
			rootDir := t.TempDir()
			err := tt.setFilesFunc(tt, rootDir)
			assert.Nil(t, err)
			m := mockMetricsSetter{}

			// --- when ---
			go metrics.StartDiskUsageMonitor(&m, rootDir, 10*time.Millisecond)
			time.Sleep(100 * time.Millisecond)

			// --- then ---
			got := m.get()
			assert.Greater(t, got, float64(0))
			assert.Less(t, got, float64(1024*256))
		})
	}
}

func writeBuffer(fp *os.File, size int) error {
	// fill bytes
	b := make([]byte, size)
	for i := 0; i < size; i++ {
		b[i] = 1
	}

	if _, err := fp.WriteAt(b, 0); err != nil {
		return err
	}

	return nil
}
