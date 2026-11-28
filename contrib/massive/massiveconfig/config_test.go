package massiveconfig

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEffectiveBackfillStart(t *testing.T) {
	t.Parallel()

	configStart := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	listingBefore := time.Date(2019, 6, 15, 0, 0, 0, 0, time.UTC)
	listingAfter := time.Date(2022, 3, 10, 0, 0, 0, 0, time.UTC)
	listingSame := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)

	tests := []struct {
		name        string
		configStart time.Time
		listingDate *time.Time
		expected    time.Time
	}{
		{
			name:        "nil listing date uses config start",
			configStart: configStart,
			listingDate: nil,
			expected:    configStart,
		},
		{
			name:        "listing date before config start uses config start",
			configStart: configStart,
			listingDate: &listingBefore,
			expected:    configStart,
		},
		{
			name:        "listing date after config start uses listing date",
			configStart: configStart,
			listingDate: &listingAfter,
			expected:    listingAfter,
		},
		{
			name:        "listing date same as config start uses config start",
			configStart: configStart,
			listingDate: &listingSame,
			expected:    configStart,
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			result := EffectiveBackfillStart(tt.configStart, tt.listingDate)
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestSymbolInfo(t *testing.T) {
	t.Parallel()

	// Test that SymbolInfo can hold symbols with and without dates and IDs.
	listingDate := time.Date(2021, 5, 1, 0, 0, 0, 0, time.UTC)

	symbolWithAll := SymbolInfo{
		Symbol:      "COIN",
		ID:          42,
		ListingDate: &listingDate,
	}

	symbolMinimal := SymbolInfo{
		Symbol: "AAPL",
	}

	assert.Equal(t, "COIN", symbolWithAll.Symbol)
	assert.Equal(t, int64(42), symbolWithAll.ID)
	assert.NotNil(t, symbolWithAll.ListingDate)
	assert.Equal(t, listingDate, *symbolWithAll.ListingDate)

	assert.Equal(t, "AAPL", symbolMinimal.Symbol)
	assert.Equal(t, int64(0), symbolMinimal.ID)
	assert.Nil(t, symbolMinimal.ListingDate)
}

func TestOrderedBackfillKeys(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input map[string]string
		want  []string
	}{
		{
			name:  "1Min before 1D (the clobbering case)",
			input: map[string]string{"1D": "2016-01-01", "1Min": "2025-06-01"},
			want:  []string{"1Min", "1D"},
		},
		{
			name: "ticks before bars, 1D-index last",
			input: map[string]string{
				"1D-index": "2020-01-01", "1D": "2016-01-01",
				"1Min": "2025-06-01", "trades": "2024-01-01", "quotes": "2024-01-01",
			},
			want: []string{"quotes", "trades", "1Min", "1D", "1D-index"},
		},
		{
			name:  "unknown keys sort last, alphabetically",
			input: map[string]string{"zebra": "2020-01-01", "1D": "2016-01-01", "alpha": "2020-01-01"},
			want:  []string{"1D", "alpha", "zebra"},
		},
		{
			name:  "empty",
			input: map[string]string{},
			want:  []string{},
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, OrderedBackfillKeys(tt.input))
		})
	}
}

// TestOrderedBackfillKeysIsDeterministic guards against a regression to raw map
// iteration, whose order Go randomizes per run.
func TestOrderedBackfillKeysIsDeterministic(t *testing.T) {
	t.Parallel()

	in := map[string]string{
		"1D": "2016-01-01", "1Min": "2025-06-01",
		"trades": "2024-01-01", "quotes": "2024-01-01", "1D-index": "2020-01-01",
	}
	first := OrderedBackfillKeys(in)
	for i := 0; i < 200; i++ {
		assert.Equal(t, first, OrderedBackfillKeys(in), "iteration %d diverged", i)
	}

	// 1Min must always precede 1D; this is the invariant that protects the
	// authoritative vendor daily bar from the ondiskagg 1Min->1D trigger.
	var iMin, iDay int
	for i, k := range first {
		switch k {
		case "1Min":
			iMin = i
		case "1D":
			iDay = i
		}
	}
	assert.Less(t, iMin, iDay, "1Min must be written before 1D")
}

func TestValidateConfigBackfillAdjusted(t *testing.T) {
	t.Parallel()

	yes, no := true, false

	err := ValidateConfig(&FetcherConfig{BackfillAdjusted: &yes})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "backfill_adjusted is removed")
	assert.Contains(t, err.Error(), "adjust('split')")

	assert.NoError(t, ValidateConfig(&FetcherConfig{BackfillAdjusted: &no}))
	assert.NoError(t, ValidateConfig(&FetcherConfig{}))
}

func TestSplitsSyncConfig(t *testing.T) {
	t.Parallel()

	c := FetcherConfig{}
	assert.True(t, c.SplitsSyncEnabled())
	h, m, err := c.SplitsSyncClock()
	require.NoError(t, err)
	assert.Equal(t, []int{3, 30}, []int{h, m})

	off := false
	c = FetcherConfig{SplitsSync: &off, SplitsSyncTime: "05:15"}
	assert.False(t, c.SplitsSyncEnabled())
	h, m, err = c.SplitsSyncClock()
	require.NoError(t, err)
	assert.Equal(t, []int{5, 15}, []int{h, m})

	err = ValidateConfig(&FetcherConfig{SplitsSyncTime: "25:00"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "splits_sync_time")
	assert.Error(t, ValidateConfig(&FetcherConfig{SplitsSyncTime: "3pm"}))
}
