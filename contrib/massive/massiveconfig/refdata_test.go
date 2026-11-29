package massiveconfig_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alpacahq/marketstore/v4/contrib/massive/massiveconfig"
	"github.com/alpacahq/marketstore/v4/refdata/refdatatest"
	"github.com/alpacahq/marketstore/v4/utils"
)

func TestOpenRefdataWithoutASQLSection(t *testing.T) {
	s, err := massiveconfig.OpenRefdata(context.Background(), &utils.MktsConfig{})
	require.NoError(t, err)
	assert.Nil(t, s, "no reference data: the tools use their static symbols")
}

func TestOpenRefdataReadsTheUniverseAsSymbols(t *testing.T) {
	dsn := refdatatest.NewMigratedDatabase(t)
	_, err := refdatatest.Open(t, dsn).Exec(`
		INSERT INTO market.exchange (id, abbrev, name) VALUES (1, 'NYSE', 'New York Stock Exchange');
		INSERT INTO market.market (id, abbrev, name, country_id, exchange_id)
			SELECT 1, 'NYSE', 'NYSE', id, 1 FROM market.country WHERE iso_code = 'US';
		INSERT INTO market.security (id, kind, name, in_universe, market_id, first_listed) VALUES
			(7, 'equity', 'Coinbase', true, 1, '2021-04-14');
		INSERT INTO market.security_listing (security_id, ticker) VALUES (7, 'COIN');`)
	require.NoError(t, err)

	s, err := massiveconfig.OpenRefdata(context.Background(), &utils.MktsConfig{SQL: &utils.SQLSetting{DSN: dsn}})
	require.NoError(t, err)
	require.NotNil(t, s)
	defer s.Close()
	infos, err := massiveconfig.UniverseSymbols(s)
	require.NoError(t, err)
	require.Len(t, infos, 1)
	assert.Equal(t, "COIN", infos[0].Symbol)
	assert.Equal(t, int64(7), infos[0].ID, "the security id keys coverage")
	require.NotNil(t, infos[0].ListingDate)
	assert.Equal(t, "2021-04-14", infos[0].ListingDate.Format("2006-01-02"))
}
