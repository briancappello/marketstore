package frontend_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alpacahq/marketstore/v4/executor"
	"github.com/alpacahq/marketstore/v4/frontend"
	"github.com/alpacahq/marketstore/v4/proto"
	"github.com/alpacahq/marketstore/v4/sqlparser"
	"github.com/alpacahq/marketstore/v4/utils/io"
)

// grpcWriteRequest is a write of USDJPY's first 10 1Min bars, renamed to
// symbol, built from a query like a client would.
func grpcWriteRequest(t *testing.T, service *frontend.DataService, symbol string) *proto.MultiWriteRequest {
	t.Helper()
	var resp frontend.MultiQueryResponse
	require.NoError(t, service.Query(nil, &frontend.MultiQueryRequest{Requests: []frontend.QueryRequest{
		frontend.NewQueryRequestBuilder("USDJPY/1Min/OHLC").LimitRecordCount(10).End(),
	}}, &resp))
	nmds := resp.Responses[0].Result
	si, li := map[string]int{}, map[string]int{}
	for key, start := range nmds.StartIndex {
		tbk := io.NewTimeBucketKeyFromString(key)
		tbk.SetItemInCategory("Symbol", symbol)
		si[tbk.String()] = start
		li[tbk.String()] = nmds.Lengths[key]
	}
	nmds.StartIndex, nmds.Lengths = si, li
	return &proto.MultiWriteRequest{Requests: []*proto.WriteRequest{{Data: frontend.ToProtoNumpyMultiDataSet(nmds)}}}
}

func bars(t *testing.T, service *frontend.DataService, symbol string) int {
	t.Helper()
	var resp frontend.MultiQueryResponse
	err := service.Query(nil, &frontend.MultiQueryRequest{Requests: []frontend.QueryRequest{
		frontend.NewQueryRequestBuilder(symbol + "/1Min/OHLC").End(),
	}}, &resp)
	if err != nil || len(resp.Responses) == 0 || resp.Responses[0].Result == nil {
		return 0
	}
	csm, err := resp.Responses[0].Result.ToColumnSeriesMap()
	require.NoError(t, err)
	n := 0
	for _, cs := range csm {
		n += cs.Len()
	}
	return n
}

// The gRPC Write called executor.WriteCSM directly, so a replica (whose
// writer is the ErrorWriter) accepted gRPC writes that its HTTP API refused.
func TestGRPCWriteOnAReplicaIsRefused(t *testing.T) {
	rootDir, metadata, writer, q := setup(t)
	data := frontend.NewDataService(rootDir, metadata.CatalogDir, sqlparser.NewAggRunner(nil), writer, q)
	data.Init()

	replica := frontend.NewGRPCService(rootDir, metadata.CatalogDir, sqlparser.NewAggRunner(nil), &executor.ErrorWriter{}, q)
	resp, err := replica.Write(context.Background(), grpcWriteRequest(t, data, "REFUSED"))
	require.NoError(t, err)
	require.Len(t, resp.Responses, 1)
	assert.Contains(t, resp.Responses[0].Error, "not allowed on replica")
	assert.Zero(t, bars(t, data, "REFUSED"), "nothing was written")

	master := frontend.NewGRPCService(rootDir, metadata.CatalogDir, sqlparser.NewAggRunner(nil), writer, q)
	resp, err = master.Write(context.Background(), grpcWriteRequest(t, data, "ACCEPTED"))
	require.NoError(t, err)
	assert.Empty(t, resp.Responses)
	assert.Equal(t, 10, bars(t, data, "ACCEPTED"))
}
