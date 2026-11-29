package api

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestHistoricAggregatesUnmarshal(t *testing.T) {
	t.Parallel()

	raw := `{
		"adjusted": true,
		"queryCount": 2,
		"resultsCount": 2,
		"status": "OK",
		"ticker": "AAPL",
		"results": [
			{"c": 75.0875, "h": 75.15, "l": 73.7975, "n": 1, "o": 74.06, "t": 1577941200000, "v": 135647456, "vw": 74.6099},
			{"c": 74.3575, "h": 75.145, "l": 74.125, "n": 1, "o": 74.2875, "t": 1578027600000, "v": 146535512, "vw": 74.7026}
		]
	}`

	var agg HistoricAggregates
	err := json.Unmarshal([]byte(raw), &agg)
	assert.Nil(t, err)
	assert.Equal(t, "AAPL", agg.Ticker)
	assert.Equal(t, "OK", agg.Status)
	assert.True(t, agg.Adjusted)
	assert.Len(t, agg.Results, 2)

	assert.Equal(t, 74.06, agg.Results[0].Open)
	assert.Equal(t, 75.0875, agg.Results[0].Close)
	assert.Equal(t, 75.15, agg.Results[0].High)
	assert.Equal(t, 73.7975, agg.Results[0].Low)
	assert.Equal(t, float64(135647456), agg.Results[0].Volume)
	assert.Equal(t, int64(1577941200000), agg.Results[0].EpochMilliseconds)
}

func TestHistoricTradesUnmarshal(t *testing.T) {
	t.Parallel()

	raw := `{
		"status": "OK",
		"request_id": "abc123",
		"results": [
			{
				"conditions": [12, 41],
				"exchange": 11,
				"id": "1",
				"participant_timestamp": 1517562000015577000,
				"price": 171.55,
				"sequence_number": 1063,
				"sip_timestamp": 1517562000016036600,
				"size": 100,
				"tape": 3
			}
		]
	}`

	var trades HistoricTrades
	err := json.Unmarshal([]byte(raw), &trades)
	assert.Nil(t, err)
	assert.Equal(t, "OK", trades.Status)
	assert.Len(t, trades.Results, 1)

	tick := trades.Results[0]
	assert.Equal(t, 171.55, tick.Price)
	assert.Equal(t, float64(100), tick.Size)
	assert.Equal(t, 11, tick.Exchange)
	assert.Equal(t, 3, tick.Tape)
	assert.Equal(t, []int{12, 41}, tick.Conditions)
	assert.Equal(t, int64(1517562000016036600), tick.SIPTimestamp)
	assert.Equal(t, "1", tick.ID)
}

func TestHistoricQuotesUnmarshal(t *testing.T) {
	t.Parallel()

	raw := `{
		"status": "OK",
		"request_id": "abc123",
		"results": [
			{
				"ask_exchange": 0,
				"ask_price": 0,
				"ask_size": 0,
				"bid_exchange": 11,
				"bid_price": 102.7,
				"bid_size": 60,
				"conditions": [1],
				"participant_timestamp": 1517562000065321200,
				"sequence_number": 2060,
				"sip_timestamp": 1517562000065700400,
				"tape": 3
			}
		]
	}`

	var quotes HistoricQuotes
	err := json.Unmarshal([]byte(raw), &quotes)
	assert.Nil(t, err)
	assert.Equal(t, "OK", quotes.Status)
	assert.Len(t, quotes.Results, 1)

	tick := quotes.Results[0]
	assert.Equal(t, 102.7, tick.BidPrice)
	assert.Equal(t, float64(60), tick.BidSize)
	assert.Equal(t, 11, tick.BidExchange)
	assert.Equal(t, float64(0), tick.AskPrice)
	assert.Equal(t, float64(0), tick.AskSize)
	assert.Equal(t, 0, tick.AskExchange)
	assert.Equal(t, []int{1}, tick.Conditions)
	assert.Equal(t, int64(1517562000065700400), tick.SIPTimestamp)
}

func TestListTickersUnmarshal(t *testing.T) {
	t.Parallel()

	raw := `{
		"count": 1,
		"status": "OK",
		"request_id": "e70013",
		"results": [
			{
				"active": true,
				"cik": "0001090872",
				"composite_figi": "BBG000BWQYZ5",
				"currency_name": "usd",
				"locale": "us",
				"market": "stocks",
				"name": "Agilent Technologies Inc.",
				"primary_exchange": "XNYS",
				"ticker": "A",
				"type": "CS"
			}
		]
	}`

	var resp ListTickersResponse
	err := json.Unmarshal([]byte(raw), &resp)
	assert.Nil(t, err)
	assert.Equal(t, "OK", resp.Status)
	assert.Equal(t, 1, resp.Count)
	assert.Len(t, resp.Results, 1)
	assert.Equal(t, "A", resp.Results[0].Ticker)
	assert.Equal(t, "Agilent Technologies Inc.", resp.Results[0].Name)
	assert.Equal(t, "stocks", resp.Results[0].Market)
	assert.True(t, resp.Results[0].Active)
}

func TestAddAPIKey(t *testing.T) {
	t.Parallel()

	apiKey = "test_key"

	// Empty next_url returns empty.
	assert.Equal(t, "", addAPIKey(""))

	// Adds API key to a URL.
	result := addAPIKey("https://api.massive.com/v3/trades/AAPL?cursor=abc123")
	assert.Contains(t, result, "apiKey=test_key")
	assert.Contains(t, result, "cursor=abc123")
}

func TestHistoricAggregatesWithNextURL(t *testing.T) {
	t.Parallel()

	// Test that the response correctly parses next_url for pagination.
	raw := `{
		"adjusted": true,
		"queryCount": 50000,
		"resultsCount": 50000,
		"status": "OK",
		"ticker": "AAPL",
		"next_url": "https://api.massive.com/v2/aggs/ticker/AAPL/range/1/minute/2024-01-01/2024-06-01?cursor=abc123&limit=50000",
		"results": [
			{"c": 75.0875, "h": 75.15, "l": 73.7975, "n": 1, "o": 74.06, "t": 1577941200000, "v": 135647456, "vw": 74.6099}
		]
	}`

	var agg HistoricAggregates
	err := json.Unmarshal([]byte(raw), &agg)
	assert.Nil(t, err)
	assert.Equal(t, "AAPL", agg.Ticker)
	assert.Equal(t, 50000, agg.ResultCount)
	assert.NotEmpty(t, agg.NextURL)
	assert.Contains(t, agg.NextURL, "cursor=abc123")
}

func TestRequest_AuthFailure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		statusCode int
	}{
		{"401 Unauthorized", http.StatusUnauthorized},
		{"403 Forbidden", http.StatusForbidden},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tt.statusCode)
			}))
			defer srv.Close()

			_, err := request(http.DefaultClient, srv.URL)
			assert.Error(t, err)
			assert.True(t, errors.Is(err, ErrAuthFailed), "expected ErrAuthFailed, got: %v", err)
			assert.Contains(t, err.Error(), srv.URL)
		})
	}
}

func TestRequest_NonAuthError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		statusCode int
	}{
		{"404 Not Found", http.StatusNotFound},
		{"429 Too Many Requests", http.StatusTooManyRequests},
		{"500 Internal Server Error", http.StatusInternalServerError},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tt.statusCode)
			}))
			defer srv.Close()

			_, err := request(http.DefaultClient, srv.URL)
			assert.Error(t, err)
			assert.False(t, errors.Is(err, ErrAuthFailed), "should not be ErrAuthFailed for %d", tt.statusCode)
		})
	}
}

func TestDownload_AuthFailureNoRetry(t *testing.T) {
	t.Parallel()

	callCount := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount++
		w.WriteHeader(http.StatusUnauthorized)
	}))
	defer srv.Close()

	_, err := download(http.DefaultClient, srv.URL)
	assert.Error(t, err)
	assert.True(t, errors.Is(err, ErrAuthFailed))
	assert.Equal(t, 1, callCount, "auth failure should not be retried")
}

func TestDownload_TransientErrorRetries(t *testing.T) {
	t.Parallel()

	callCount := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		callCount++
		if callCount < 3 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"OK"}`))
	}))
	defer srv.Close()

	body, err := download(http.DefaultClient, srv.URL)
	assert.Nil(t, err)
	assert.NotNil(t, body)
	assert.Equal(t, 3, callCount, "should retry transient errors")
}

// GetAggregatesWindow must bound the request with millisecond timestamps.
// A date-bounded request for second bars returns the whole day, which for a
// two-minute outage fill across ~12k symbols is orders of magnitude more data.
// Not parallel: it points the package-level baseURL at a test server.
func TestGetAggregatesWindowUsesMillisecondBounds(t *testing.T) {
	var gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		_, _ = w.Write([]byte(`{"ticker":"AAPL","status":"OK","results":[]}`))
	}))
	defer srv.Close()
	orig := baseURL
	SetBaseURL(srv.URL)
	defer SetBaseURL(orig)

	from := time.Date(2026, 9, 24, 15, 37, 0, 0, time.UTC)
	to := from.Add(2 * time.Minute)
	_, err := GetAggregatesWindow(srv.Client(), "AAPL", "second", 1, from, to, 50000)
	assert.NoError(t, err)
	assert.Equal(t, "/v2/aggs/ticker/AAPL/range/1/second/1790264220000/1790264340000", gotPath)

	// The date-bounded variant is unchanged.
	_, err = GetHistoricAggregates(srv.Client(), "AAPL", "minute", 1, from, to, 50000)
	assert.NoError(t, err)
	assert.Equal(t, "/v2/aggs/ticker/AAPL/range/1/minute/2026-09-24/2026-09-24", gotPath)
}

// Bars are always requested unadjusted, and an adjusted response is never
// accepted. Not parallel: it points the package-level baseURL at a test server.
func TestAggregatesAreAlwaysUnadjusted(t *testing.T) {
	var gotAdjusted []string
	respond := `{"ticker":"AAPL","status":"OK","adjusted":false,"results":[{"o":1,"h":1,"l":1,"c":1,"v":1,"t":1}]}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAdjusted = append(gotAdjusted, r.URL.Query().Get("adjusted"))
		_, _ = w.Write([]byte(respond))
	}))
	defer srv.Close()
	orig := baseURL
	SetBaseURL(srv.URL)
	defer SetBaseURL(orig)

	from := time.Date(2026, 9, 24, 15, 37, 0, 0, time.UTC)
	_, err := GetHistoricAggregates(srv.Client(), "AAPL", "minute", 1, from, from, 50000)
	assert.NoError(t, err)
	_, err = GetAggregatesWindow(srv.Client(), "AAPL", "second", 1, from, from, 50000)
	assert.NoError(t, err)
	assert.Equal(t, []string{"false", "false"}, gotAdjusted)

	respond = `{"ticker":"AAPL","status":"OK","adjusted":true,"results":[{"o":1,"h":1,"l":1,"c":1,"v":1,"t":1}]}`
	agg, err := GetHistoricAggregates(srv.Client(), "AAPL", "minute", 1, from, from, 50000)
	assert.ErrorIs(t, err, ErrAdjustedResponse)
	assert.Contains(t, err.Error(), "AAPL")
	assert.Nil(t, agg)
}

// Not parallel: it points the package-level baseURL at a test server.
func TestListSplitsFollowsNextURL(t *testing.T) {
	var srv *httptest.Server
	var queries []string
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/stocks/v1/splits", r.URL.Path)
		queries = append(queries, r.URL.RawQuery)
		if r.URL.Query().Get("cursor") == "" {
			_, _ = w.Write([]byte(`{"status":"OK","next_url":"` + srv.URL + `/stocks/v1/splits?cursor=p2","results":[
				{"id":"a","ticker":"AAPL","execution_date":"2020-08-31","adjustment_type":"forward_split","split_from":1,"split_to":4}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"OK","results":[
			{"id":"b","ticker":"NVDA","execution_date":"2024-06-10","adjustment_type":"forward_split","split_from":1,"split_to":10}]}`))
	}))
	defer srv.Close()
	orig := baseURL
	SetBaseURL(srv.URL)
	defer SetBaseURL(orig)
	SetAPIKey("k")

	got, err := ListSplits(srv.Client(), SplitsQuery{})
	assert.NoError(t, err)
	assert.Len(t, got, 2)
	assert.Equal(t, "NVDA", got[1].Ticker)
	assert.Equal(t, 10.0, got[1].SplitTo)
	assert.Contains(t, queries[0], "limit=5000")
	assert.Contains(t, queries[0], "sort=execution_date.asc")
	assert.Contains(t, queries[1], "apiKey=k")
}

// Not parallel: it points the package-level baseURL at a test server.
func TestListSplitsAuthFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	orig := baseURL
	SetBaseURL(srv.URL)
	defer SetBaseURL(orig)

	_, err := ListSplits(srv.Client(), SplitsQuery{})
	assert.ErrorIs(t, err, ErrAuthFailed)
}

// An error is logged, so it must not carry the API key the URL holds.
func TestRequest_ErrorsCarryNoAPIKey(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	for name, base := range map[string]string{"an HTTP error": srv.URL, "a transport error": "http://127.0.0.1:1"} {
		_, err := request(http.DefaultClient, base+"/v3/x?apiKey=SECRETKEY123&limit=10")
		if assert.Error(t, err, name) {
			assert.NotContains(t, err.Error(), "SECRETKEY123", name)
			assert.Contains(t, err.Error(), "limit=10", "%s: the rest of the URL stays", name)
		}
	}
}
