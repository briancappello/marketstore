package vendors

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var fast = retry{attempts: 3, base: time.Millisecond}

func serve(t *testing.T, h http.HandlerFunc) *httptest.Server {
	t.Helper()
	s := httptest.NewServer(h)
	t.Cleanup(s.Close)
	return s
}

func TestMassiveTickersFollowsPagesAndFiltersTypes(t *testing.T) {
	var srv *httptest.Server
	srv = serve(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "k", r.URL.Query().Get("apiKey"))
		if r.URL.Query().Get("cursor") == "" {
			io.WriteString(w, `{"results":[
				{"ticker":"AAPL","type":"CS","primary_exchange":"XNAS","cik":"0000320193","composite_figi":"BBG000B9XRY4","active":true},
				{"ticker":"SPY","type":"ETF","primary_exchange":"ARCX","active":true},
				{"ticker":"WARR","type":"WARRANT","active":true}
			],"next_url":"`+srv.URL+`/v3/reference/tickers?cursor=2"}`)
			return
		}
		// A Texas Stock Exchange listing: Massive gives no primary exchange.
		io.WriteString(w, `{"results":[
			{"ticker":"CFR","type":"CS","cik":"0000039263","active":true},
			{"ticker":"ABCw","type":"CS","active":true}
		]}`)
	})
	m := &Massive{BaseURL: srv.URL, APIKey: "k", Client: srv.Client(), retry: fast}

	got, err := m.Tickers(context.Background())
	require.NoError(t, err)
	var tickers []string
	for _, tk := range got {
		tickers = append(tickers, tk.Ticker)
	}
	assert.Equal(t, []string{"AAPL", "SPY", "CFR"}, tickers, "WARRANT is not a universe type; ABCw has lower case")
	assert.Equal(t, "BBG000B9XRY4", got[0].CompositeFIGI)
	assert.Equal(t, "", got[2].PrimaryExchange)
}

func TestMassiveDetailsAndNotFound(t *testing.T) {
	srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/NOPE") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		io.WriteString(w, `{"results":{"ticker":"AAPL","sic_code":"3571","list_date":"1980-12-12"}}`)
	})
	m := &Massive{BaseURL: srv.URL, APIKey: "k", Client: srv.Client(), retry: fast}

	d, err := m.Details(context.Background(), "AAPL")
	require.NoError(t, err)
	assert.Equal(t, MassiveDetails{Ticker: "AAPL", SICCode: "3571", ListDate: "1980-12-12"}, d)
	_, err = m.Details(context.Background(), "NOPE")
	assert.ErrorIs(t, err, ErrNotFound)
}

func TestRetriesThrottlingThenGivesUp(t *testing.T) {
	var calls atomic.Int32
	srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) < 3 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		io.WriteString(w, `{"results":{"ticker":"AAPL","sic_code":"3571"}}`)
	})
	m := &Massive{BaseURL: srv.URL, APIKey: "k", Client: srv.Client(), retry: fast}
	d, err := m.Details(context.Background(), "AAPL")
	require.NoError(t, err, "two 429s, then success")
	assert.Equal(t, "3571", d.SICCode)

	srv2 := serve(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusBadGateway) })
	m2 := &Massive{BaseURL: srv2.URL, APIKey: "k", Client: srv2.Client(), retry: fast}
	_, err = m2.Details(context.Background(), "AAPL")
	assert.ErrorContains(t, err, "after 3 attempts")
}

func TestAlpacaAssetsOnAnExchangeNewToThem(t *testing.T) {
	srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "id", r.Header.Get("APCA-API-KEY-ID"))
		assert.Equal(t, "secret", r.Header.Get("APCA-API-SECRET-KEY"))
		assert.Equal(t, "active", r.URL.Query().Get("status"))
		io.WriteString(w, `[
			{"symbol":"AAPL","name":"Apple","exchange":"NASDAQ","tradable":true,"class":"us_equity"},
			{"symbol":"CFR","name":"Cullen/Frost","exchange":"TXSE","tradable":true,"class":"us_equity"},
			{"symbol":"HALT","name":"Halted","exchange":"NYSE","tradable":false}
		]`)
	})
	a := &Alpaca{BaseURL: srv.URL, KeyID: "id", SecretKey: "secret", Client: srv.Client(), retry: fast}
	got, err := a.Assets(context.Background())
	require.NoError(t, err)
	assert.Equal(t, []AlpacaAsset{
		{Symbol: "AAPL", Name: "Apple", Exchange: "NASDAQ", Tradable: true},
		{Symbol: "CFR", Name: "Cullen/Frost", Exchange: "TXSE", Tradable: true},
		{Symbol: "HALT", Name: "Halted", Exchange: "NYSE", Tradable: false},
	}, got)
}

func TestOpenFIGIMapping(t *testing.T) {
	var throttled atomic.Bool
	srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "key", r.Header.Get("X-OPENFIGI-APIKEY"))
		if throttled.CompareAndSwap(false, true) {
			w.WriteHeader(http.StatusTooManyRequests) // the first request
			return
		}
		var jobs []figiJob
		require.NoError(t, json.NewDecoder(r.Body).Decode(&jobs))
		var out []map[string]any
		for _, j := range jobs {
			switch j.IDValue {
			case "ACGL":
				out = append(out, map[string]any{"data": []map[string]string{{"compositeFIGI": "BBG000HXNN20"}}})
			case "BRK/B": // the share-class slash
				out = append(out, map[string]any{"data": []map[string]string{{"compositeFIGI": "BBG000DWG505"}}})
			case "TWO":
				out = append(out, map[string]any{"data": []map[string]string{
					{"compositeFIGI": "BBG000000001"}, {"compositeFIGI": "BBG000000002"},
				}})
			case "BAD":
				out = append(out, map[string]any{"error": "Invalid idValue"})
			default:
				out = append(out, map[string]any{"warning": "No identifier found."})
			}
		}
		require.NoError(t, json.NewEncoder(w).Encode(out))
	})
	o := &OpenFIGI{BaseURL: srv.URL, APIKey: "key", Client: srv.Client(), retry: fast}

	found, failed, err := o.Map(context.Background(), []string{"ACGL", "BRK.B", "ACGLN", "TWO", "BAD"})
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"ACGL": "BBG000HXNN20", "BRK.B": "BBG000DWG505"}, found,
		"no match and several matches give no FIGI")
	assert.Equal(t, []string{"BAD"}, failed)
}

func TestOpenFIGIDownIsNotAnError(t *testing.T) {
	srv := serve(t, func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	o := &OpenFIGI{BaseURL: srv.URL, Client: srv.Client(), retry: fast}
	found, failed, err := o.Map(context.Background(), []string{"A", "B"})
	require.NoError(t, err)
	assert.Empty(t, found)
	assert.Equal(t, []string{"A", "B"}, failed)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, _, err = o.Map(ctx, []string{"A"})
	assert.True(t, errors.Is(err, context.Canceled))
}

func TestNasdaqScreener(t *testing.T) {
	srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Contains(t, r.Header.Get("User-Agent"), "Mozilla")
		q := r.URL.Query()
		switch {
		case q.Get("exsubcategory") == "NGS":
			io.WriteString(w, `{"data":{"rows":[{"symbol":"AAPL","industry":"Computer Manufacturing"},{"symbol":"^IXIC","industry":""}]}}`)
		case q.Get("exsubcategory") == "NCM":
			io.WriteString(w, `{"data":{"rows":[{"symbol":"SMALL","industry":""}]}}`)
		case q.Get("exchange") == "NYSE":
			io.WriteString(w, `{"data":{"rows":[{"symbol":"BRK/B","industry":"Insurance"}]}}`)
		case q.Get("exchange") == "AMEX":
			w.WriteHeader(http.StatusInternalServerError)
		default:
			io.WriteString(w, `{"data":{"rows":[]}}`)
		}
	})
	n := &NasdaqScreener{BaseURL: srv.URL, Client: srv.Client(), retry: fast}
	got, err := n.Screen(context.Background())
	require.NoError(t, err, "one failed screen is not an error")
	assert.Equal(t, map[string]string{"AAPL": "NASDAQ_GS", "SMALL": "NASDAQ_CM"}, got.Submarkets)
	assert.Equal(t, map[string]string{"AAPL": "Computer Manufacturing", "BRK.B": "Insurance"}, got.Industries)
	require.Len(t, got.Failed, 1)
	assert.Contains(t, got.Failed[0], "AMEX")
}

// A vendor error is logged and stored in market.sync_run, which the reader
// roles can read: it must not carry the API key of the request's URL.
func TestTransportErrorsCarryNoAPIKey(t *testing.T) {
	m := &Massive{BaseURL: "http://127.0.0.1:1", APIKey: "SECRETKEY123", Client: http.DefaultClient,
		retry: retry{attempts: 2, base: time.Millisecond}}
	_, err := m.Tickers(context.Background())
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "SECRETKEY123")
	assert.Contains(t, err.Error(), "127.0.0.1:1", "the host stays, to say which vendor failed")

	_, err = m.Details(context.Background(), "AAPL")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "SECRETKEY123")
}

// A vendor that accepts the connection and never answers must not hang the
// sync: every production client has a request timeout.
func TestEveryVendorClientTimesOut(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-release }))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })

	savedTimeout, savedRetry := requestTimeout, defaultRetry
	requestTimeout, defaultRetry = 50*time.Millisecond, retry{attempts: 1}
	t.Cleanup(func() { requestTimeout, defaultRetry = savedTimeout, savedRetry })

	ctx := context.Background() // no deadline of its own, like the server's
	massive, alpaca, screener, figi := NewMassive("k"), NewAlpaca("k", "s"), NewNasdaqScreener(), NewOpenFIGI("")
	massive.BaseURL, alpaca.BaseURL, screener.BaseURL, figi.BaseURL = srv.URL, srv.URL, srv.URL, srv.URL
	figi.retry = defaultRetry

	calls := map[string]func() error{
		"massive tickers": func() error { _, err := massive.Tickers(ctx); return err },
		"massive details": func() error { _, err := massive.Details(ctx, "AAPL"); return err },
		"alpaca":          func() error { _, err := alpaca.Assets(ctx); return err },
		"screener":        func() error { _, err := screener.Screen(ctx); return err },
		"openfigi": func() error {
			_, failed, err := figi.Map(ctx, []string{"AAPL"})
			if err == nil && len(failed) == 0 {
				return nil
			}
			return errors.New("lookup failed")
		},
	}
	for _, src := range IndexSources(nil, srv.URL) {
		if src.Ticker == "^NDX" { // the one index source whose URL a test can set
			calls["index "+src.Ticker] = func() error { _, err := src.Fetch(ctx); return err }
		}
	}
	for name, call := range calls {
		done := make(chan error, 1)
		go func() { done <- call() }()
		select {
		case err := <-done:
			assert.Error(t, err, name)
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: still waiting on a vendor that never answers", name)
		}
	}
}

// OpenFIGI is optional: when it is down, the lookup gives up after a few
// requests instead of retrying every batch (1,300 tickers are 135 batches).
func TestOpenFIGIStopsAskingWhenItIsDown(t *testing.T) {
	var requests atomic.Int64
	srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	})
	o := &OpenFIGI{BaseURL: srv.URL, APIKey: "key", Client: srv.Client(), retry: retry{attempts: 1}}
	tickers := make([]string, 800) // 8 batches of 100 with a key
	for i := range tickers {
		tickers[i] = "T" + strconv.Itoa(i)
	}

	_, failed, err := o.Map(context.Background(), tickers)
	require.NoError(t, err, "an outage is not an error")
	assert.Equal(t, int64(maxFailedBatches), requests.Load(), "it stops asking")
	assert.Len(t, failed, len(tickers), "every ticker is reported as not looked up")

	// Failures that are not in a row do not end the lookup.
	requests.Store(0)
	flaky := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1)%2 == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var jobs []figiJob
		require.NoError(t, json.NewDecoder(r.Body).Decode(&jobs))
		require.NoError(t, json.NewEncoder(w).Encode(make([]map[string]any, len(jobs))))
	})
	o.BaseURL, o.Client = flaky.URL, flaky.Client()
	_, failed, err = o.Map(context.Background(), tickers)
	require.NoError(t, err)
	assert.Equal(t, int64(8), requests.Load(), "every batch is asked")
	assert.Len(t, failed, 400, "the four failed batches")
}
