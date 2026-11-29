package vendors

import (
	"context"
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Shapes of the live pages (2026-11-28): the DJI list's symbol cells carry the
// exchange, a navigation wikitable comes first on some pages, and company
// names are row headers (th).
const djiPage = `<html><body>
<table class="wikitable"><tr><th>Year</th><th>Change</th></tr><tr><td>2024</td><td>NVDA in</td></tr></table>
<table class="wikitable sortable">
<thead><tr><th>Company</th><th>Exchange</th><th>Symbol</th><th>Industry</th></tr></thead>
<tbody>
<tr><th scope="row"><a>3M</a></th><td>NYSE</td><td><a>NYSE</a>:&nbsp;<a>MMM</a></td><td>Conglomerate</td></tr>
<tr><th scope="row"><a>Apple</a></th><td>NASDAQ</td><td>NASDAQ: AAPL<sup>[3]</sup></td><td>Technology</td></tr>
</tbody></table></body></html>`

const spPage = `<table class="wikitable sortable" id="constituents">
<tr><th>Symbol</th><th>Security</th><th>GICS Sector</th></tr>
<tr><td><a>MMM</a></td><td>3M</td><td>Industrials</td></tr>
<tr><td><a>BRK.B</a></td><td>Berkshire Hathaway</td><td>Financials</td></tr>
<tr><td><a>BF.B</a></td><td>Brown–Forman</td><td>Consumer Staples</td></tr>
</table>`

func TestWikipediaTickers(t *testing.T) {
	srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
		assert.Contains(t, r.Header.Get("User-Agent"), "Mozilla")
		switch r.URL.Path {
		case "/dji":
			io.WriteString(w, djiPage)
		case "/sp":
			io.WriteString(w, spPage)
		case "/changed":
			io.WriteString(w, `<table class="wikitable"><tr><th>Company</th></tr><tr><td>3M</td></tr></table>`)
		default:
			w.WriteHeader(http.StatusTooManyRequests)
		}
	})
	ctx := context.Background()
	got, err := WikipediaTickers(ctx, srv.Client(), fast, srv.URL+"/dji", "symbol", "ticker")
	require.NoError(t, err)
	assert.Equal(t, []string{"MMM", "AAPL"}, got, "the first table with a symbol column; exchange and footnote stripped")

	got, err = WikipediaTickers(ctx, srv.Client(), fast, srv.URL+"/sp", "symbol")
	require.NoError(t, err)
	assert.Equal(t, []string{"MMM", "BRK.B", "BF.B"}, got)

	_, err = WikipediaTickers(ctx, srv.Client(), fast, srv.URL+"/changed", "ticker", "symbol")
	assert.ErrorContains(t, err, srv.URL+"/changed: no table with a ticker or symbol column")

	_, err = WikipediaTickers(ctx, srv.Client(), fast, srv.URL+"/throttled", "ticker")
	assert.ErrorContains(t, err, "after 3 attempts")
}

func TestNasdaqIndexTickers(t *testing.T) {
	srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"data":{"data":{"rows":[{"symbol":"AAPL","companyName":"Apple"},{"symbol":"GOOGL"},{"symbol":"GOOG"}]}}}`)
	})
	got, err := NasdaqIndexTickers(context.Background(), srv.Client(), fast, srv.URL+NDXPath)
	require.NoError(t, err)
	assert.Equal(t, []string{"AAPL", "GOOGL", "GOOG"}, got)
}

func TestIndexSourcesWithoutAClient(t *testing.T) {
	srv := serve(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"data":{"data":{"rows":[{"symbol":"AAPL"}]}}}`)
	})
	var ndx IndexSource
	for _, s := range IndexSources(nil, srv.URL) {
		if s.Ticker == "^NDX" {
			ndx = s
		}
	}
	got, err := ndx.Fetch(context.Background())
	require.NoError(t, err, "a nil client means http.DefaultClient")
	assert.Equal(t, []string{"AAPL"}, got)
}
