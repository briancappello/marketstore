package vendors

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeYahoo serves the cookie, crumb and quoteSummary endpoints, recorded from
// live responses (2026-11-28). The crumb can be rotated to simulate expiry.
type fakeYahoo struct {
	srv        *httptest.Server
	crumb      atomic.Value
	handshakes atomic.Int32
	throttle   atomic.Int32 // the next N summary requests get 429
	refuse     atomic.Bool  // the crumb endpoint answers 429
	requests   atomic.Int32 // every request, of any kind
}

func newFakeYahoo(t *testing.T) *fakeYahoo {
	t.Helper()
	f := &fakeYahoo{}
	f.crumb.Store("crumb-1")
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.requests.Add(1)
		switch {
		case r.URL.Path == "/crumb" && f.refuse.Load():
			f.handshakes.Add(1)
			w.WriteHeader(http.StatusTooManyRequests)
		case r.URL.Path == "/cookie":
			http.SetCookie(w, &http.Cookie{Name: "A3", Value: "session", Path: "/"})
			w.WriteHeader(http.StatusNotFound) // fc.yahoo.com answers 404, with the cookie
		case r.URL.Path == "/crumb":
			f.handshakes.Add(1)
			if _, err := r.Cookie("A3"); err != nil {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			io.WriteString(w, f.crumb.Load().(string))
		case strings.HasPrefix(r.URL.Path, "/v10/finance/quoteSummary/"):
			if f.throttle.Add(-1) >= 0 {
				w.WriteHeader(http.StatusTooManyRequests)
				io.WriteString(w, "Too Many Requests")
				return
			}
			if r.URL.Query().Get("crumb") != f.crumb.Load().(string) {
				w.WriteHeader(http.StatusUnauthorized)
				io.WriteString(w, `{"finance":{"result":null,"error":{"code":"Unauthorized","description":"Invalid Crumb"}}}`)
				return
			}
			switch sym := strings.TrimPrefix(r.URL.Path, "/v10/finance/quoteSummary/"); sym {
			case "AAPL":
				io.WriteString(w, `{"quoteSummary":{"result":[{"assetProfile":{"city":"Cupertino","sector":"Technology","industry":"Consumer Electronics"}}],"error":null}}`)
			case "BRK-B":
				io.WriteString(w, `{"quoteSummary":{"result":[{"assetProfile":{"sector":"Financial Services","industry":"Insurance - Diversified"}}],"error":null}}`)
			case "SPY":
				io.WriteString(w, `{"quoteSummary":{"result":[{"assetProfile":{"longBusinessSummary":"The trust seeks..."}}],"error":null}}`)
			case "BROKEN":
				w.WriteHeader(http.StatusInternalServerError)
			default:
				w.WriteHeader(http.StatusNotFound)
				fmt.Fprintf(w, `{"quoteSummary":{"result":null,"error":{"code":"Not Found","description":"Quote not found for symbol: %s"}}}`, sym)
			}
		default:
			w.WriteHeader(http.StatusTeapot)
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeYahoo) client() *Yahoo {
	jar, _ := cookiejar.New(nil)
	return &Yahoo{
		CookieURL: f.srv.URL + "/cookie", CrumbURL: f.srv.URL + "/crumb", BaseURL: f.srv.URL,
		Client: &http.Client{Jar: jar}, MinInterval: time.Millisecond, Retries: 3, Backoff: time.Millisecond,
	}
}

func TestYahooProfileOutcomes(t *testing.T) {
	f := newFakeYahoo(t)
	y := f.client()
	ctx := context.Background()
	assert.Equal(t, YahooProfile{Symbol: "AAPL", Status: YahooFound, Sector: "Technology", Industry: "Consumer Electronics"},
		y.Profile(ctx, "AAPL"))
	assert.Equal(t, YahooProfile{Symbol: "SPY", Status: YahooUnclassified}, y.Profile(ctx, "SPY"))
	assert.Equal(t, YahooProfile{Symbol: "ZZZZQQ", Status: YahooNotFound}, y.Profile(ctx, "ZZZZQQ"))
	assert.Equal(t, YahooProfile{Symbol: "BROKEN", Status: YahooFailed}, y.Profile(ctx, "BROKEN"))
	assert.Equal(t, YahooFound, y.Profile(ctx, YahooSymbol("BRK.B")).Status)
	assert.Equal(t, int32(1), f.handshakes.Load(), "one handshake serves every request")
}

func TestYahooRidesOutThrottling(t *testing.T) {
	f := newFakeYahoo(t)
	f.throttle.Store(2)
	assert.Equal(t, YahooFound, f.client().Profile(context.Background(), "AAPL").Status)
}

func TestYahooRenewsAnExpiredCrumbOnceForAllWorkers(t *testing.T) {
	f := newFakeYahoo(t)
	y := f.client()
	require.Equal(t, YahooFound, y.Profile(context.Background(), "AAPL").Status)

	f.crumb.Store("crumb-2") // Yahoo expires the crumb
	var mu sync.Mutex
	got := map[string]YahooStatus{}
	y.Profiles(context.Background(), []string{"AAPL", "SPY", "BRK-B", "AAPL", "SPY", "BRK-B"}, 4, func(p YahooProfile) {
		mu.Lock()
		got[p.Symbol] = p.Status
		mu.Unlock()
	})
	assert.Equal(t, map[string]YahooStatus{"AAPL": YahooFound, "SPY": YahooUnclassified, "BRK-B": YahooFound}, got)
	assert.LessOrEqual(t, f.handshakes.Load(), int32(3), "renewed once, not once per worker")
}

// Yahoo throttles the crumb endpoint: the client must back off, not retry the
// handshake for every symbol (6,000 equities were 60,000 requests).
func TestYahooBacksOffWhenTheHandshakeIsRefused(t *testing.T) {
	f := newFakeYahoo(t)
	f.refuse.Store(true)
	y := f.client()
	y.Backoff = time.Hour // no second handshake during this test

	symbols := make([]string, 200)
	for i := range symbols {
		symbols[i] = "AAPL"
	}
	failed := 0
	y.Profiles(context.Background(), symbols, 4, func(p YahooProfile) {
		if p.Status == YahooFailed {
			failed++
		}
	})
	assert.Equal(t, 200, failed, "every lookup fails")
	assert.Equal(t, int32(1), f.handshakes.Load(), "one handshake, not one per symbol and retry")
	assert.Equal(t, int32(2), f.requests.Load(), "the cookie and the crumb request, nothing else")

	// Once the wait is over and Yahoo accepts again, lookups work.
	f.refuse.Store(false)
	y.mu.Lock()
	y.refusedUntil = time.Now()
	y.mu.Unlock()
	assert.Equal(t, YahooFound, y.Profile(context.Background(), "AAPL").Status)
}

// A crumb that expires while Yahoo refuses new ones: lookups stop, they do
// not keep sending the rejected crumb.
func TestYahooStopsWhenARenewalIsRefused(t *testing.T) {
	f := newFakeYahoo(t)
	y := f.client()
	y.Backoff = time.Hour
	require.Equal(t, YahooFound, y.Profile(context.Background(), "AAPL").Status)

	f.crumb.Store("crumb-2")
	f.refuse.Store(true)
	before := f.requests.Load()
	for i := 0; i < 50; i++ {
		assert.Equal(t, YahooFailed, y.Profile(context.Background(), "AAPL").Status)
	}
	assert.LessOrEqual(t, f.requests.Load()-before, int32(3), "one rejected lookup and one refused renewal")
}
