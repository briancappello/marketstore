package vendors

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/url"
	"strings"
	"sync"
	"time"
)

// YahooStatus is the outcome of a profile lookup (fin's yahoo_info statuses).
type YahooStatus string

const (
	YahooFound        YahooStatus = "found"
	YahooUnclassified YahooStatus = "unclassified" // known, without a sector (funds, SPACs, ...)
	YahooNotFound     YahooStatus = "not_found"    // Yahoo does not know the symbol
	YahooFailed       YahooStatus = "failed"       // errors outlasted the retries
)

// YahooProfile is a symbol's sector and industry in Yahoo's scheme.
type YahooProfile struct {
	Symbol           string
	Status           YahooStatus
	Sector, Industry string
}

// YahooSymbol is Yahoo's spelling of a ticker: share classes with a dash
// (BRK.B is BRK-B).
func YahooSymbol(ticker string) string { return strings.ReplaceAll(ticker, ".", "-") }

// Yahoo reads quoteSummary's assetProfile, with the cookie-and-crumb
// handshake that yfinance performs: a cookie from fc.yahoo.com, then a crumb
// from getcrumb, sent with every request and renewed when Yahoo rejects it.
type Yahoo struct {
	CookieURL, CrumbURL, BaseURL string
	Client                       *http.Client
	// MinInterval spaces requests across all workers.
	MinInterval time.Duration
	Retries     int
	Backoff     time.Duration // the first cooldown after throttling; doubles

	mu    sync.Mutex // the crumb
	crumb string

	paceMu sync.Mutex // the pacer
	next   time.Time
}

const yahooUserAgent = "Mozilla/5.0 (X11; Linux x86_64; rv:128.0) Gecko/20100101 Firefox/128.0"

// NewYahoo returns a client of Yahoo's endpoints, paced like fin's (4
// requests a second).
func NewYahoo() *Yahoo {
	jar, _ := cookiejar.New(nil)
	return &Yahoo{
		CookieURL:   "https://fc.yahoo.com/",
		CrumbURL:    "https://query1.finance.yahoo.com/v1/test/getcrumb",
		BaseURL:     "https://query2.finance.yahoo.com",
		Client:      &http.Client{Jar: jar, Timeout: 30 * time.Second},
		MinInterval: 250 * time.Millisecond,
		Retries:     4,
		Backoff:     2 * time.Second,
	}
}

// wait holds the caller until its turn, MinInterval after the previous one.
func (y *Yahoo) wait(ctx context.Context) error {
	y.paceMu.Lock()
	now := time.Now()
	start := now
	if y.next.After(now) {
		start = y.next
	}
	y.next = start.Add(y.MinInterval)
	y.paceMu.Unlock()
	if d := time.Until(start); d > 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(d):
		}
	}
	return nil
}

// coolDown holds every worker back after throttling.
func (y *Yahoo) coolDown(d time.Duration) {
	y.paceMu.Lock()
	if until := time.Now().Add(d); until.After(y.next) {
		y.next = until
	}
	y.paceMu.Unlock()
}

func (y *Yahoo) get(ctx context.Context, u string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("User-Agent", yahooUserAgent)
	resp, err := y.Client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	return resp.StatusCode, body, err
}

// handshake gets a cookie and a crumb. stale is the crumb that was rejected:
// when another worker already renewed it, that one is used.
func (y *Yahoo) handshake(ctx context.Context, stale string) (string, error) {
	y.mu.Lock()
	defer y.mu.Unlock()
	if y.crumb != "" && y.crumb != stale {
		return y.crumb, nil
	}
	if _, _, err := y.get(ctx, y.CookieURL); err != nil { // a 404 still sets the cookie
		return "", err
	}
	code, body, err := y.get(ctx, y.CrumbURL)
	if err != nil {
		return "", err
	}
	crumb := strings.TrimSpace(string(body))
	if code != http.StatusOK || crumb == "" || strings.Contains(crumb, " ") {
		return "", &yahooHTTPError{code: code}
	}
	y.crumb = crumb
	return crumb, nil
}

type yahooHTTPError struct{ code int }

func (e *yahooHTTPError) Error() string { return "yahoo: HTTP " + http.StatusText(e.code) }

// Profile looks up one Yahoo symbol. It never fails: an outcome that outlasts
// the retries is YahooFailed.
func (y *Yahoo) Profile(ctx context.Context, symbol string) YahooProfile {
	out := YahooProfile{Symbol: symbol, Status: YahooFailed}
	cooldown := y.Backoff
	var crumb string
	for attempt := 0; attempt <= y.Retries; attempt++ {
		if ctx.Err() != nil {
			return out
		}
		var err error
		if crumb, err = y.handshake(ctx, ""); err != nil {
			y.coolDown(cooldown)
			cooldown *= 2
			continue
		}
		if y.wait(ctx) != nil {
			return out
		}
		u := y.BaseURL + "/v10/finance/quoteSummary/" + url.PathEscape(symbol) +
			"?modules=assetProfile&crumb=" + url.QueryEscape(crumb)
		code, body, err := y.get(ctx, u)
		switch {
		case err != nil || code == http.StatusTooManyRequests || code >= 500:
			y.coolDown(cooldown)
			cooldown *= 2
		case code == http.StatusUnauthorized:
			// The crumb expired: renew it (once, for all workers) and retry.
			if _, err := y.handshake(ctx, crumb); err != nil {
				y.coolDown(cooldown)
				cooldown *= 2
			}
		case code == http.StatusNotFound:
			out.Status = YahooNotFound
			return out
		case code == http.StatusOK:
			var resp struct {
				QuoteSummary struct {
					Result []struct {
						AssetProfile struct {
							Sector   string `json:"sector"`
							Industry string `json:"industry"`
						} `json:"assetProfile"`
					} `json:"result"`
				} `json:"quoteSummary"`
			}
			if json.Unmarshal(body, &resp) != nil {
				continue
			}
			if len(resp.QuoteSummary.Result) == 0 {
				out.Status = YahooNotFound
				return out
			}
			p := resp.QuoteSummary.Result[0].AssetProfile
			if p.Sector == "" {
				out.Status = YahooUnclassified
				return out
			}
			out.Status, out.Sector, out.Industry = YahooFound, p.Sector, p.Industry
			return out
		default:
			return out // another client error: not worth retrying
		}
	}
	return out
}

// Profiles looks up symbols with workers concurrent requests, all paced
// together, calling onResult (from any worker, serially) for each.
func (y *Yahoo) Profiles(ctx context.Context, symbols []string, workers int, onResult func(YahooProfile)) {
	if workers < 1 {
		workers = 1
	}
	jobs := make(chan string)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for s := range jobs {
				p := y.Profile(ctx, s)
				mu.Lock()
				onResult(p)
				mu.Unlock()
			}
		}()
	}
	for _, s := range symbols {
		select {
		case jobs <- s:
		case <-ctx.Done():
		}
		if ctx.Err() != nil {
			break
		}
	}
	close(jobs)
	wg.Wait()
}
