package vendors

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
)

// Screener is what the sync uses from the Nasdaq stock screener.
type Screener struct {
	// Submarkets maps a NASDAQ ticker to its listing tier: NASDAQ_GS,
	// NASDAQ_GM or NASDAQ_CM.
	Submarkets map[string]string
	// Industries maps a ticker of any exchange to its screener industry, the
	// last-resort classification (design D6, classification).
	Industries map[string]string
	// Failed lists the screens that could not be read; the rest still count.
	Failed []string
}

// NasdaqScreener is api.nasdaq.com's stock screener.
type NasdaqScreener struct {
	BaseURL string // https://api.nasdaq.com
	Client  *http.Client
	retry   retry
}

// NewNasdaqScreener returns a client of the production API.
func NewNasdaqScreener() *NasdaqScreener {
	return &NasdaqScreener{BaseURL: "https://api.nasdaq.com", Client: http.DefaultClient, retry: defaultRetry}
}

// screens are fin sync's: the three NASDAQ tiers, NYSE American and NYSE.
var screens = []struct{ name, query string }{
	{"NASDAQ_GS", "exchange=NASDAQ&exsubcategory=NGS"},
	{"NASDAQ_GM", "exchange=NASDAQ&exsubcategory=NGM"},
	{"NASDAQ_CM", "exchange=NASDAQ&exsubcategory=NCM"},
	{"AMEX", "exchange=AMEX"},
	{"NYSE", "exchange=NYSE"},
}

// Screen reads every screen concurrently. A screen that fails is listed in
// Failed; only when all fail is it an error.
func (n *NasdaqScreener) Screen(ctx context.Context) (Screener, error) {
	header := http.Header{
		// The API refuses requests without a browser-like user agent.
		"User-Agent": {"Mozilla/5.0 (X11; Linux x86_64; rv:78.0) Gecko/20100101 Firefox/78.0"},
		"Accept":     {"application/json"},
	}
	type result struct {
		rows []struct {
			Symbol   string `json:"symbol"`
			Industry string `json:"industry"`
		}
		err error
	}
	results := make([]result, len(screens))
	var wg sync.WaitGroup
	for i, s := range screens {
		wg.Add(1)
		go func(i int, query string) {
			defer wg.Done()
			var resp struct {
				Data struct {
					Rows []struct {
						Symbol   string `json:"symbol"`
						Industry string `json:"industry"`
					} `json:"rows"`
				} `json:"data"`
			}
			u := n.BaseURL + "/api/screener/stocks?" + query + "&download=true"
			err := getJSON(ctx, n.Client, n.retry, u, header, &resp)
			results[i] = result{rows: resp.Data.Rows, err: err}
		}(i, s.query)
	}
	wg.Wait()

	out := Screener{Submarkets: map[string]string{}, Industries: map[string]string{}}
	for i, s := range screens {
		if results[i].err != nil {
			out.Failed = append(out.Failed, fmt.Sprintf("%s: %v", s.name, results[i].err))
			continue
		}
		for _, row := range results[i].rows {
			if strings.Contains(row.Symbol, "^") {
				continue // the screener's index and unit rows
			}
			// The screener writes share classes with a slash: BRK/B.
			ticker := strings.ReplaceAll(strings.TrimSpace(row.Symbol), "/", ".")
			if strings.HasPrefix(s.name, "NASDAQ_") {
				out.Submarkets[ticker] = s.name
			}
			if row.Industry != "" {
				out.Industries[ticker] = row.Industry
			}
		}
	}
	if len(out.Failed) == len(screens) {
		return out, fmt.Errorf("nasdaq screener: every screen failed: %s", strings.Join(out.Failed, "; "))
	}
	return out, nil
}
