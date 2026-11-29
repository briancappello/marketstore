package vendors

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"regexp"
	"strings"

	"golang.org/x/net/html"
)

// IndexSource reads one index's current component tickers.
type IndexSource struct {
	Ticker string // ^DJI, ...
	Name   string
	URL    string // named in errors
	Fetch  func(ctx context.Context) ([]string, error)
}

// Wikipedia pages and the Nasdaq API that list the tracked indexes' components
// (spec refdata/index-membership; fin's fin/indexes).
const (
	DJIURL   = "https://en.wikipedia.org/wiki/List_of_Dow_Jones_Industrial_Average_companies"
	DJTURL   = "https://en.wikipedia.org/wiki/Dow_Jones_Transportation_Average"
	DJUURL   = "https://en.wikipedia.org/wiki/Dow_Jones_Utility_Average"
	SP500URL = "https://en.wikipedia.org/wiki/List_of_S%26P_500_companies"
	NDXPath  = "/api/quote/list-type/nasdaq100"
)

// browserUA is what fin sent; Wikipedia and Nasdaq both accept it.
const browserUA = "Mozilla/5.0 (X11; Linux x86_64; rv:102.0) Gecko/20100101 Firefox/102.0"

// IndexSources are the five tracked indexes. nasdaqBase is the Nasdaq API's
// base URL (https://api.nasdaq.com); client, one with the vendors' request
// timeout when nil, is used for every request.
func IndexSources(client *http.Client, nasdaqBase string) []IndexSource {
	if client == nil {
		client = newHTTPClient()
	}
	wiki := func(url string, columns ...string) func(context.Context) ([]string, error) {
		return func(ctx context.Context) ([]string, error) {
			return WikipediaTickers(ctx, client, defaultRetry, url, columns...)
		}
	}
	return []IndexSource{
		{"^DJI", "Dow Jones Industrial Average", DJIURL, wiki(DJIURL, "symbol", "ticker")},
		{"^DJT", "Dow Jones Transportation Average", DJTURL, wiki(DJTURL, "ticker", "symbol")},
		{"^DJU", "Dow Jones Utility Average", DJUURL, wiki(DJUURL, "ticker", "symbol")},
		{"^NDX", "NASDAQ-100", nasdaqBase + NDXPath, func(ctx context.Context) ([]string, error) {
			return NasdaqIndexTickers(ctx, client, defaultRetry, nasdaqBase+NDXPath)
		}},
		{"^SP500", "S&P 500", SP500URL, wiki(SP500URL, "symbol", "ticker")},
	}
}

// NasdaqIndexTickers reads an index's components from Nasdaq's quote API.
func NasdaqIndexTickers(ctx context.Context, client *http.Client, r retry, url string) ([]string, error) {
	var resp struct {
		Data struct {
			Data struct {
				Rows []struct {
					Symbol string `json:"symbol"`
				} `json:"rows"`
			} `json:"data"`
		} `json:"data"`
	}
	header := http.Header{"User-Agent": {browserUA}, "Accept": {"application/json"}}
	if err := getJSON(ctx, client, r, url, header, &resp); err != nil {
		return nil, fmt.Errorf("%s: %w", url, err)
	}
	var out []string
	for _, row := range resp.Data.Data.Rows {
		if t := normalizeTicker(row.Symbol); t != "" {
			out = append(out, t)
		}
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s: no components", url)
	}
	return out, nil
}

// WikipediaTickers reads the tickers of the first wikitable on the page whose
// header has one of columns (fin's header normalization: lower case, runs of
// other characters as underscores). A cell like "NYSE: MMM" gives MMM.
func WikipediaTickers(ctx context.Context, client *http.Client, r retry, url string, columns ...string) ([]string, error) {
	var body []byte
	header := http.Header{"User-Agent": {browserUA}}
	if err := getJSON(ctx, client, r, url, header, &body); err != nil {
		return nil, fmt.Errorf("%s: %w", url, err)
	}
	doc, err := html.Parse(bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("%s: parse: %w", url, err)
	}
	for _, table := range findAll(doc, func(n *html.Node) bool {
		return n.Type == html.ElementNode && n.Data == "table" && hasClass(n, "wikitable")
	}) {
		rows := findAll(table, func(n *html.Node) bool { return n.Type == html.ElementNode && n.Data == "tr" })
		if len(rows) < 2 {
			continue
		}
		col := -1
		for i, h := range cells(rows[0]) {
			for _, want := range columns {
				if headerName(h) == want && col < 0 {
					col = i
				}
			}
		}
		if col < 0 {
			continue
		}
		var out []string
		for _, row := range rows[1:] {
			cs := cells(row)
			if col >= len(cs) {
				continue
			}
			v := cs[col]
			if i := strings.LastIndex(v, ":"); i >= 0 {
				v = v[i+1:]
			}
			if t := normalizeTicker(v); t != "" {
				out = append(out, t)
			}
		}
		if len(out) > 0 {
			return out, nil
		}
	}
	return nil, fmt.Errorf("%s: no table with a %s column", url, strings.Join(columns, " or "))
}

var (
	notHeaderChar = regexp.MustCompile(`[^a-z%]+`)
	footnote      = regexp.MustCompile(`\[[^\]]*\]`)
	tickerRE      = regexp.MustCompile(`^[A-Z][A-Z0-9.\-]*$`)
)

func headerName(s string) string {
	return strings.Trim(notHeaderChar.ReplaceAllString(strings.ToLower(s), "_"), "_")
}

// normalizeTicker strips footnotes and spaces, and writes share classes with
// a dot (BRK.B), the universe's spelling; anything else that is not a ticker
// is dropped.
func normalizeTicker(s string) string {
	s = strings.TrimSpace(footnote.ReplaceAllString(s, ""))
	s = strings.ReplaceAll(strings.ReplaceAll(s, "/", "."), "-", ".")
	if !tickerRE.MatchString(s) {
		return ""
	}
	return s
}

func cells(tr *html.Node) []string {
	var out []string
	for c := tr.FirstChild; c != nil; c = c.NextSibling {
		if c.Type == html.ElementNode && (c.Data == "td" || c.Data == "th") {
			out = append(out, strings.TrimSpace(text(c)))
		}
	}
	return out
}

func text(n *html.Node) string {
	var b strings.Builder
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		if n.Type == html.TextNode {
			b.WriteString(n.Data)
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	walk(n)
	return b.String()
}

func hasClass(n *html.Node, class string) bool {
	for _, a := range n.Attr {
		if a.Key == "class" {
			for _, c := range strings.Fields(a.Val) {
				if c == class {
					return true
				}
			}
		}
	}
	return false
}

func findAll(n *html.Node, match func(*html.Node) bool) []*html.Node {
	var out []*html.Node
	var walk func(*html.Node)
	walk = func(n *html.Node) {
		if match(n) {
			out = append(out, n)
		}
		for c := n.FirstChild; c != nil; c = c.NextSibling {
			walk(c)
		}
	}
	walk(n)
	return out
}
