package vendors

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"unicode"
)

// KindOfType maps the Massive ticker types the universe takes to a security
// kind; tickers of other types are ignored. It is fin sync's mapping
// (MODEL_TICKER_TYPES).
var KindOfType = map[string]string{
	"CS": "equity", "OS": "equity", "PFD": "equity",
	"BOND": "bond", "AGEN": "bond", "EQLK": "bond", "SP": "bond",
	"ETF": "etf", "ETN": "etf", "ETS": "etf", "ETV": "etf", "FUND": "etf", "BASKET": "etf",
	"ADRC": "adr", "ADRP": "adr", "GDR": "adr", "NYRS": "adr",
}

// MassiveTicker is one active ticker of Massive's reference data.
type MassiveTicker struct {
	Ticker          string `json:"ticker"`
	Name            string `json:"name"`
	Type            string `json:"type"`
	PrimaryExchange string `json:"primary_exchange"` // a MIC, e.g. XNAS; empty for some listings
	CIK             string `json:"cik"`
	CompositeFIGI   string `json:"composite_figi"`
	ShareClassFIGI  string `json:"share_class_figi"`
	Active          bool   `json:"active"`
}

// MassiveDetails is the part of a ticker's details the sync uses.
type MassiveDetails struct {
	Ticker      string `json:"ticker"`
	Name        string `json:"name"`
	Description string `json:"description"`
	SICCode     string `json:"sic_code"`
	ListDate    string `json:"list_date"` // YYYY-MM-DD, when known
}

// Massive is the Massive REST API.
type Massive struct {
	BaseURL string // https://api.massive.com
	APIKey  string
	Client  *http.Client
	retry   retry
}

// NewMassive returns a client of the production API.
func NewMassive(apiKey string) *Massive {
	return &Massive{BaseURL: "https://api.massive.com", APIKey: apiKey, Client: http.DefaultClient, retry: defaultRetry}
}

func (m *Massive) withKey(u string) (string, error) {
	parsed, err := url.Parse(u)
	if err != nil {
		return "", err
	}
	q := parsed.Query()
	q.Set("apiKey", m.APIKey)
	parsed.RawQuery = q.Encode()
	return parsed.String(), nil
}

// Tickers returns every active stock ticker whose type is in KindOfType,
// following Massive's pagination. Tickers with lower-case letters (Massive's
// when-issued and test symbols) are left out, as fin sync did.
func (m *Massive) Tickers(ctx context.Context) ([]MassiveTicker, error) {
	next := m.BaseURL + "/v3/reference/tickers?market=stocks&active=true&limit=1000"
	var out []MassiveTicker
	for next != "" {
		u, err := m.withKey(next)
		if err != nil {
			return nil, err
		}
		var page struct {
			Results []MassiveTicker `json:"results"`
			NextURL string          `json:"next_url"`
		}
		if err := getJSON(ctx, m.Client, m.retry, u, nil, &page); err != nil {
			return nil, fmt.Errorf("massive tickers: %w", err)
		}
		for _, t := range page.Results {
			if _, ok := KindOfType[t.Type]; ok && isUpperTicker(t.Ticker) {
				out = append(out, t)
			}
		}
		next = page.NextURL
	}
	return out, nil
}

// Details returns a ticker's details. ErrNotFound when Massive has none.
func (m *Massive) Details(ctx context.Context, ticker string) (MassiveDetails, error) {
	u, err := m.withKey(m.BaseURL + "/v3/reference/tickers/" + url.PathEscape(ticker))
	if err != nil {
		return MassiveDetails{}, err
	}
	var resp struct {
		Results MassiveDetails `json:"results"`
	}
	if err := getJSON(ctx, m.Client, m.retry, u, nil, &resp); err != nil {
		return MassiveDetails{}, fmt.Errorf("massive details of %s: %w", ticker, err)
	}
	return resp.Results, nil
}

// isUpperTicker is Python's str.isupper: at least one letter, none lower-case.
func isUpperTicker(t string) bool {
	letter := false
	for _, r := range t {
		if unicode.IsLower(r) {
			return false
		}
		if unicode.IsLetter(r) {
			letter = true
		}
	}
	return letter && strings.TrimSpace(t) == t
}
