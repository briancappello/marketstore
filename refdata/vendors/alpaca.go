package vendors

import (
	"context"
	"fmt"
	"net/http"
)

// AlpacaAsset is one active US equity asset of Alpaca. It is decoded from the
// raw JSON, not a typed SDK model: a typed exchange enum rejected the Texas
// Stock Exchange (TXSE) when Alpaca added it, failing every sync.
type AlpacaAsset struct {
	Symbol   string `json:"symbol"`
	Name     string `json:"name"`
	Exchange string `json:"exchange"`
	Tradable bool   `json:"tradable"`
}

// Alpaca is Alpaca's trading API (assets).
type Alpaca struct {
	BaseURL   string // https://paper-api.alpaca.markets
	KeyID     string
	SecretKey string
	Client    *http.Client
	retry     retry
}

// NewAlpaca returns a client of the paper trading API, which serves the same
// asset list as live.
func NewAlpaca(keyID, secret string) *Alpaca {
	return &Alpaca{
		BaseURL: "https://paper-api.alpaca.markets", KeyID: keyID, SecretKey: secret,
		Client: http.DefaultClient, retry: defaultRetry,
	}
}

// Assets returns every active US equity asset.
func (a *Alpaca) Assets(ctx context.Context) ([]AlpacaAsset, error) {
	header := http.Header{"APCA-API-KEY-ID": {a.KeyID}, "APCA-API-SECRET-KEY": {a.SecretKey}}
	var assets []AlpacaAsset
	u := a.BaseURL + "/v2/assets?status=active&asset_class=us_equity"
	if err := getJSON(ctx, a.Client, a.retry, u, header, &assets); err != nil {
		return nil, fmt.Errorf("alpaca assets: %w", err)
	}
	return assets, nil
}
