package vendors

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"time"
)

// OpenFIGI is OpenFIGI's mapping API, which gives the composite FIGI of the
// tickers Massive has none for (design D5).
type OpenFIGI struct {
	BaseURL string // https://api.openfigi.com
	APIKey  string // optional; raises the rate limit and the batch size
	Client  *http.Client
	retry   retry
}

// NewOpenFIGI returns a client of the production API.
func NewOpenFIGI(apiKey string) *OpenFIGI {
	return &OpenFIGI{BaseURL: "https://api.openfigi.com", APIKey: apiKey, Client: newHTTPClient(),
		retry: retry{attempts: 4, base: 10 * time.Second}}
}

// maxFailedBatches is how many requests in a row may fail before Map stops
// asking. OpenFIGI is optional (design D5), so an outage must cost minutes,
// not the hours that retrying every batch of 1,300 tickers would.
const maxFailedBatches = 3

// limits are OpenFIGI's: 25 requests a minute of 10 jobs without a key, 25
// every 6 seconds of 100 jobs with one.
func (o *OpenFIGI) limits() (batch int, interval time.Duration) {
	if o.APIKey != "" {
		return 100, 6 * time.Second / 25
	}
	return 10, time.Minute / 25
}

type figiJob struct {
	IDType   string `json:"idType"`
	IDValue  string `json:"idValue"`
	ExchCode string `json:"exchCode"`
}

type figiResult struct {
	Data []struct {
		CompositeFIGI string `json:"compositeFIGI"`
	} `json:"data"`
	Warning string `json:"warning"`
	Error   string `json:"error"`
}

// Map looks up the composite FIGI of each ticker on US exchanges. A ticker is
// in the result only when OpenFIGI names exactly one composite FIGI for it.
// Lookups that fail even after retries are returned in failed; they are not
// an error, because a missing FIGI only means the CIK decides (design D5).
// After maxFailedBatches requests fail in a row, OpenFIGI is taken to be down:
// the remaining tickers are returned in failed without being asked.
// Only a cancelled ctx ends the lookup early, with ctx's error.
func (o *OpenFIGI) Map(ctx context.Context, tickers []string) (found map[string]string, failed []string, err error) {
	batch, interval := o.limits()
	found = map[string]string{}
	header := http.Header{"Content-Type": {"application/json"}}
	if o.APIKey != "" {
		header.Set("X-OPENFIGI-APIKEY", o.APIKey)
	}
	var last time.Time
	failedInARow := 0
	for start := 0; start < len(tickers); start += batch {
		if failedInARow >= maxFailedBatches {
			failed = append(failed, tickers[start:]...)
			break
		}
		chunk := tickers[start:min(start+batch, len(tickers))]
		jobs := make([]figiJob, len(chunk))
		for i, t := range chunk {
			// OpenFIGI writes share classes with a slash: BRK/B.
			jobs[i] = figiJob{IDType: "TICKER", IDValue: strings.ReplaceAll(t, ".", "/"), ExchCode: "US"}
		}
		body, _ := json.Marshal(jobs)

		if wait := interval - time.Since(last); wait > 0 {
			select {
			case <-ctx.Done():
				return found, failed, ctx.Err()
			case <-time.After(wait):
			}
		}
		last = time.Now()

		var results []figiResult
		reqErr := do(ctx, o.Client, o.retry, func() (*http.Request, error) {
			req, err := http.NewRequest(http.MethodPost, o.BaseURL+"/v3/mapping", bytes.NewReader(body))
			if err != nil {
				return nil, err
			}
			req.Header = header.Clone()
			return req, nil
		}, &results)
		if ctx.Err() != nil {
			return found, failed, ctx.Err()
		}
		if reqErr != nil || len(results) != len(chunk) {
			failed = append(failed, chunk...)
			failedInARow++
			continue
		}
		failedInARow = 0
		for i, r := range results {
			if r.Error != "" {
				failed = append(failed, chunk[i])
				continue
			}
			figis := map[string]bool{}
			for _, d := range r.Data {
				if d.CompositeFIGI != "" {
					figis[d.CompositeFIGI] = true
				}
			}
			if len(figis) == 1 {
				for f := range figis {
					found[chunk[i]] = f
				}
			}
		}
	}
	return found, failed, nil
}
