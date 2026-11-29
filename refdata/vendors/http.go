// Package vendors are the reference-data sync's clients: Massive (tickers and
// ticker details), Alpaca (tradable assets), OpenFIGI (FIGIs for tickers
// Massive has none for), the Nasdaq screener (listing tiers and industries),
// Yahoo (classification) and Wikipedia (index memberships).
//
// Every client takes its base URL, so tests serve recorded responses.
package vendors

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

// ErrNotFound is a 404 from a vendor.
var ErrNotFound = errors.New("not found")

// retry is how a client retries throttling and server errors.
type retry struct {
	attempts int
	base     time.Duration // the first wait; doubles each attempt
}

var defaultRetry = retry{attempts: 5, base: 2 * time.Second}

// requestTimeout bounds one vendor request, body included. Without it a
// vendor that accepts a connection and never answers (api.nasdaq.com does
// that to clients it dislikes) would hang the sync for good.
var requestTimeout = 60 * time.Second

// newHTTPClient is the client every vendor uses unless a test supplies one.
func newHTTPClient() *http.Client { return &http.Client{Timeout: requestTimeout} }

// do sends a request built by newReq, retrying 429 and 5xx responses and
// transport errors, and decodes a 2xx JSON body into out (a *[]byte gets the
// raw body). A 404 is
// ErrNotFound and is not retried.
func do(ctx context.Context, client *http.Client, r retry, newReq func() (*http.Request, error), out any) error {
	var lastErr error
	wait := r.base
	for attempt := 1; attempt <= r.attempts; attempt++ {
		req, err := newReq()
		if err != nil {
			return err
		}
		resp, err := client.Do(req.WithContext(ctx))
		if err == nil {
			body, readErr := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
			resp.Body.Close()
			switch {
			case readErr != nil:
				err = readErr
			case resp.StatusCode == http.StatusNotFound:
				return ErrNotFound
			case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
				err = fmt.Errorf("%s: HTTP %d", req.URL.Host, resp.StatusCode)
			case resp.StatusCode >= 300:
				return fmt.Errorf("%s: HTTP %d: %.200s", req.URL.Host, resp.StatusCode, body)
			default:
				if out == nil {
					return nil
				}
				if raw, ok := out.(*[]byte); ok {
					*raw = body
					return nil
				}
				if err := json.Unmarshal(body, out); err != nil {
					return fmt.Errorf("%s: decode response: %w", req.URL.Host, err)
				}
				return nil
			}
		}
		lastErr = withoutURL(err)
		if attempt == r.attempts {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		wait *= 2
	}
	return fmt.Errorf("after %d attempts: %w", r.attempts, lastErr)
}

func getJSON(ctx context.Context, client *http.Client, r retry, url string, header http.Header, out any) error {
	return do(ctx, client, r, func() (*http.Request, error) {
		req, err := http.NewRequest(http.MethodGet, url, nil)
		if err != nil {
			return nil, err
		}
		for k, v := range header {
			req.Header[k] = v
		}
		return req, nil
	}, out)
}

// withoutURL drops the request URL from a transport error, keeping the host
// and the cause. Massive's API key is a query parameter, and these errors are
// logged and stored in market.sync_run, which every reader role can read.
func withoutURL(err error) error {
	var ue *url.Error
	if !errors.As(err, &ue) {
		return err
	}
	host := "the vendor"
	if u, parseErr := url.Parse(ue.URL); parseErr == nil && u.Host != "" {
		host = u.Host
	}
	return fmt.Errorf("%s %s: %w", ue.Op, host, ue.Err)
}
