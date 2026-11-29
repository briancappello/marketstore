package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/alpacahq/marketstore/v4/contrib/massive/massiveconfig"
	"github.com/alpacahq/marketstore/v4/contrib/massive/ws"
	"github.com/alpacahq/marketstore/v4/refdata"
	"github.com/alpacahq/marketstore/v4/refdata/refdatatest"
)

// fakeMassive is a minimal Massive WebSocket server: it completes the
// connected/auth handshake, acknowledges every frame and records the
// subscribe and unsubscribe frames.
type fakeMassive struct {
	srv         *httptest.Server
	connections atomic.Int32
	mu          sync.Mutex
	frames      []string // "subscribe AM.AAPL"
}

func newFakeMassive(t *testing.T) *fakeMassive {
	t.Helper()
	f := &fakeMassive{}
	upgrader := websocket.Upgrader{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		f.connections.Add(1)
		status := func(s string) {
			_ = conn.WriteMessage(websocket.TextMessage, []byte(`[{"ev":"status","status":"`+s+`"}]`))
		}
		status("connected")
		if _, _, err := conn.ReadMessage(); err != nil { // auth
			return
		}
		status("auth_success")
		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}
			var m struct{ Action, Params string }
			if json.Unmarshal(data, &m) == nil {
				f.mu.Lock()
				f.frames = append(f.frames, m.Action+" "+m.Params)
				f.mu.Unlock()
			}
			status("success")
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeMassive) feed() ws.Feed { return ws.Feed("ws" + strings.TrimPrefix(f.srv.URL, "http")) }

func (f *fakeMassive) recorded() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.frames...)
}

func (f *fakeMassive) waitFor(t *testing.T, frame string) {
	t.Helper()
	assert.Eventually(t, func() bool {
		for _, fr := range f.recorded() {
			if fr == frame {
				return true
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond, "frame %q; got %v", frame, f.recorded())
}

// universeFetcher streams 1Min bars of the given symbols and records the
// backfills it requests.
func universeFetcher(t *testing.T, symbols ...string) (*MassiveFetcher, func() []backfillRequest) {
	t.Helper()
	mf := testFetcher([]string{"1Min"}, symbols...)
	t.Cleanup(mf.cancel)
	mf.config.Symbols = symbols
	mf.config.QueryStart = map[string]string{"1Min": "2026-01-02"}
	mf.staticTopics = []ws.Topic{ws.StocksMinAggs}

	var mu sync.Mutex
	var requests []backfillRequest
	var wg sync.WaitGroup
	mf.backfills = newBackfillRunner(func(r backfillRequest) {
		mu.Lock()
		requests = append(requests, r)
		mu.Unlock()
	}, &wg)
	t.Cleanup(wg.Wait)
	return mf, func() []backfillRequest {
		mu.Lock()
		defer mu.Unlock()
		return append([]backfillRequest(nil), requests...)
	}
}

func minAggTopics() []streamTopic {
	return []streamTopic{{dataType: "1Min", topic: ws.StocksMinAggs, handler: func([]byte) {}}}
}

func sec(id int64, ticker string) refdata.Security {
	return refdata.Security{ID: id, Ticker: ticker, Kind: "equity"}
}

func TestAUniverseChangeWithoutAConnectionShapesTheNextConnect(t *testing.T) {
	mf, requests := universeFetcher(t, "AAPL", "OLD")

	mf.applyUniverseDelta(refdata.UniverseDelta{Added: []refdata.Security{sec(5, "NEW")}, Removed: []refdata.Security{sec(2, "OLD")}})

	assert.Equal(t, []string{"AAPL", "NEW"}, mf.streamTickers())
	infos := mf.symbolInfos()
	require.Len(t, infos, 2)
	assert.Equal(t, massiveconfig.SymbolInfo{Symbol: "NEW", ID: 5}, infos[1], "the next backfill covers NEW")
	assert.Eventually(t, func() bool { return len(requests()) == 1 }, time.Second, 5*time.Millisecond)
	assert.True(t, requests()[0].full, "added symbols get their history")

	// The next connect subscribes the new set.
	fake := newFakeMassive(t)
	client, err := mf.wsConnect(fake.feed(), minAggTopics())
	require.NoError(t, err)
	defer client.Close()
	fake.waitFor(t, "subscribe AM.AAPL,AM.NEW")
}

func TestAUniverseChangeOnALiveConnectionNeedsNoReconnect(t *testing.T) {
	mf, _ := universeFetcher(t, "AAPL", "OLD")
	fake := newFakeMassive(t)
	client, err := mf.wsConnect(fake.feed(), minAggTopics())
	require.NoError(t, err)
	defer client.Close()
	fake.waitFor(t, "subscribe AM.AAPL,AM.OLD")
	require.Same(t, client, mf.liveClient.Load())

	mf.applyUniverseDelta(refdata.UniverseDelta{Added: []refdata.Security{sec(5, "NEW")}, Removed: []refdata.Security{sec(2, "OLD")}})

	fake.waitFor(t, "subscribe AM.NEW")
	fake.waitFor(t, "unsubscribe AM.OLD")
	assert.Equal(t, int32(1), fake.connections.Load(), "the same connection")
}

func TestARemovalOnlyNeedsNoBackfill(t *testing.T) {
	mf, requests := universeFetcher(t, "AAPL", "OLD")
	mf.applyUniverseDelta(refdata.UniverseDelta{Removed: []refdata.Security{sec(2, "OLD")}})
	assert.Equal(t, []string{"AAPL"}, mf.streamTickers())
	time.Sleep(50 * time.Millisecond)
	assert.Empty(t, requests())
}

// Not parallel: refdata.Default() is process-wide.
func TestTheFetcherFollowsTheReferenceDataUniverse(t *testing.T) {
	dsn := refdatatest.NewMigratedDatabase(t)
	seedUniverse(t, dsn) // COIN and SPY
	store := useStore(t, dsn)

	w, err := NewBgWorker(map[string]interface{}{"api_key": "test-key"})
	require.NoError(t, err)
	mf := w.(*MassiveFetcher)
	t.Cleanup(mf.cancel)
	db := refdatatest.Open(t, dsn)

	// A change published after the plugin was built and before it follows the
	// universe (the sync's first run can end in that window): not lost.
	_, err = db.Exec(`
		INSERT INTO market.security (id, kind, name, in_universe, market_id) VALUES (14, 'equity', 'New', true, 1);
		INSERT INTO market.security_listing (security_id, ticker) VALUES (14, 'NEWCO');
		UPDATE market.security_listing SET valid_to = current_date WHERE ticker = 'SPY';`)
	require.NoError(t, err)
	_, err = store.Refresh(context.Background())
	require.NoError(t, err)

	mf.followUniverse()
	assert.Eventually(t, func() bool {
		got := mf.streamTickers()
		return len(got) == 2 && got[0] == "COIN" && got[1] == "NEWCO"
	}, 5*time.Second, 10*time.Millisecond)
	assert.Equal(t, int64(14), mf.symbolInfos()[1].ID)

	// A change after it follows: delivered by the next Refresh.
	_, err = db.Exec(`
		INSERT INTO market.security (id, kind, name, in_universe, market_id) VALUES (15, 'equity', 'Later', true, 1);
		INSERT INTO market.security_listing (security_id, ticker) VALUES (15, 'LATER');`)
	require.NoError(t, err)
	_, err = store.Refresh(context.Background())
	require.NoError(t, err)
	assert.Eventually(t, func() bool {
		got := mf.streamTickers()
		return len(got) == 3 && got[1] == "LATER"
	}, 5*time.Second, 10*time.Millisecond)
}
