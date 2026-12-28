# MarketStore

A database server optimized for financial time-series data — built for algorithmic trading, real-time streaming, and quantitative research.

MarketStore stores OHLCV bars, trades, and quotes in a compact, memory-mapped columnar format. It provides a read-only REST API, JSON-RPC and gRPC query/write interfaces, curation-aware WebSocket streaming, on-disk aggregation pipelines, master-replica logical replication, PostgreSQL reference data sync, and an extensible Go plugin framework.

## Quickstart

### Prerequisites

- Go 1.24+ (see `go.mod` for the declared Go and toolchain versions)
- PostgreSQL (optional; enables the `sql:` reference-data schema and symbol universe sync)

### Build

```bash
git clone https://github.com/briancappello/marketstore.git
cd marketstore

# Build the server binary and all active plugins
make build

# Or build plugins only (massive, ondiskagg, stream, streamreplay, watchlist)
make plugins
```

### Configure & Run

```bash
# Generate a starter mkts.yml (first time only)
./marketstore init

# Start the server
./marketstore start --config mkts.yml
```

Default ports:
- **:5993** — HTTP: JSON-RPC (`/rpc`), read-only REST API (`/v1`), WebSocket streaming (`/ws`)
- **:5995** — gRPC
- **:5996** — Master-replica replication (when enabled)

### Command-Line & Clients

- **Interactive CLI**:
  ```bash
  marketstore connect --dir <path>      # local database
  marketstore connect --url <address>   # remote server
  ```
- **REST API**: Read-only row-oriented JSON endpoints under `/v1` (`GET /v1/health`, `GET /v1/bars/{symbol}`, etc.). See [docs/rest-api.md](docs/rest-api.md).
- **Rust client**: See [marketstore-rust-client/README.md](marketstore-rust-client/README.md).
- **Python client**: Compatible with `pymarketstore` over JSON-RPC (`:5993`) and gRPC (`:5995`).

### Custom Watchlists

To deploy custom curation/watchlist logic, build a custom `watchlist.so` from an external repository importing `github.com/alpacahq/marketstore/v4/contrib/watchlist/framework` (see [marketstore-watchlists](../marketstore-watchlists)):

```bash
cd ../marketstore-watchlists
make install    # builds and copies watchlist.so into marketstore/build/bin/
```

---

## Architecture

### Data Flow Overview

```
                        ┌─────────────────────────────────────┐
                        │         External Data Source         │
                        │  (Massive WS, REST, flat files, etc.)│
                        └──────────────────┬──────────────────┘
                                           │
                          REST backfill + WebSocket streaming
                                           │
                                           ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│                            MARKETSTORE SERVER                                 │
│                                                                              │
│  ┌─────────────────┐     ┌────────────────────────────────────────────────┐ │
│  │  Massive Plugin  │     │              Trigger Pipeline                  │ │
│  │  (BgWorker)      │     │                                                │ │
│  │                  │     │  TRADE write ──► ondiskagg ──► 1Sec OHLCV      │ │
│  │ • WS streaming   │────►│  1Sec write  ──► ondiskagg ──► 1Min OHLCV      │ │
│  │ • REST backfill  │     │  1Min write  ──► ondiskagg ──► 1D   OHLCV      │ │
│  │ • Flat file load │     │                                                │ │
│  │ • Symbol sync    │     │  */1Sec/* write ──► watchlist trigger           │ │
│  │   (PostgreSQL)   │     │  */1Min/* write ──► watchlist trigger           │ │
│  └─────────────────┘     └────────────────────────┬───────────────────────┘ │
│                                                    │                         │
│                                                    ▼                         │
│  ┌────────────────────────────────────────────────────────────────────────┐ │
│  │                     Watchlist Trigger (watchlist.so)                    │ │
│  │                                                                        │ │
│  │  For each tick:                                                        │ │
│  │    1. Read latest bar from disk                                        │ │
│  │    2. Update per-symbol running state (high, low, volume, etc.)        │ │
│  │    3. Evaluate Curator: is this symbol curated?                        │ │
│  │       • YES → stream.Push()      (broadcast to wildcard subscribers)   │ │
│  │       • NO  → stream.PushDirect() (direct subscribers only)            │ │
│  │                                                                        │ │
│  │  Periodically (every 1s):                                              │ │
│  │    4. Run WatchlistStrategy.Rank() for each registered strategy        │ │
│  │    5. Push WATCHLISTS/TimeFrame/NAME updates                           │ │
│  │    6. Push CURATION/TimeFrame/CHANGES if curated set changed           │ │
│  └────────────────────────────────────┬───────────────────────────────────┘ │
│                                       │                                      │
│                                       ▼                                      │
│  ┌────────────────────────────────────────────────────────────────────────┐ │
│  │                    WebSocket Stream (frontend/stream)                   │ │
│  │                                                                        │ │
│  │  Subscriber routing:                                                   │ │
│  │    • Push()       → delivered to ALL matching subscribers              │ │
│  │    • PushDirect() → delivered only to subscribers with a concrete      │ │
│  │                     symbol in their pattern (not wildcards)             │ │
│  └──────────┬─────────────────────┬─────────────────────┬────────────────┘ │
│             │                     │                     │                    │
└─────────────┼─────────────────────┼─────────────────────┼────────────────────┘
              │                     │                     │
              ▼                     ▼                     ▼
     ┌──────────────┐    ┌───────────────────┐    ┌─────────────────┐
     │ Web Frontend  │    │ Mobile App        │    │ Trading System  │
     │ (fa-techan)   │    │ (ta-droid)        │    │ (nautilus)      │
     │               │    │                   │    │                 │
     │ */1Min/OHLCV  │    │ */1Min/OHLCV      │    │ AAPL/1Min/OHLCV │
     │ WATCHLISTS/*  │    │ WATCHLISTS/*      │    │ TSLA/1Min/OHLCV │
     │ CURATION/*    │    │ CURATION/*        │    │ (specific syms) │
     └──────────────┘    └───────────────────┘    └─────────────────┘
```

### Three-Tier Data Model

```
┌─────────────────────────────────────────────────────────────────┐
│  TIER 1: Full Universe (internal)                               │
│  All 10K+ symbols written by the Massive data feeder.           │
│  Not exposed externally. State tracked for all symbols.         │
├─────────────────────────────────────────────────────────────────┤
│  TIER 2: Curated Universe (the public data interface)           │
│  Symbols meeting the Curator's criteria:                        │
│    • Min price threshold (e.g., $0.10)                          │
│    • Min dollar volume rate (liquidity proxy)                   │
│    • Dynamic: sleepy symbols promoted on volume surge           │
│  Subscribers to */TimeFrame/* only see curated symbols.         │
├─────────────────────────────────────────────────────────────────┤
│  TIER 3: Watchlists (ranked subsets of the curated universe)    │
│  Named, ordered lists: TOP_GAINERS, MOMENTUM, SMA_CROSS_UP...  │
│  Pushed periodically under WATCHLISTS/TimeFrame/NAME.           │
└─────────────────────────────────────────────────────────────────┘
```

### Curation-Aware WebSocket Routing

The watchlist trigger acts as the sole outbound WS gateway. It uses two push modes:

| Mode | Function | Who receives | When |
|------|----------|--------------|------|
| Broadcast | `stream.Push()` | All matching subscribers (including `*/1Min/OHLCV` wildcards) | Symbol is curated |
| Direct | `stream.PushDirect()` | Only subscribers with a concrete symbol pattern (e.g., `AAPL/1Min/OHLCV`) | Symbol is NOT curated |

This means:
- A client subscribing to `*/1Min/OHLCV` receives ticks only for curated symbols
- A trading system subscribing to `AAPL/1Min/OHLCV` receives AAPL ticks regardless of curation status (needed for position exit decisions)
- Wildcards in non-symbol positions work as expected: `AAPL/1Min/*` gets all attribute groups for AAPL

---

## Reference Data & Replication

### Reference Data (`sql:`)

When configured with a `sql:` block, MarketStore owns the `market` schema in PostgreSQL (securities, ticker listings, sector/industry classification, index membership, vendor coverage, and daily sync runs):

- The **master** migrates `market` on startup (embedded goose migrations) and runs the daily sync.
- **Plugins** read it via `refdata` (`massive` for symbol universe & backfill coverage; `watchlist` for sector/industry aggregates).
- **Replicas** connect read-only (`market_reader`) to the master's database and never migrate or write.

See [docs/reference-data.md](docs/reference-data.md) and [docs/replication/replica-postgres.md](docs/replication/replica-postgres.md).

### Replication

MarketStore supports master-replica gRPC streaming replication with gapless cursor tracking and ledger healing. Replicas reject external writes (`frontend.ErrorWriter`) and apply only replicated master updates.

- Master instance:
  ```yaml
  replication:
    enabled: true
    listen_port: 5996
    # tls_enabled: true
    # cert_file: "/path/to/server.crt"
    # key_file: "/path/to/server.key"
  ```
- Replica instance:
  ```yaml
  replication:
    master_host: "127.0.0.1:5996"
    # tls_enabled: true
    # cert_file: "/path/to/server.crt"
  ```

See [docs/design/logical_replication_design.md](docs/design/logical_replication_design.md) for architecture details.

---

## Plugins

### Massive (Data Feeder)

`contrib/massive/massive.so` — Background worker that ingests market data. See [contrib/massive/README.md](contrib/massive/README.md).

**Capabilities:**
- WebSocket streaming of real-time trades, quotes, and bars
- REST API backfill for historical 1Min and 1D bars
- Flat file bulk loading
- PostgreSQL-based symbol universe synchronization
- Configurable worker pool for parallel backfill

**Data path:**
```
Massive WS receives trade → writes to SYMBOL/1Sec/TRADE
  → ondiskagg fires: aggregates into SYMBOL/1Sec/OHLCV
    → ondiskagg fires: aggregates into SYMBOL/1Min/OHLCV
      → ondiskagg fires: aggregates into SYMBOL/1D/OHLCV
      → watchlist trigger fires: curation + push to WS subscribers
```

### OnDiskAgg (Aggregation)

`contrib/ondiskagg/ondiskagg.so` — Trigger that aggregates bars into higher timeframes on write. See [contrib/ondiskagg/README.md](contrib/ondiskagg/README.md).

Configured as a chain:
```yaml
triggers:
  - module: ondiskagg.so
    on: "*/1Sec/TRADE"
    config:
      destinations: [1Sec]    # TRADE → 1Sec OHLCV
  - module: ondiskagg.so
    on: "*/1Sec/OHLCV"
    config:
      destinations: [1Min]    # 1Sec → 1Min
  - module: ondiskagg.so
    on: "*/1Min/OHLCV"
    config:
      destinations: [1D]      # 1Min → 1D
```

### Watchlist (Curation + Ranking Framework)

`contrib/watchlist/watchlist.so` — Trigger + BgWorker that replaces `stream.so` as the sole outbound WebSocket gateway.

**Framework architecture:**
```
contrib/watchlist/
  framework/       ← importable Go library (the public API)
    interfaces.go    Curator, WatchlistStrategy interfaces
    registry.go      RegisterCurator(), RegisterWatchlist()
    trigger.go       Fire(): state update → curation → Push/PushDirect
    worker.go        Run(): baselines → ranking loop
    state.go         SymbolStateManager (thread-safe singleton)
    symbol_state.go  SymbolState with Extra map[string]interface{}
    baseline.go      Historical data queries for precomputation
    push.go          Message envelope construction
    rankings.go      Cross-symbol ranking engine
  defaults/        ← shipped implementations
    noop_curator.go    All symbols pass (no filtering)
    pct_change.go      PCT_CHANGE_UP, PCT_CHANGE_DOWN
    volume.go          VOLUME_UP, VOLUME_DOWN
```

**Plugin extensibility:** The default `watchlist.so` registers a no-op curator and four basic strategies. Custom logic lives in a separate repo that imports `contrib/watchlist/framework`, registers its own `Curator` and `WatchlistStrategy` implementations, and compiles a replacement `watchlist.so`.

**Message format:** All WS messages use a consistent envelope:
```json
{"msg_type": "bar|trade|quote|curation_change|watchlist_update", "payload": {...}}
```

### Stream & StreamReplay

- `contrib/stream/stream.so` — Legacy WebSocket push trigger (superseded by `watchlist.so` when curation/ranking is used). See [contrib/stream/README.md](contrib/stream/README.md).
- `contrib/streamreplay/streamreplay.so` — Background worker that replays historical data through the stream on startup or on schedule, useful for testing downstream clients outside market hours. See [contrib/streamreplay/README.md](contrib/streamreplay/README.md).

---

## Configuration

The server is configured via `mkts.yml` (`${ENV_VAR}` expansion is supported). Key sections:

### Server

```yaml
root_directory: data
listen_port: 5993
grpc_listen_port: 5995
timezone: "America/New_York"
log_level: info
stop_grace_period: 0
wal_rotate_interval: 5
```

### Attribute Group Types (Data Schemas)

```yaml
attrgroup_types:
  OHLCV:
    record_type: fixed
    columns:
      - [Open, FLOAT32]
      - [High, FLOAT32]
      - [Low, FLOAT32]
      - [Close, FLOAT32]
      - [Volume, INT64]
  TRADE:
    record_type: variable
    columns:
      - [Price, FLOAT64]
      - [Size, UINT32]
      - [Exchange, BYTE]
      # ...
  QUOTE:
    record_type: variable
    columns:
      - [BidPrice, FLOAT64]
      - [AskPrice, FLOAT64]
      # ...
```

### Triggers

```yaml
triggers:
  # Watchlist trigger: sole outbound WS gateway
  - module: watchlist.so
    on: "*/1Min/*"
    # No config: watchlists and curation are configured on the watchlist
    # bgworker below. Every watchlist the plugin registers runs.

  # Baseline inputs: when a settled date's 1D close or session facts are
  # rewritten (the overnight backfill's official close, late facts, a replica
  # applying its master's rows), the bgworker reloads the baselines that use
  # them on its next ranking tick. Keep them on replicas too.
  - module: watchlist.so
    on: "*/1D/OHLCV"
  - module: watchlist.so
    on: "*/1D/SESSIONS"

  # Aggregation chain
  - module: ondiskagg.so
    on: "*/1Sec/OHLCV"
    config:
      destinations: [1Min]
```

### Background Workers

```yaml
bgworkers:
  - module: watchlist.so
    name: WatchlistBaselines
    config:
      baseline_lookback_days: 60
      median_window: 50
      ranking_interval_ms: 1000
      # Passed to the registered curator. lookback_secs is the window of
      # the dollar volume rate (default 300); the other keys are the
      # curator's own.
      curation:
        min_price: 0.10
        min_dollar_vol_rate: 1000.0
        lookback_secs: 300
      # Per-watchlist settings, keyed by watchlist name.
      strategy_config:
        RELATIVE_VOLUME:
          limit: 50

  - module: massive.so
    name: Massive
    config:
      api_key: ${MASSIVE_API_KEY}
      base_url: "https://api.massive.com"
      ws_server: "wss://socket.massive.com"
      # ...
```

---

## WebSocket Protocol

### Connecting

```
ws://localhost:5993/ws
```

### Subscribing

Send a msgpack-encoded message:
```json
{"action": "subscribe", "tbks": ["*/1Min/OHLCV", "WATCHLISTS/1Min/*"]}
```

Response:
```json
{"action": "subscribed", "tbks": ["*/1Min/OHLCV", "WATCHLISTS/1Min/*"]}
```

### Subscription Patterns

Patterns follow glob syntax with `/` as separator (`*` matches any single segment):

| Pattern | Receives |
|---------|----------|
| `*/1Min/OHLCV` | All curated symbols, 1Min bars |
| `AAPL/1Min/OHLCV` | AAPL specifically (regardless of curation) |
| `AAPL/1Min/*` | All attribute groups for AAPL 1Min |
| `*/1Min/*` | All curated symbols, all attribute groups |
| `WATCHLISTS/1Min/*` | All watchlist ranking updates |
| `WATCHLISTS/1Min/MOMENTUM` | Only MOMENTUM watchlist updates |
| `CURATION/1Min/CHANGES` | Curation set membership changes |

### Message Types

All messages are msgpack-encoded with the structure:
```
{key: "SYMBOL/TimeFrame/AttrGroup", data: {msg_type: "...", payload: {...}}}
```

**Bar tick** (`*/TimeFrame/OHLCV`):
```json
{
  "msg_type": "bar",
  "payload": {
    "symbol": "AAPL",
    "epoch": 1681234567,
    "open": 150.0,
    "high": 151.2,
    "low": 149.8,
    "close": 151.0,
    "volume": 1234567
  }
}
```

**Watchlist update** (`WATCHLISTS/TimeFrame/NAME`):
```json
{
  "msg_type": "watchlist_update",
  "payload": {
    "name": "MOMENTUM",
    "timeframe": "1Min",
    "symbols": [
      {"symbol": "AAPL", "rank": 1, "momentum_score": 8.3, "pct_change": 5.2},
      {"symbol": "NVDA", "rank": 2, "momentum_score": 7.1, "pct_change": 4.8}
    ]
  }
}
```

**Curation change** (`CURATION/TimeFrame/CHANGES`):
```json
{
  "msg_type": "curation_change",
  "payload": {
    "added": [{"symbol": "SMCI", "reason": "meets_criteria"}],
    "removed": [{"symbol": "XYZ", "reason": "below_criteria"}],
    "curated_count": 3847
  }
}
```

---

## Development, Guardrails & Testing

### Repository Structure

```
├── cmd/                    CLI entry points (start, connect, create, estimate, tool)
├── executor/               Storage engine (WAL, writer, reader, caching)
├── planner/                Query planning
├── catalog/                Catalog directory tree management
├── sqlparser/              ANTLR-based SQL query parser
├── uda/                    User-defined aggregates (avg, count, gap, max, min, adjust)
├── frontend/
│   ├── stream/             WebSocket pub/sub (Push, PushDirect, Handler)
│   └── ...                 HTTP REST/JSON-RPC and gRPC endpoints
├── refdata/                PostgreSQL reference data schema, migrations, and sync
├── replication/            Master-replica gRPC streaming, ledger healing, backfill
├── plugins/
│   ├── trigger/            Trigger plugin interface + Record type
│   └── bgworker/           Background worker plugin interface
├── contrib/
│   ├── massive/            Data feeder plugin (backfill + streaming + flat files)
│   ├── ondiskagg/          On-disk aggregation trigger
│   ├── watchlist/          Curation + watchlist framework (`framework/` + `defaults/`)
│   ├── stream/             Legacy stream trigger (superseded by watchlist)
│   ├── streamreplay/       Stream replay worker
│   ├── calendar/           Market calendar helpers
│   └── candler/            Candlestick helpers
├── utils/                  Shared utilities (config, timeframe, IO, logging, pool)
├── internal/
│   ├── di/                 Dependency injection container
│   └── archtest/           Whole-program AST architecture tests & ratchets
├── tools/archlint/         Custom go/analysis analyzers with -fix support
├── docs/                   REST API, reference data, replication, Go conventions
└── tests/integ/            Docker-based integration tests
```

### Architecture Enforcement & Linting

Architectural boundaries and Go conventions are enforced automatically in CI and locally via `make lint`. See [docs/go-architecture-conventions.md](docs/go-architecture-conventions.md) and [docs/REVIEW_BASELINE.md](docs/REVIEW_BASELINE.md).

```bash
# Full architecture + lint gate (archlint + archtest + golangci-lint)
make lint

# Apply machine-applicable archlint fixes
make arch-lint ARCHLINT_FLAGS=-fix

# Deterministic reviewing-agent guardrail scorecard
make review-metrics
```

### Running Tests

```bash
# Race-checked unit tests (all packages except legacy contrib/stream/shelf)
make test-race

# All unit tests (including legacy shelf)
make unit-test

# Reference data tests against PostgreSQL (fails closed when Postgres is missing)
REFDATA_TEST_DSN=postgres://tester@127.0.0.1:5432/postgres make refdata-test

# Stream + watchlist tests specifically
go test -race -v ./frontend/stream/ ./contrib/watchlist/...

# Import/CSV integration tests (requires build)
make build
make import-csv-test

# Docker-based integration tests
make integration-test-jsonrpc
make integration-test-grpc
```

### Building Plugins

All plugins are built as Go `.so` shared objects with matching build flags (`GOFLAGS="-tags=netgo -trimpath"`):

```bash
# Build all active plugins
make plugins

# Build a specific plugin
make -C contrib/watchlist

# Build with debug symbols
make -C contrib/watchlist debug
```

**Important**: Plugins must be compiled with the exact same Go version and `GOFLAGS` (`-tags=netgo -trimpath`) as the main binary. Mismatched build environments cause `plugin.Open()` failures at runtime.

### Adding a New Plugin

1. Create `contrib/myplugin/myplugin.go` (`package main` with a stub `main()`)
2. Export `NewTrigger(conf map[string]interface{}) (trigger.Trigger, error)` or `NewBgWorker(conf map[string]interface{}) (bgworker.BgWorker, error)`
3. Add a `Makefile` that propagates `GOFLAGS="$(GOFLAGS)"` and `-buildmode=plugin` (following `contrib/ondiskagg/Makefile`)
4. Register it in the root `Makefile` `plugins` target
5. Configure it in `mkts.yml` under `triggers:` or `bgworkers:`

See [plugins/README.md](plugins/README.md) for full interface details.

### Useful Make Targets

| Target | Description |
|--------|-------------|
| `make build` | Build server binary + all active plugins |
| `make plugins` | Build active plugin `.so` files only |
| `make install` | Install binary to `$GOPATH/bin` |
| `make lint` | Run `arch-lint`, `arch-test`, and `golangci-lint` |
| `make arch-lint` | Run custom `go/analysis` analyzers (`ARCHLINT_FLAGS=-fix` to auto-fix) |
| `make arch-test` | Run AST architecture ratchets and `analysistest` suites |
| `make review-metrics` | Emit JSON/Markdown guardrail scorecard for reviews |
| `make test-race` | Run race-checked unit tests |
| `make unit-test` | Run all Go unit tests with coverage |
| `make refdata-test` | Run PostgreSQL `refdata` tests (fail-closed) |
| `make integration-test-jsonrpc` | Docker-based integration tests (JSON-RPC) |
| `make integration-test-grpc` | Docker-based integration tests (gRPC) |
| `make import-csv-test` | CSV import/export validation |
| `make fmt` | Format all Go source |
| `make debug` | Build binary and plugins with debug symbols |
