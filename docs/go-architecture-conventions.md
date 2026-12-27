# MarketStore Go Architecture Conventions & Programmatic Enforcement

> **Design North Star:** Preserve and extend the clean Go architecture established by `dakimura` (`internal/di.Container`, small consumer-site interfaces, strict core-vs-plugin boundaries, explicit error handling, black-box `_test` packages) while programmatically blocking architectural drift and agent regressions.

---

## 1. Core Architectural Pillars (`dakimura` Style)

### A. Explicit Lazy-Memoized DI (`internal/di.Container`) — Never New Global Singletons
- `internal/di` ([`internal/di/container.go`](../internal/di/container.go)) is the single composition root wiring `catalog`, `executor`, `frontend`, `replication`, `refdata`, and `sqlparser`.
- Constructors take required dependencies as **explicit parameters** using small consumer-site interfaces (e.g., `frontend.Writer`, `wal.Finder` taking `os.ReadDir`, `backfill.MasterAPI`) — never global singletons.
- Legacy singletons (`executor.ThisInstance`, `utils.InstanceConfig`, `refdata.Default()`) are **strictly forbidden in modern core packages** (`refdata/`, `replication/`, `corpaction/`, `utils/agg/`, `utils/wscodec/`, `plugins/`) by `tools/archlint` (`coreglobals`) and frozen at a **monotonic contraction ratchet** in [`internal/archtest/arch_test.go`](../internal/archtest/arch_test.go) everywhere else.
- Why no `google/wire` or `uber-go/fx`: `internal/di.Container` is small, plain Go, lazily memoized, requires zero code generation, and makes missing required constructor parameters immediate compile errors.

### B. Strict Layer & Core-vs-Plugin Boundaries
```text
cmd/start, cmd/connect, cmd/tool  ──► internal/di (composition root)
                                           │
frontend (RPC/gRPC/REST/WS) ───────────────┼──► catalog / planner / executor (storage engine)
replication (log/ledger/backfill) ─────────┤         │
refdata (Postgres reference data) ─────────┤         ▼
corpaction / uda / sqlparser ──────────────┘    utils/io (ColumnSeries, TimeBucketKey), utils/pool, utils/log, models
                                                     ▲
contrib/* (plugins: massive, ondiskagg, stream,      │
           streamreplay, watchlist, calendar) ───────┘  (depend INWARD only)
```
- **Core packages NEVER import `contrib/*`:** Enforced mechanically by both `.golangci.yml` (`depguard: core-no-contrib`) and `internal/archtest` (`TestArch_CoreNoContribImports`). Only legacy `sqlparser/registry.go` candlers remain in a frozen contraction allowlist.
- **Storage engine purity:** `catalog/`, `planner/`, and `executor/` never import `frontend/`, `refdata/`, or `cmd/` (`depguard: storage-no-frontend-or-refdata`).
- **SQL encapsulation:** `database/sql`, `pgx/v5`, and `goose/v3` live strictly inside `refdata/` (`depguard: no-sql-outside-refdata`).
- **Plugin ABI compatibility:** Host and all `.so` plugins MUST propagate `GOFLAGS="$(GOFLAGS)"` (`-tags=netgo -trimpath`), enforced by `TestArch_PluginBuildABIConsistency`.

### C. Canonical Data Representation & Error/I/O Hygiene
- **Canonical time-series representation:** MarketStore's canonical in-memory types are `utils/io.ColumnSeries`, `utils/io.ColumnSeriesMap`, `utils/io.TimeBucketKey`, `models.{Bar,Trade,Quote}`, and `refdata.Security` — do not duplicate entities into separate DB/domain/wire struct hierarchies or introduce `sqlc`/`genregistry` boilerplate.
- **Replica safety:**
  - `frontend/` MUST write exclusively through the injected `frontend.Writer` (which is `ErrorWriter` on replicas) — never calling `executor.WriteCSM` directly (`TestArch_FrontendUsesInjectedWriter`).
  - Only the master startup path (`internal/di`) may call `refdata.OpenAndMigrate`; replicas and tools MUST use `refdata.Open` + `CheckVersion` (`archlint: masteronlymigrate`).
- **Bounded I/O, checked tzdata, modern errors:**
  - No `http.DefaultClient`, `http.Get`/`Post`/`ListenAndServe`, zero-value `&http.Client{}`, or `&http.Server{}` missing `ReadHeaderTimeout` (`forbidigo` + `archlint: httpbounds`).
  - Never discard `time.LoadLocation` errors (`archlint: tzload`).
  - No `jsoniter` / `modern-go/reflect2` anywhere (`depguard: no-jsoniter`).
  - Use `fmt.Errorf("...: %w", err)` instead of `github.com/pkg/errors` in all modern packages (`depguard: no-pkg-errors-in-modern`).
  - Use `utils/log` instead of `fmt.Print*` outside `cmd/` CLI packages (`forbidigo`).

---

## 2. Three-Layer Programmatic Enforcement Stack

| Layer | Command | What It Enforces |
|---|---|---|
| **1. `golangci-lint` v2** (`.golangci.yml`) | `make lint` | `depguard` layer walls, `forbidigo` (`http.*` globals, `fmt.Print*`), `bodyclose`, `rowserrcheck`, `sqlclosecheck`, `errcheck`, `errorlint`, `nolintlint` (`require-specific`, `require-explanation`), `staticcheck` (`SA*`), `unconvert`, `misspell`. |
| **2. `tools/archlint`** (`go/analysis` + `-fix`) | `make arch-lint` (`ARCHLINT_FLAGS=-fix`) | `masteronlymigrate`, `httpbounds` (with `-fix` for `ReadHeaderTimeout`), `tzload`, `ungatedrefdataskip`, `coreglobals`. Tested with `analysistest` negative + golden-fix fixtures. |
| **3. `internal/archtest`** (AST ratchets) | `make arch-test` | `TestArch_CoreNoContribImports`, `TestArch_FrontendUsesInjectedWriter`, `TestArch_CoreSingletonRatchet` (monotonic contraction), `TestArch_PluginBuildABIConsistency`. |

---

## 3. Quantitative Metrics for Reviewing Agents (`make review-metrics`)

Reviewing agents run `make review-metrics` (`scripts/review-metrics.py`, or `REVIEW_METRICS_ARGS="--markdown --fail-on-findings"`) to get a deterministic scorecard covering `archlint` findings, diff anti-bypass counters (`//nolint`, `_ =`, `t.Skip`, `time.LoadLocation` discards, singleton refs, HTTP globals), touched guardrail paths, ratchet edits, and newly exported 0-caller `internal/*` symbols.
