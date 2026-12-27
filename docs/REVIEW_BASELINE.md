# MarketStore Adversarial Reviewing Agent Baseline

> **Mission:** Assume CI checked compilation and formatting. Spend review effort hunting **architectural drift, guardrail bypasses, concurrency bugs, replica-safety violations, and silent test skips**.
> Paired with [`AGENTS.md`](../AGENTS.md) and [`docs/go-architecture-conventions.md`](go-architecture-conventions.md).

## Verdict Protocol

- **`VERDICT: APPROVE`** — Zero unresolved defects across all sections below AND `make lint`, `make arch-test`, `make test-race`, and `make review-metrics` passed with zero skips on touched Postgres/refdata paths.
- **`VERDICT: REQUEST_CHANGES`** — Any guardrail bypass, core→contrib coupling, new global singleton, replica write leak, silent Postgres test skip, or unverified claim. Cite exact `file:line` and required fix.

---

## 1. Anti-Bypass Audit

Run `make review-metrics REVIEW_METRICS_ARGS="--markdown --fail-on-findings"` first and inspect every non-zero counter:

- **`//nolint` directives:** Reject blanket `//nolint` or directives lacking a specific linter name and concrete explanation.
- **Ratchet & config weakening:** Scrutinize any diff touching `.golangci.yml`, `internal/archtest/arch_test.go` (`coreSingletonRatchet`, `allowedCoreContribImports`), `tools/archlint/`, `Makefile`, or `.github/workflows/`. Ratchets may only contract — never raise a ceiling without explicit justification.
- **Silent Postgres test skips:** Any test touching `refdata/` must fail closed when `REFDATA_REQUIRE_POSTGRES_TESTS=1` (via `refdatatest.NewDatabase`). Confirm `make refdata-test` actually executed (not skipped) when `refdata/` is touched.
- **Zero-caller dead facades:** Reject newly exported `internal/*` types/functions with 0 non-test callers.

## 2. `dakimura` DI & Boundary Audit

- **No new global singletons:** Dependencies must flow through `internal/di.Container` constructor parameters — reject new package-level mutable state, `executor.ThisInstance`, `utils.InstanceConfig`, or `refdata.Default()` references in core packages.
- **Strict inward dependencies:** Core packages never import `contrib/*`; storage (`catalog`/`planner`/`executor`) never imports `frontend`/`refdata`/`cmd`; SQL/pgx/goose stays inside `refdata/`.
- **Replica & migration safety:**
  - Every `frontend/` write path must go through injected `frontend.Writer` (so replicas fail closed via `ErrorWriter`), never `executor.WriteCSM`.
  - Only `internal/di` (master startup) may invoke `refdata.OpenAndMigrate`; replicas and CLI tools must call `refdata.Open` + `CheckVersion`.

## 3. Reliability, Concurrency & Resource Hygiene

- **Bounded HTTP & resources:** Every outbound HTTP call uses an explicit `*http.Client` with timeouts and closes `resp.Body` (guarding `resp != nil` on dial errors); every `&http.Server{}` sets `ReadHeaderTimeout`; SQL `rows.Err()` is checked.
- **Timezone & financial correctness:** Never discard `time.LoadLocation` errors; market-day boundaries use `America/New_York` (`calendar.Nasdaq.Tz()`), never host-local timezone.
- **Race safety:** Every modified package outside legacy `contrib/stream/shelf` must pass `go test -race -count=1`.
- **Plugin ABI:** Any plugin `Makefile` change must preserve `GOFLAGS="$(GOFLAGS)"` (`-tags=netgo -trimpath`) and `-buildmode=plugin`.

## 4. Exact Verification Commands

```bash
make lint                                                  # arch-lint + arch-test + golangci-lint
make test-race                                             # -race across all packages except legacy shelf
make review-metrics REVIEW_METRICS_ARGS="--markdown --fail-on-findings"
# When touching refdata/, internal/di/refdata.go, or contrib/massive refdata wiring:
REFDATA_TEST_DSN=postgres://postgres@127.0.0.1:5432/postgres make refdata-test
```
