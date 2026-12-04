# Changelog

All notable changes to **roc-axum-arrow** are documented in this file.

## [Unreleased] — Distributed Flight Uploads, Full Admin Studio, Supply-Chain Attestations, K8s mTLS & Arrow 60 / DataFusion 56
- **Distributed Arrow Flight Upload Parity (`crates/query-core`, `flight-server/`, `host/`, `scripts/mtls-smoke.sh`)**: Added length-prefixed binary `DoAction("upload_dataset")` codec (`ACTION_UPLOAD_DATASET`, 32 MiB limit, `ListActions` discovery, CSV cache invalidation) so `POST /api/datasets/upload` automatically replicates validated `.csv`/`.parquet` uploads over TLS/mTLS gRPC into remote `flight-server` pods with isolated `DATA_DIR`s (returning `"flight_synced": true`).
- **Full Admin Governance Studio (`static/arrow-policy-editor.js`, `static/index.html`, `tests/e2e/smoke.spec.mjs`)**: Added accessible **Compliance Matrix** (`GET /api/cedar/matrix`, role filter + live RLS expressions + CLS hidden columns) and **Live Audit Trail** (`GET /audit/recent`, decision counters/filter + SIEM JSONL export download) tabs inside `<arrow-policy-editor>` with zero new vendor bytes.
- **Supply-Chain Hardening & Zero-Touch Releases (`deny.toml`, `.github/workflows/{ci,release}.yml`)**: Added `cargo-deny` (RustSec advisories, permissive licenses, bans, sources — 0 ignored vulnerabilities) and Kubernetes Kustomize render validation to CI; added BuildKit SPDX SBOM + SLSA build provenance attestations (`actions/attest-build-provenance@v3`) and automatic GitHub Release creation to `release.yml`.
- **Kubernetes Zero-Trust mTLS Overlay (`deploy/k8s-mtls/`)**: Added a `cert-manager` Kustomize overlay provisioning an internal ECDSA CA + `flight-server` `serverAuth` and `data-explorer` `clientAuth` certificates wired to `https://flight-server:8815` and `FLIGHT_TLS_*` env vars.
- **Lockstep Rust Ecosystem Modernization (`Cargo.toml`, `Cargo.lock`)**: Upgraded to Apache Arrow / Parquet / Arrow Flight **60**, Apache DataFusion **56**, Tonic **0.14** (`tls-ring`), OpenTelemetry **0.33** / `tracing-opentelemetry` **0.34**, `reqwest` **0.12** (`rustls-tls-webpki-roots`), `jsonwebtoken` **12** (`rust_crypto`), `hmac` **0.13**, `sha2` **0.11**, `base64` **0.23**, `tower-http` **0.7**, and `prom/prometheus:v3.16.0` — resolving `RUSTSEC-2026-0435` with zero `aws-lc-sys`/`cmake` container dependencies and zero macOS framework symbols for Roc `ld64.lld`.

## [v2.11.0] — Admin Governance Studio, Dataset Upload, Docker Cargo Caching & CI mTLS Verification
- **Multi-Stage Rust Dependency Caching (`Dockerfile`)**: Pre-compiles Cargo workspace dependencies (`Cargo.toml`, `Cargo.lock`, stub sources) before copying application sources so source-only edits reuse compiled Arrow, DataFusion, Parquet, Cedar, Tonic, and OTel BuildKit layers.
- **Cedar-Gated Admin Dataset Upload (`POST /api/datasets/upload`, `host/src/catalog.rs`, `host/src/lib.rs`)**: Allows Admin users (`Action::"ViewAudit"` + `SameOrigin`) to upload `.csv` or `.parquet` files up to 32 MiB via a dedicated route-scoped body limit; validates safe filenames (`DatasetSource::parse`) and parses Parquet metadata / Arrow CSV schemas in memory before atomically writing into `DATA_DIR` and invalidating `DataCatalog` caches for instant SQL Workbench discovery.
- **Admin Governance Studio (`<arrow-policy-editor>`, `PUT /api/cedar/policies`, `app/main.roc`, `static/arrow-policy-editor.js`)**: Pure-Roc Admin-only header button + native `[popover="auto"]` hosting a Light-DOM CodeMirror 6 Cedar policy editor (zero new vendor bytes, custom Cedar `StreamLanguage`) with live strict schema validation + 12-cell preview matrix, atomic save + instant SSE `/sync-caps` hot-reload fanout (`PUT /api/cedar/policies`), and inline `.csv`/`.parquet` dataset upload.
- **End-to-End Arrow Flight Mutual TLS (mTLS) Smoke Test (`scripts/mtls-smoke.sh`, `mise run mtls-smoke`, `.github/workflows/ci.yml`)**: Generates ephemeral CA, server (SAN=`localhost,127.0.0.1`), and client certs via `openssl`, proves plaintext/unauthenticated probes are rejected, and verifies `/readyz` (`"flight":"connected"`) + DataFusion SQL over mTLS Arrow Flight gRPC on both `linux-x86_64` and `linux-arm64` in CI.

## [v2.10.1] — Linux glibc Roc 0.1.0 Linking, CI Caching & Multi-Arch GHCR Release Pipeline
- **Linux `x64glibc` & `arm64glibc` Roc 0.1.0 Linking (`platform/main.roc`, `mise.toml`, `Dockerfile`)**: Explicitly declared Linux PIE CRT startup objects (`Scrt1.o`, `crti.o`, `crtbeginS.o`, `crtendS.o`, `crtn.o`) and glibc/GCC shared libraries (`libc.so`, `libm.so`, `libgcc_s.so.1`) for Roc 0.1.0's `-nostdlib` `ld.lld` invocation, verified across native `linux-x86_64`, `linux-arm64`, and non-root Debian Bookworm multi-arch containers.
- **Rust 1.100 & POSIX CI Portability (`host/src/flight_ws.rs`, `mise.toml`)**: Returned `anyhow::Result` from `collect_flight_batches` to satisfy `clippy::result_large_err` on Rust 1.100+, and switched `mise.toml` scripts to POSIX `set -eu` for `dash` compatibility on Ubuntu ARM64.
- **Faster CI & Multi-Arch GHCR Release Workflow (`.github/workflows/ci.yml`, `.github/workflows/release.yml`)**: Upgraded actions to Node 24 native versions (`checkout@v7`, `mise-action@v5`, `setup-buildx-action@v4`, `build-push-action@v7`), added per-arch `Swatinem/rust-cache@v2` and BuildKit GHA layer caching, and added tag-triggered (`v*`) native `linux/amd64` + `linux/arm64` GHCR publishing.
- **Version & OTLP Manifest Sync**: Synced runtime `/api/version`, OpenAPI ETag, `flight-server --version`, and Kubernetes/Compose manifests (`RUST_LOG`, `LOG_FORMAT`, `OTEL_EXPORTER_OTLP_ENDPOINT`).

## [v2.10.0] — Cross-Arch CI, Strict Cedar Schema Validation, SQL Saved Queries, `<arrow-chart>` Modes & OpenTelemetry Tracing
- **Cross-Architecture CI (`x86_64` + `ARM64`, `.github/workflows/ci.yml`)**: Runs native `ubuntu-latest` (`linux-x86_64`) and `ubuntu-24.04-arm` (`linux-arm64`) matrices covering `mise run lint`, `mise run test`, `mise run build-all`, Playwright E2E (Embedded + Arrow Flight), `scripts/load-bench.mjs`, and multi-arch `linux/amd64` + `linux/arm64` Docker container `/healthz` + `/api/version` smoke tests.
- **Strict AWS Cedar Schema Validation (`policies/schema.cedarschema`, `host/src/authz.rs`)**: Validates `.cedar` policies with `ValidationMode::Strict` on startup, `POST /api/cedar/validate`, and live 500 ms hot-reload — catching action typos, attribute typos, and type mismatches before a policy ever goes live.
- **SQL Workbench Saved Queries & Persistent History (`app/Domain/SqlWorkbench.roc`, `app/main.roc`, `static/arrow-sql-editor.js`)**: Pure-Roc bookmark domain state (`Saved (N)`, `Save Query`, click-to-run, `×` delete) synced seamlessly with browser `localStorage` (`roc_arrow_sql_workbench_v1`) across reloads and tab switches with zero Rust host changes.
- **Upgraded `<arrow-chart>` React 19 Island (`static/arrow-chart.js`, `static/index.html`)**: Added **Bars** (sortable `Value ↓` / `Value ↑` / `A–Z`), **Columns** (vertical distribution), and **Scatter / Bubble** (accessible 2D SVG `Count` vs. `Value` plot) modes with adaptive `light-dark()` theming and preserved click-to-cross-filter.
- **Structured `tracing` + Optional OpenTelemetry OTLP Export (`crates/query-core/src/telemetry.rs`, `host/`, `flight-server/`)**: Unified structured logging (`RUST_LOG`, `LOG_FORMAT=json`) with zero-overhead default when `OTEL_EXPORTER_OTLP_ENDPOINT` is unset, automatic OTLP gRPC span export + graceful shutdown flushing when configured, and W3C `traceparent` + `x-request-id` distributed trace propagation from Axum HTTP → WebSocket → Tonic Arrow Flight gRPC.

## [v2.9.0] — Functional Rust Workspace Refactor (`crates/query-core`), Compile-Time Security Typestates & Rayon Data Plane
- **Shared Cargo Workspace Crate (`crates/query-core`)**: Extracted unified domain newtypes (`DatasetSource`, `RowLimit`, `BatchSize`, `PageRange`), `QuerySpec`, tagged `FlightRpc`, AST-parsed `ReadOnlySql` (`sqlparser`), `ScopedSession → VerifiedPlan`, `DataFrameStage<Filtered → ClsApplied>`, and `QueryError` (`thiserror`) shared between `host/` and `flight-server/`.
- **Compile-Time Security & Protocol Typestates**:
  - `SignedTicket → VerifiedTicket → AuthorizedTicket`, `HmacSecret`, `SessionId`, and sealed `AuthorizedFilter` in `host/src/{tickets,authz}.rs`.
  - `FlightUpgrade<RawUpgrade → OriginChecked → TicketChecked → AuthorizedUpgrade>` and `ArrowWsSession<AwaitingSchema → SchemaSent>` in `host/src/flight_ws.rs`.
  - Composable Axum extractors (`SameOrigin`, `Path<SessionId>`, `AuthenticatedUser`, `AuthorizedAdmin`), `ApiError`, startup-parsed `AllowedOrigins`, `SessionIdentity`, `TeaLifecycle`, `MetricsSnapshot`, and zero-allocation disabled variants (`TokenBucketLimiter`, `FileSink::Disabled`, `FlightTransport::Embedded`).
- **Functional Data Plane & Hot-Path Optimizations**:
  - Extracted deterministic `SyntheticFeed` + generic `sample_primitive<T>` in `host/src/live_feed.rs`.
  - Added private RAII `OwnedRocList` drop guard in `host/src/ffi.rs`, slice-splitting `WireReader` in `host/src/wire.rs`, and `VecDeque` + zero-alloc `LogEntryRef` in `host/src/replay.rs`.
  - Migrated `host/src/catalog.rs` to `RowLoc`/`OrderKey` newtypes, per-batch `BoundPredicate<'a>` hoisting, lazy `filtered_row_indices`, and architecture-agnostic Rayon work-stealing pipelines (removing the 16-worker ceiling for 32–128 core Linux x86_64/ARM64 hosts).
- **Bugs Fixed**: Unified `kpi_summary_schema` (`avg_val`/`min_val`/`max_val`), unified `__auto__` numeric aggregation, accepted both `snake_case`/`camelCase` `PredicateOp` aliases, fixed Flight live-CDC `liveTicks` control field, routed `information_schema` locally in `/export`, enforced fail-closed Cedar CLS on Flight `summary`/`aggregate`, and mapped `QueryError` to proper gRPC `Status` codes.
- **Repeatable Concurrent Load Harness (`scripts/load-bench.mjs`, `mise run load-bench`)**: Added cross-arch DESIGN.md Section 8 concurrent load benchmark; post-FP Arrow Flight Host RSS dropped **24.9%** (`43.0 MB` → `32.3 MB`) and Flight queries improved **-7.7% to -15.5%**.

## [v2.8.0] — 4th Light-DOM Island `<arrow-sql-editor>` (CodeMirror 6 SQL Editor, Cedar CLS Schema Explorer & DataFusion `EXPLAIN` Viewer)
- **4th Air-Gapped Light-DOM Island (`static/arrow-sql-editor.js`, `static/vendor/codemirror-sql.mjs`, `app/main.roc`)**: Replaced the plain `<textarea>` in SQL Workbench with a dedicated `<arrow-sql-editor>` Custom Element powered by a vendored 129 KB gzipped CodeMirror 6 ESM bundle (zero CDN, zero Web Workers, zero CSP relaxations, zero Rust changes required to add the island).
- **Live Cedar CLS-Scoped Autocomplete & Schema Explorer Drawer**: Fetches `GET /api/schema?role=<role>` once per role to populate CodeMirror's PostgreSQL/DataFusion SQL autocomplete and an interactive `Schema (N)` drawer where clicking any Cedar-authorized table or column inserts it at the cursor.
- **SQL Formatter & Cursor Telemetry**: Added zero-dependency string/comment/parenthesis-safe `Format SQL` (`Shift+Alt+F`), `⌘/Ctrl+Enter` Run SQL, `⌘/Ctrl+Shift+Enter` Explain Plan, and live `Ln X, Col Y` cursor telemetry.
- **Integrated Syntax-Highlighted DataFusion `EXPLAIN` Plan Viewer**: Streams `(plan_type, plan)` Arrow IPC over the shared HMAC-authenticated `/ws/flight?mode=paged` ticket (Embedded & Arrow Flight modes) into a read-only CodeMirror 6 viewer with a custom DataFusion plan grammar, physical operator count + RLS/projection pushdown tags, `Both / Logical Plan / Physical Plan` tabs, line-`Wrap` toggle, and `Copy Plan`.
- Updated `DESIGN.md` 4-island topology, OpenAPI (`ETag: "openapi-2.8.0"`), `/api/version`, `flight-server --version`, and Kubernetes tags to **`2.8.0`**.

## [v2.7.0] — Admin Live Cedar Compliance Matrix (`GET /api/cedar/matrix`) & Native `flight-server --health-check` gRPC Probe
- **Admin Live Cedar Governance Matrix (`GET /api/cedar/matrix`)**: Evaluates the live active Cedar policy set across all dynamically discovered `DATA_DIR` datasets × roles (`admin`, `emea_desk`, `iex_trader`), returning machine-verifiable RBAC capabilities, compiled RLS predicates, and CLS hidden columns (gated by `Action::"ViewAudit"`, `403` for non-admin). Added `Cedar Matrix` button in `/docs`.
- **Native Arrow Flight gRPC Health Probe (`flight-server --health-check` & `--version`)**: Added a zero-dependency native gRPC `ListFlights` readiness/healthcheck CLI flag to `flight-server` for container and Kubernetes probes.
- Bumped OpenAPI (`ETag: "openapi-2.7.0"`), `/api/version`, and Kubernetes tags to **`2.7.0`**.

## [v2.6.0] — Full Prometheus RED + WebSocket Saturation Telemetry, `POST /api/query?explain=true` & Enhanced `/docs`
- **Complete Prometheus RED & Saturation Metrics (`host/src/security.rs`, `host/src/flight_ws.rs`, `host/src/lib.rs`)**: Added lock-free `roc_arrow_http_requests_total{status_class="2xx|3xx|4xx|5xx"}` counters and an RAII-tracked `roc_arrow_active_ws_connections` gauge (plus `http_metrics` JSON snapshot on `/metrics`).
- **REST SQL Explain Mode (`POST /api/query?explain=true`)**: Allows REST clients and CI pipelines to inspect Cedar-scoped DataFusion logical & physical query plans directly via `?explain=true`.
- **Enhanced `/docs` & Pure-Roc `API & Ops` Popover**: Added `Explain SQL` and `Simulate Cedar` buttons in `static/docs.html` and added `Version` + `Datasets API` links in `app/main.roc`'s pure-Roc popover.
- Bumped OpenAPI (`ETag: "openapi-2.6.0"`), `/api/version`, and Kubernetes tags to **`2.6.0`**.

## [v2.5.0] — HTTP `Accept` Content Negotiation, SIEM JSONL Audit Export, SQL History Clear & Refreshed `AGENTS.md`
- **HTTP `Accept` Content Negotiation on `POST /api/query`**: When `?format=` is omitted, `POST /api/query` negotiates `application/vnd.apache.arrow.stream`, `application/vnd.apache.parquet`, `text/csv`, `application/x-ndjson`, or `application/json` directly from the HTTP `Accept` header (with explicit `?format=` still taking precedence).
- **SIEM JSONL Audit Stream (`GET /audit/recent?format=jsonl`)**: Added newline-delimited JSON (`application/x-ndjson`) output on Admin-only `/audit/recent` for direct SIEM/compliance ingestion.
- **Pure-Roc SQL Query History Count & Clear (`app/main.roc`)**: Displays `Recent (N)` with a 1-click `Clear` chip (`sql_history_clear`) in pure Roc TEA.
- Refreshed `AGENTS.md` handoff checklist and bumped OpenAPI (`ETag: "openapi-2.5.0"`), `/api/version`, and Kubernetes tags to **`2.5.0`**.

## [v2.4.0] — Air-Gapped Interactive `/docs` OpenAPI Explorer & Runnable Node/PyArrow Client Examples
- **Air-Gapped Interactive API Reference (`GET /docs`, `static/docs.html`)**: Dynamically renders the live OpenAPI 3.1 spec with zero external CDN dependencies, dark/light `light-dark()` CSS, and an interactive Cedar-authorized SQL/datasets/version console showing `X-Query-Elapsed-Ms`, `X-Row-Count`, and `X-Authz-Role` headers. Linked directly from the pure-Roc `API & Ops` popover.
- **Runnable Client Examples (`examples/`)**: Added zero-dependency `examples/query_client.mjs` (Node 22+) and `examples/query_client.py` (Python stdlib + optional `pyarrow.ipc.open_stream` zero-copy decoding) demonstrating `POST /api/query` (JSON & Arrow IPC), `GET /api/datasets`, `GET /api/version`, and `POST /api/cedar/validate`.
- **CI Consolidation**: Simplified `.github/workflows/ci.yml` to invoke `mise run lint` and `mise run build-all`.

## [v2.3.0] — Immutable Vendor Caching, API `no-store`, OpenAPI `ETag`/`304`, `Alt+1..5` Tab Shortcuts & `mise run lint`
- **Smart HTTP `Cache-Control` & `ETag` (`host/src/security.rs`, `host/src/lib.rs`)**:
  - Serves vendored air-gapped client libraries (`/vendor/*`) with `Cache-Control: public, max-age=31536000, immutable` for zero-byte repeat loads.
  - Serves authenticated/data endpoints (`/api/*`, `/audit/*`, `/export`, `/session/*`) with `Cache-Control: no-store`.
  - Serves `GET /openapi.json` with `ETag: "openapi-2.3.0"` and `304 Not Modified` on matching `If-None-Match`.
- **Accessible Keyboard Tab Switching (`app/main.roc`, `static/index.html`)**: Added native `accesskey="1..5"` and `Alt+1..5` quick tab navigation (documented in the pure-Roc `API & Ops` popover).
- **Developer & Ops Ergonomics**: Added `mise run lint` (CI-parity `roc check` + `cargo clippy -- -D warnings`), `mise run flight-build`, and `mise run build-all` in `mise.toml`; exposed rate-limit, timeout, and `ACCESS_LOG_JSON` knobs in `docker-compose.yml`.

## [v2.2.0] — Standard Arrow Flight `GetSchema`/`GetFlightInfo`, Query Metadata Headers & Theme URL Sync
- **Standard Arrow Flight Metadata RPCs (`flight-server/`)**: Implemented `GetSchema`, `GetFlightInfo` (with IPC-encoded Arrow schema and file byte size), and deterministically sorted `ListFlights` for full compatibility with PyArrow, DuckDB, and third-party Arrow Flight clients.
- **Query Execution Metadata Headers**: Attached `X-Query-Elapsed-Ms`, `X-Row-Count`, and `X-Authz-Role` response headers to all `POST /api/query` formats (JSON, NDJSON, CSV, Parquet, Arrow IPC) and `GET /export` downloads.
- **Pure-Roc Theme URL Preservation (`app/main.roc`)**: Added `model_url` so cycling `Dark`/`Light` theme updates the URL via `Cmd.ReplaceUrl` and preserves `?theme=...` across view/filter transitions and `Copy Link`.
- Bumped OpenAPI & `/api/version` to **`2.2.0`** and updated Kubernetes manifest tags.

## [v2.1.0] — Zero-Config Dynamic SQL Table Discovery, SQL Explain URL Sync & `/api/version`
- **Zero-Config Dynamic `DATA_DIR` SQL Table Registration (Embedded + Arrow Flight)**: Dropping any new `.parquet` or `.csv` file into `DATA_DIR` automatically registers it as a Cedar-scoped DataFusion `ViewTable` across Embedded DataFusion, `flight-server`, SQL Workbench, `POST /api/query`, `GET /api/schema`, and `information_schema` — failing closed by default for non-admin roles until permitted by `.cedar` policies, with zero Rust changes and zero restarts.
- **SQL `Explain Plan` URL Deep-Link Preservation**: `/?view=sql&sql_preset=...&explain=on` hydrates and roundtrips cleanly via pure-Roc `model_to_url` + `Copy Link`.
- **Runtime Build Info Endpoint (`GET /api/version`)**: Exposes `{ name, version, uptime_secs, flight_enabled, authn_mode, authz_engine, cedar_policies, query_engine }` and bumps OpenAPI to `2.1.0`.

## [v2.0.0] — Full 3-Island SQL Workbench, Dynamic Catalog Discovery & Production Maturity
- **Full 3-Island Synchronization across ALL 5 Views**: SQL Workbench now renders `<arrow-kpi>`, `<arrow-chart>` (React 19 with preset specs + `__auto__` column auto-detection for custom SQL), and `<arrow-grid>` over shared HMAC tickets in both Embedded DataFusion and Arrow Flight Pushdown modes (hiding the chart cleanly on `EXPLAIN` or Cedar denial).
- **Dynamic `DATA_DIR` Catalog Discovery (`GET /api/datasets`)**: Scans `DATA_DIR` for safe `.parquet` / `.csv` files (deduplicating companion Parquet files), maps canonical SQL aliases, and filters strictly by Cedar `Action::"Query"`, exposing RLS predicates, CLS hidden columns, format, and byte size.
- **Expanded Benchmark Harness (`mise run bench`)**: Measures Control Plane RPS, 10M-row Arrow Flight paging/summary/aggregate, 3-island SQL Workbench join (grid + chart), stateless `POST /api/query` (JSON & zero-copy Arrow IPC), and host/Flight RSS.
- **OpenAPI `2.0.0`**, updated Kubernetes image tags (`v2.0.0`), and full `CHANGELOG.md`.

## [v1.9.0] — HTTP Gzip Compression, Cedar Ops APIs, Native Popover & K8s NetworkPolicy/PDB
- Added `tower-http` transparent `gzip` compression (skipping SSE) and explicit `512 KiB` `DefaultBodyLimit`.
- Added Admin-only `GET /api/cedar/policies` (live `.cedar` source inspection) and `POST /api/cedar/reload` (immediate reload + SSE `/sync-caps` fanout).
- Added pure-Roc zero-JS `API & Ops` top-layer `[popover]` quick-reference using native Invoker Commands (`commandfor`/`command`).
- Hardened `deploy/k8s/` with zero-trust `NetworkPolicy` and `PodDisruptionBudget`.

## [v1.8.0] — Zero-Copy Arrow IPC REST/Export, Cedar Linter & Prometheus Latency Histograms
- Added `format=arrow` (`application/vnd.apache.arrow.stream`) on `POST /api/query` and `GET /export`, plus `Export Arrow` link in `<arrow-kpi>`.
- Added Admin-only `POST /api/cedar/validate` syntax validator with 12-cell `role × dataset` RBAC/RLS/CLS preview matrix.
- Added lock-free Prometheus `roc_arrow_query_duration_ms` latency histogram, opt-in `ACCESS_LOG_JSON=1` structured access logs, and pure-Roc SQL Workbench `Copy cURL`.

## [v1.7.0] — Stateless REST SQL API, Cedar Dry-Run Simulator & Strict Clippy CI
- Added stateless Cedar-scoped `POST /api/query` (`json`, `ndjson`, `csv`, `parquet`) across Embedded DataFusion and Arrow Flight Pushdown.
- Added Admin-only `POST /api/cedar/check` policy dry-run simulator.
- Enabled `roc check` and `cargo clippy -- -D warnings` in GitHub Actions CI.

## [v1.6.0] — Row Detail Inspector, OpenAPI 3.1 & Hardened Kubernetes Manifests
- Added pure-Roc XSS-safe Row Detail Inspector (`.row-detail-grid`) and 1-click `Copy Link` in `#inspector-panel`.
- Added OpenAPI 3.1 (`GET /openapi.json`) and hardened non-root Kustomize manifests in `deploy/k8s/`.

## [v1.5.0] — Resilient Auto-Reconnecting Arrow Flight, `/readyz` & `information_schema`
- Upgraded `FLIGHT_ADDR` channel to self-healing lazy auto-reconnect (`connect_lazy()`) with Kubernetes `GET /readyz`.
- Enabled Cedar CLS-scoped DataFusion `information_schema`, `GET /api/schema`, and `Schema Catalog` preset.

## [v1.4.0] — Air-Gapped CSP, Rate Limiting, Query Timeouts & Pure-Roc Dark Theme
- Added defense-in-depth HTTP security headers, strict air-gapped CSP, `X-Request-Id`, `RATE_LIMIT_RPS`/`EXPORT_RATE_LIMIT_RPM`, and `QUERY_TIMEOUT_SECS`.
- Added zero-JS pure-Roc `System / Dark / Light` theme cycling via CSS `light-dark()` + `:has()`.

## [v1.3.0] — Pure-Rust `rustls` mTLS Arrow Flight & Live `audit_events` SQL Table
- Added pure-Rust `rustls` TLS & mutual TLS (mTLS) between `data-explorer` and `flight-server`.
- Added 1,000-entry live Cedar audit ring buffer, `GET /audit/recent`, and Admin-only `audit_events` virtual DataFusion SQL table.

## [v1.2.0] — OIDC `jwks_uri` Auto-Discovery, SQL `EXPLAIN` Plan & Session Query History
- Added automatic OIDC `jwks_uri` discovery from `OIDC_ISSUER_URL`.
- Added DataFusion `Explain Plan` streaming into `<arrow-grid>`, deduplicated 5-item pure-Roc query history, and `⌘/Ctrl+Enter`.

## [v1.1.0] — Stateless OIDC Authorization Code + PKCE (`S256`) & `mise run bench`
- Added stateless OIDC PKCE `/login`, `/auth/callback`, `/logout`, pure-Roc `Sign Out` link, and repeatable `scripts/bench.mjs`.

## [v1.0.0] — Per-User Cedar RLS+CLS Scoped SQL Views & Graceful Shutdown
- Enforced per-table DataFusion `ViewTable` Cedar RLS+CLS isolation inside SQL Workbench across Embedded and Arrow Flight modes.
- Added graceful `SIGTERM`/`SIGINT` shutdown draining all Roc `OwnedRocModel` sessions via `roc_drop_model`.

## [v0.1.0 – v0.9.0] — Core Foundation
- Pure Roc 0.1.0 native TEA control plane + opaque `Box(Model)` + type-tagged binary `Wire` FFI (`0` leaked bytes).
- Three air-gapped Light-DOM client islands (`<arrow-grid>`, `<arrow-chart>`, `<arrow-kpi>`) with declarative `subscriptions` diffing.
- Out-of-core 10M-row Zstd Parquet, Apache DataFusion 46 joins & VWAP/Notional summaries, standalone Arrow Flight gRPC pushdown (`flight-server/`), live CDC streaming, AWS Cedar 4.15 RBAC/RLS/CLS + live hot-reload, Prometheus `/metrics/prometheus`, Docker Compose, and CI.
