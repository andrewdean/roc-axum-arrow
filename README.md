# roc-axum-arrow (`v2.12.0`)

A schema-agnostic, zero-WASM, air-gapped financial data explorer combining **Roc 0.1.0**, **Rust (Axum 0.8 + Apache Arrow 60 + Apache DataFusion 56 + Parquet 60 + Arrow Flight gRPC + Rayon + OpenTelemetry)**, **AWS Cedar 4.15 (RBAC + RLS + CLS + Strict Schema Validation)**, and **Datastar 1.0.4 + Apache Arrow JS 18 + AG Grid 33 + React 19 + CodeMirror 6**.

See [DESIGN.md](DESIGN.md) for the full architectural specification, FFI/Wire binary codecs, sequence diagrams, and benchmark profile, [CHANGELOG.md](CHANGELOG.md) for release history (`v0.1.0` → `v2.12.0`), [examples/query_client.mjs](examples/query_client.mjs) / [examples/query_client.py](examples/query_client.py) for zero-copy Arrow IPC & REST SQL clients, or visit `GET /docs` for the air-gapped interactive OpenAPI 3.1 explorer.

---

## Architecture at a Glance

- **Pure-Roc Control Plane (`app/`, `platform/`)** — Compiles to native machine code linked statically with `libhost.a`. All domain ADTs (`Auth`, `Equity`, `Account`, `Trade`, `VenueAnalytics`, `SqlWorkbench`), TEA `init`/`update`/`subscriptions`, declarative `Query` IR (`Eq`/`Contains`/`InList`/`JoinSpec`), URL navigation codec, and XSS-safe HTML views live purely in Roc. Zero Arrow bytes ever cross into Roc.
- **Shared Query Core Crate (`crates/query-core/`)** — Workspace-shared boundary newtypes (`DatasetSource`, `RowLimit`, `BatchSize`, `PageRange`), `QuerySpec`, `FlightRpc` tagged enum, AST-verified `ReadOnlySql`, `ScopedSession → VerifiedPlan`, `DataFrameStage<Filtered → ClsApplied>` typestate, and unified `QueryError` shared between `host/` and `flight-server/`.
- **Compile-Once Generic Rust Host (`host/`)** — Axum 0.8 HTTP/SSE server, per-tab HMAC `SessionId`, opaque `Box(Model)` session lifecycle with `roc_drop_model` cleanup and graceful `SIGTERM`/`SIGINT` draining, type-tagged binary `Wire` FFI, compile-time `FlightUpgrade` + `ArrowWsSession` typestates enforcing pre-upgrade `Origin` + HMAC + Cedar checks, optional HS256/JWKS JWT/OIDC AuthN, authoritative **AWS Cedar 4.15** partial-eval PDP (RBAC + RLS + CLS + live `.cedar` hot-reload + JSONL audit trail), embedded DataFusion 56 / Parquet 60 / Rayon-parallel `DataCatalog` / `LiveFeed` CDC, full 4-mode **Arrow Flight gRPC pushdown proxy (`FLIGHT_ADDR`)** + remote `DoAction("upload_dataset")` replication, CSV/Parquet `/export`, and Prometheus `/metrics/prometheus`.
- **Standalone Arrow Flight gRPC Server (`flight-server/`)** — Out-of-process Apache Arrow Flight + DataFusion 56 + Parquet 60 engine executing `page_meta`, `page`, `aggregate`, `summary`, `live_cdc`, `DoAction("upload_dataset")`, and Cedar-scoped `__sql__` SQL Workbench views remotely over gRPC (~13.9 MB host RSS at 10M-row scale).
- **Air-Gapped Light-DOM Client Islands (`static/`)** — Zero CDN, zero bundler, zero WASM. Five synchronized custom elements (`<arrow-grid>` AG Grid 33 infinite + live CDC, `<arrow-chart>` React 19 + live CDC, `<arrow-kpi>` DataFusion VWAP/Notional + CSV/Parquet/Arrow export, `<arrow-sql-editor>` CodeMirror 6 SQL editor with Cedar CLS-scoped schema autocomplete + syntax-highlighted DataFusion `EXPLAIN` plan viewer, and Admin-only `<arrow-policy-editor>` CodeMirror 6 Governance Studio with Cedar Policy Editor, Compliance Matrix, Live Audit Trail + SIEM JSONL export, and CSV/Parquet dataset upload) isolated with `data-ignore` + `data-ignore-morph`.

---

## Included Views (5 Pure-Roc Tabs)

1. **Equities (`equity-000.csv`, 255 rows)** — [app/Domain/Equity.roc](app/Domain/Equity.roc)
2. **Accounts (`account-000.csv`, 14 rows)** — [app/Domain/Account.roc](app/Domain/Account.roc)
3. **Trades (`trades-10m.csv` / `trades-10m.parquet`, 10M rows + Live CDC Tape)** — [app/Domain/Trade.roc](app/Domain/Trade.roc)
4. **Venue Analytics (`trades-10m ⋈ venues-000` DataFusion SQL Join)** — [app/Domain/VenueAnalytics.roc](app/Domain/VenueAnalytics.roc)
5. **SQL Workbench (Full 3-Island Grid + KPI + React Chart · DataFusion Read-Only `SELECT`/`WITH`/`EXPLAIN`, Cedar `Action::"SqlQuery"` + per-table RLS & CLS views + `Schema Catalog` / `information_schema` + `GET /api/datasets` & `GET /api/schema` + stateless `POST /api/query` JSON/NDJSON/CSV/Parquet/Arrow IPC + Admin-only `audit_events` / `GET /api/cedar/policies` / `POST /api/cedar/{check,validate,reload}` + `Explain Plan` + `Copy cURL` + `Recent` history + `⌘/Ctrl+Enter`)** — [app/Domain/SqlWorkbench.roc](app/Domain/SqlWorkbench.roc)

---

## Governance: AWS Cedar 4.15 RBAC + RLS + CLS

Policies live in [policies/authz.cedar](policies/authz.cedar) (override via `CEDAR_POLICY_FILE`, hot-reloaded live every 500 ms with zero restart):

| Role | Datasets & Row-Level Security (RLS) | Column-Level Security (CLS) | Actions |
| :--- | :--- | :--- | :--- |
| **`admin`** | Unrestricted across all tables + live `audit_events` | Unrestricted | `Query`, `Export`, `LiveTape`, `SqlQuery`, `ViewAudit` (`/audit/recent`, `/api/cedar/{policies,matrix,check,validate,reload}`, `PUT /api/cedar/policies`, `POST /api/datasets/upload`) |
| **`emea_desk`** | Equities (`voting_rights == true`), Accounts (`EUR`/`GBP`), Trades (`NYSE`/`BATS`), Venues | Hides `external_account_number` on `accounts` (grid, export, and SQL Workbench views) | `Query`, `Export`, `SqlQuery` (scoped RLS+CLS views); **`LiveTape` denied (`403`)** |
| **`iex_trader`** | Equities (all), Accounts (`USD`), Trades (`IEX`), Venues | Hides `fee_bps`, `lit_market` on `trades` & `venues` | `Query`, `LiveTape`; **`Export` on trades & `SqlQuery` denied (`403`)** |

---

## Quick Start

### 1. Local Development with `mise`

```bash
mise trust
mise install

# Optional: convert trades-10m.csv (319 MB) -> Zstd trades-10m.parquet (15.9 MB, 20.1x smaller)
mise run convert-parquet

# Build libhost.a once, link ./data-explorer, and start on http://127.0.0.1:3000
mise run run
```

Fast Roc-only iteration (~2s rebuild, zero Cargo invocation, with dev SSE session replay):
```bash
mise run roc-test   # ~4-10 ms (72 pure Roc unit tests)
mise run dev        # Roc-only rebuild + DEV_REPLAY_FILE=.dev-replay.jsonl
```

### 2. Running with the Standalone Arrow Flight gRPC Server

Terminal 1:
```bash
mise run flight-server
# Listens on 127.0.0.1:8815 (override with FLIGHT_BIND_ADDR)
```

Terminal 2:
```bash
FLIGHT_ADDR=http://127.0.0.1:8815 ./data-explorer
# Serves UI on http://127.0.0.1:3000 with full Arrow Flight Pushdown + Live CDC
```

### 3. Docker Compose & Kubernetes (`deploy/k8s/`)

```bash
TICKET_SECRET=$(openssl rand -hex 32) docker compose up --build

# Or launch with local Jaeger (OTLP distributed tracing) + Prometheus metrics:
TICKET_SECRET=$(openssl rand -hex 32) docker compose -f docker-compose.yml -f docker-compose.otel.yml up --build
# App: http://127.0.0.1:3000 · Jaeger UI: http://127.0.0.1:16686 · Prometheus: http://127.0.0.1:9090
```
Starts `flight-server` + `data-explorer` with live-mounted `policies/authz.cedar`, JSONL audit trail (`AUDIT_LOG_FILE`), `/readyz` health checks, OpenAPI 3.1 (`/openapi.json`), and Prometheus `/metrics/prometheus`.

For Kubernetes (non-root, read-only rootfs, zero-trust `NetworkPolicy`, `PodDisruptionBudget`, `/healthz` + `/readyz` probes, live-reloading Cedar `ConfigMap`, Prometheus annotations):
```bash
kubectl apply -k deploy/k8s/

# Or deploy with automatic cert-manager Arrow Flight mutual TLS (mTLS):
kubectl apply -k deploy/k8s-mtls/
```

---

## Testing & Benchmarking

```bash
# Run all 154 unit & integration tests (94 Roc + 13 query-core + 46 Rust host + 1 Arrow Flight gRPC)
mise run test

# Verify Arrow Flight mutual TLS (mTLS) end-to-end with ephemeral CA + server + client certs
mise run mtls-smoke

# Run repeatable benchmark suite (Control Plane RPS, 10M-row Arrow WS, SQL Workbench join, RSS)
mise run bench

# Run DESIGN.md Section 8 concurrent load & data-plane benchmark suite
mise run load-bench

# Run full Playwright E2E suite (zero-CDN, 3-island sync, RLS/CLS, SQL Workbench, Cedar hot-reload, Prometheus)
BASE_URL=http://127.0.0.1:3000 CEDAR_POLICY_FILE=policies/authz.cedar node tests/e2e/smoke.spec.mjs
```

---

## Key Environment Variables

| Variable | Default | Purpose |
| :--- | :--- | :--- |
| `BIND_ADDR` | `127.0.0.1:3000` | HTTP/SSE/WebSocket listen address (`data-explorer`) |
| `DATA_DIR` | `.` | Directory containing `.parquet` / `.csv` datasets |
| `FLIGHT_ADDR` | *(unset)* | Optional Arrow Flight gRPC server URL (`http://...` or `https://...` for TLS/mTLS) |
| `FLIGHT_BIND_ADDR` | `127.0.0.1:8815` | gRPC listen address (`flight-server`) |
| `FLIGHT_TLS_CERT` / `FLIGHT_TLS_KEY` | *(unset)* | PEM server cert & private key for `flight-server` TLS (optional `FLIGHT_TLS_CLIENT_CA` enables **mTLS**) |
| `FLIGHT_TLS_CA_CERT` / `FLIGHT_TLS_DOMAIN` | *(unset)* | Custom PEM CA & optional SNI domain for `data-explorer` → `flight-server` TLS (optional `FLIGHT_TLS_CLIENT_CERT` + `FLIGHT_TLS_CLIENT_KEY` for **mTLS**) |
| `TICKET_SECRET` | `dev-only-secret` | HMAC-SHA256 signing key (required non-default when `APP_ENV=production`) |
| `APP_ENV` | `development` | Set to `production` to enforce non-default `TICKET_SECRET` |
| `ALLOWED_ORIGIN` | *(matches `Host`)* | Optional comma-separated allowed `Origin` values for CSRF/CSWSH guard |
| `CEDAR_POLICY_FILE` | `policies/authz.cedar` | External `.cedar` policy file (hot-reloaded every 500 ms) |
| `AUDIT_LOG_FILE` | *(unset)* | Optional path for structured JSONL Cedar authorization audit logs |
| `AUTH_JWT_SECRET` | *(unset)* | Optional HS256/384/512 JWT signing secret (enables fail-closed AuthN & role lock) |
| `AUTH_JWKS_URL` | *(unset)* | Optional OIDC JWKS URL for RS256/ES256 JWT verification (`AUTH_JWT_ISSUER`, `AUTH_JWT_AUDIENCE`) |
| `OIDC_ISSUER_URL` | *(unset)* | Enables OIDC Authorization Code + PKCE (`S256`) login (`/login`, `/auth/callback`, `/logout`) and auto-discovers `jwks_uri` when `AUTH_JWKS_URL` is unset |
| `OIDC_CLIENT_ID` | *(unset)* | OIDC client ID (required with `OIDC_ISSUER_URL` & `OIDC_REDIRECT_URI`; optional `OIDC_CLIENT_SECRET`, `OIDC_SCOPES`) |
| `OIDC_REDIRECT_URI` | *(unset)* | OIDC callback URL (e.g. `https://app.example.com/auth/callback`) |
| `SESSION_IDLE_TTL_SECS` | `300` | Idle disconnected TEA session eviction timeout |
| `QUERY_TIMEOUT_SECS` | `30` | Timeout for SQL Workbench queries & `/export` (`408 Request Timeout` / clean WS error) |
| `RATE_LIMIT_RPS` | `0` *(off)* | Optional global per-client token-bucket rate limit (`429 Too Many Requests` + `Retry-After`) |
| `EXPORT_RATE_LIMIT_RPM` | `60` | Per-client `/export` & `/api/query` rate limit (requests/min, burst `20`) |
| `ACCESS_LOG_JSON` | `0` *(off)* | Set to `1` to emit structured JSON HTTP access logs (`request_id`, `method`, `path`, `status`, `latency_ms`) |
| `RUST_LOG` | `info` | Tracing filter directive (e.g. `debug,datafusion=warn`) |
| `LOG_FORMAT` | `compact` | Set to `json` for structured JSON `tracing` logs |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | *(unset)* | Optional OTLP gRPC collector endpoint (e.g. `http://127.0.0.1:4317`); zero OTLP overhead when unset (`OTEL_SERVICE_NAME` overrides service name) |
| `DEV_REPLAY_FILE` | *(unset)* | Optional dev SSE action replay log (set automatically by `mise run dev`) |

---

## Available `mise` Tasks

| Task | Description |
| :--- | :--- |
| `mise run check` | Type-check Roc (`platform/`, `app/`) and Rust (`host/`) |
| `mise run lint` | Run CI-parity `roc check` + `cargo clippy --workspace --all-targets -- -D warnings` |
| `mise run test` | Run all 150 tests (`host-test`, `flight-test`, `roc-test`) |
| `mise run build-all` | Build both `./data-explorer` and `./target/release/flight-server` |
| `mise run bench` | Run repeatable Control Plane + 10M-row Arrow WS + SQL Workbench + RSS benchmark |
| `mise run load-bench` | Run DESIGN.md Section 8 concurrent load & data-plane benchmark |
| `mise run host-build` | Build generic `libhost.a` (cached via `sources`/`outputs`) |
| `mise run roc-build` | Link `./data-explorer` against prebuilt `libhost.a` (zero Cargo) |
| `mise run dev` | Fast Roc-only `roc run app/main.roc` with SSE action replay |
| `mise run build` | Ensure `libhost.a` is up-to-date, then link `./data-explorer` |
| `mise run run` | Ensure `libhost.a` is up-to-date, then start `./data-explorer` |
| `mise run flight-server` | Launch standalone Arrow Flight gRPC server (`flight-server/`) |
| `mise run convert-parquet` | Convert `trades-10m.csv` → Zstd `trades-10m.parquet` |
