# Agent Handoff Instructions

Read `DESIGN.md` before making structural changes.

## Key Constraints
1. Keep all business logic, domain types, and HTML rendering pure in `app/` (Roc 0.1.0). Never leak raw I/O or Arrow bytes into Roc.
2. Keep `static/arrow-grid.js` minimal and Light-DOM only (no Shadow DOM, no heavy frontend bundler). Preserve `data-ignore-morph` on AG Grid's inner mount `<div>`.
3. Always verify HMAC tickets in `host/src/flight_ws.rs` *before* calling `ws.on_upgrade(...)`.
4. When updating `host/src/ffi.rs`, verify `RocOps` field order against the locally installed `roc` 0.1.0 compiler (`roc glue` / `roc-platform-template-rust`).

## Completed Foundations (`v0.1.0` → `v2.10.0`)
- [x] `host/` Axum 0.8 + Arrow 54 + DataFusion 46 + Parquet 54 + AWS Cedar 4.15 (strict schema validation) + Tonic `rustls` mTLS + OpenTelemetry `tracing`/OTLP builds cleanly with `cargo clippy -- -D warnings`.
- [x] `platform/main.roc` binary `Wire` FFI synced with `host/src/{ffi,wire}.rs` (`OwnedRocModel` + `roc_drop_model`, verified `0` leaked bytes under macOS `leaks`).
- [x] Five air-gapped Light-DOM client islands (`<arrow-grid>`, `<arrow-chart>` Bars/Columns/Scatter, `<arrow-kpi>`, `<arrow-sql-editor>` CodeMirror 6 SQL + Saved Queries + Cedar CLS Schema Explorer + DataFusion `EXPLAIN` viewer, and Admin-only `<arrow-policy-editor>` CodeMirror 6 Cedar policy studio + CSV/Parquet dataset upload).
- [x] Full unit & integration test suite (`mise run test`: 94 Roc + 12 `query-core` + 46 Rust host + 1 Arrow Flight gRPC = 153 tests) + ephemeral-cert Arrow Flight mTLS smoke test (`mise run mtls-smoke`).
- [x] Standalone `flight-server/` verified end-to-end across all 4 pushdown modes, live CDC, mTLS, W3C `traceparent` propagation, dynamic `DATA_DIR` SQL discovery, native `--health-check`, and standard `ListFlights`/`GetSchema`/`GetFlightInfo`.

## Standard Verification Workflow
- `mise run lint` — `roc check` + `cargo clippy -- -D warnings` (workspace: `crates/query-core`, `host/`, `flight-server/`).
- `mise run test` — Run all Roc, `query-core`, Rust host, and Arrow Flight tests.
- `mise run build-all` — Build `./data-explorer` and `./target/release/flight-server`.
- `mise run bench` — Run repeatable 10M-row benchmark suite (`scripts/bench.mjs`).
- `BASE_URL=http://127.0.0.1:<port> CEDAR_POLICY_FILE=<tmp.cedar> node tests/e2e/smoke.spec.mjs` — Run full Playwright E2E suite (Embedded & Arrow Flight modes).
