# Agent Handoff Instructions

Read `DESIGN.md` before making structural changes.

## Key Constraints
1. Keep all business logic, domain types, and HTML rendering pure in `app/` (Roc 0.1.0). Never leak raw I/O or Arrow bytes into Roc.
2. Keep `static/arrow-grid.js` minimal and Light-DOM only (no Shadow DOM, no heavy frontend bundler). Preserve `data-ignore-morph` on AG Grid's inner mount `<div>`.
3. Always verify HMAC tickets in `host/src/flight_ws.rs` *before* calling `ws.on_upgrade(...)`.
4. When updating `host/src/ffi.rs`, verify `RocOps` field order against the locally installed `roc` 0.1.0 compiler (`roc glue` / `roc-platform-template-rust`).

## Immediate Next Tasks
- [ ] Run `cargo check --manifest-path host/Cargo.toml` and resolve any crate/MSRV adjustments.
- [ ] Sync `platform/main.roc` `step_for_host` JSON serialization helpers with `host/src/ffi.rs`.
- [ ] Add `roc test` unit tests for `app/Domain/Grid.roc` and `app/main.roc` (`update` transitions).
- [ ] Point `FLIGHT_ADDR` to your real Arrow Flight server and verify end-to-end streaming.
