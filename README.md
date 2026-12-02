# roc-axum-arrow — Equity Explorer

Example application combining:

- **Roc 0.1.0** (`app/`, `platform/`) — Pure TEA (Model-View-Update) + Domain-Driven Design (opaque nominal types `FlightTicket` and `RowId`, sum/product ADTs `Dataset`, `VotingFilter`, `GridQuery`, pure HTML rendering, and pure JSON FFI envelope).
- **Rust / Axum 0.8 + Datastar 1.0.4 (`datastar` 0.4)** (`host/`) — Control-plane HTTP/SSE host with pre-upgrade HMAC-SHA256 Arrow Flight tickets and Roc `0.1.0` C-ABI runtime symbols.
- **Arrow IPC -> Binary WebSocket Bridge** (`host/src/flight_ws.rs`, `host/src/equity_csv.rs`) — Loads `equity-000.csv` (255 equity instruments) into Apache Arrow `RecordBatch`es, applies Roc-authorized share-class/voting filters and server-side sort/column filters, and streams schema-once Arrow IPC with a 1-byte transaction opcode (`0x00` Schema, `0x01` Add, `0x02` Upsert, `0x03` Remove). Set `FLIGHT_ADDR` to bridge to an external Arrow Flight gRPC server instead.
- **Light-DOM `<arrow-grid>` Web Component** (`static/arrow-grid.js`) — Minimal zero-bundler custom element decoding Arrow IPC synchronously into AG Grid v33 (`applyTransactionAsync`) with `data-ignore-morph` protection.
- **Mise (`mise.toml`)** — Bootstraps `roc 0.1.0` and `rust stable` and provides all build/check/test/run tasks.

## Quick Start with `mise`

1. **Install toolchains (`roc 0.1.0` + `rust stable`):**
   ```bash
   mise trust
   mise install
   ```
2. **Check & run unit tests (Roc + Rust):**
   ```bash
   mise run check
   mise run test
   ```
3. **Build & run the server:**
   ```bash
   mise run run
   ```
   Or build the native binary (`./equity-explorer`):
   ```bash
   mise run build
   ```
   - By default (when `FLIGHT_ADDR` is unset), `/ws/flight` streams Arrow IPC `RecordBatch`es directly from `EQUITY_CSV_PATH` (default: `equity-000.csv`).
   - To connect to a live Arrow Flight gRPC server:
     ```bash
     FLIGHT_ADDR="http://127.0.0.1:50051" TICKET_SECRET="change-me" mise run run
     ```
4. Open `http://127.0.0.1:3000`.

## Available `mise` Tasks

| Task | Description |
| :--- | :--- |
| `mise run check` | Type-check both Roc (`platform/`, `app/`) and Rust (`host/`) |
| `mise run test` | Run all Roc (`roc test`) and Rust (`cargo test`) unit tests |
| `mise run host-build` | Build `libhost.a` and install into `platform/targets/<target>/` |
| `mise run build` | Build `libhost.a` and link the native `equity-explorer` binary |
| `mise run run` | Build `libhost.a` and launch the Roc + Axum server |
