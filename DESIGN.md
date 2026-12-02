# Architecture & Design Specification: Roc + Axum + Datastar + Arrow Flight

## 1. Core Architectural Split

| Plane | Owner | Responsibility | Transport |
| :--- | :--- | :--- | :--- |
| **Control Plane** | **Roc 0.1.0 (TEA)** | Domain ADTs, *parse don't validate*, authorization rules, pure `update` transitions, HTML view rendering | Datastar HTTP (`POST`/`QUERY`) + SSE (`PatchElements` / `PatchSignals`) |
| **Data Plane** | **Rust / Axum 0.8** | Arrow Flight `DoGet` gRPC client, HMAC ticket verification, schema-once Arrow IPC framing, backpressure | gRPC (`arrow-flight`) -> WebSocket Binary frames |
| **Client Island** | **Light-DOM `<arrow-grid>`** | Decodes Arrow IPC frames, feeds AG Grid via `applyTransactionAsync`, bubbles selection/sort/filter events | `apache-arrow` JS + AG Grid + Datastar `data-on-*` |

**Key invariant:** Raw Arrow `RecordBatch` bytes never cross the Roc FFI boundary. Roc deals exclusively in typed domain metadata (`Dataset`, `GridQuery`, `RowId`) and opaque `FlightTicket` values.

## 2. Roc TEA & DDD Contract

- **Opaque nominal types (`::`)** in `app/Domain/Grid.roc` (`FlightTicket`, `RowId`) prevent unvalidated strings from entering domain logic.
- **Sum + Product ADTs** (`Dataset`, `SortDir`, `SortableCol`, `GridQuery`) make illegal states unrepresentable.
- **Pure `Cmd` effects:** `update : Model, Event -> (Model, List(Cmd))` performs zero direct I/O; it returns declarative `Cmd` values (`MintFlightTicket`, `PatchElements`) interpreted asynchronously by the Rust/Axum host.

## 3. Rust <-> Roc FFI Boundary (`host/src/ffi.rs`)

- Uses a single JSON-encoded `RocBytes` (`List(U8)`) envelope across `roc__step` so domain ADT changes do not require regenerating C structs during prototyping.
- Passes `RocOps` with `roc_alloc`, `roc_dealloc`, `roc_realloc`, `roc_dbg`, `roc_expect_failed`, and `roc_crashed`.
- **Scaling path:** Pass a per-request `bumpalo::Bump` arena pointer via `RocOps.env` to make per-request deallocation O(1).
- **Thread-safety:** Roc reference counts are non-atomic. Keep each `step_tea` call self-contained via serialized state snapshots (as implemented here) or pin opaque `Model` pointers to a single-threaded `LocalSet` actor.

## 4. Security: HMAC-Signed Flight Tickets (`host/src/tickets.rs`)

1. User triggers a dataset/filter/sort change via Datastar.
2. Roc parses and authorizes the query, emitting `Cmd::MintFlightTicket { dataset, filter }`.
3. Rust mints `<base64url(json_claims)>.<base64url(hmac_sha256)>` with a short TTL (300s) and feeds `Event::TicketMinted { ticket }` back into Roc.
4. Roc renders `<arrow-grid ticket="...">` and patches it via Datastar SSE.
5. `<arrow-grid>`'s `attributeChangedCallback` opens `/ws/flight?ticket=...`.
6. Axum verifies the HMAC signature and expiry **before** upgrading to WebSocket (`401 Unauthorized` on failure).

## 5. Streaming Arrow IPC Protocol (`host/src/flight_ws.rs` & `static/arrow-grid.js`)

Each binary WebSocket message has a 1-byte opcode prefix followed by raw Arrow IPC bytes:

| Opcode | Meaning | Payload |
| :--- | :--- | :--- |
| `0x00` | `Schema` | Arrow IPC Schema FlatBuffer (sent once per connection) |
| `0x01` | `Add` | Delta `RecordBatch` IPC bytes -> `applyTransactionAsync({ add })` |
| `0x02` | `Upsert` | Delta `RecordBatch` IPC bytes -> split into `{ add, update }` via `getRowNode` |
| `0x03` | `Remove` | Delta `RecordBatch` IPC bytes -> `applyTransactionAsync({ remove })` |

**Zero-lag decoding trick:** `arrow-grid.js` caches the `0x00` schema bytes and passes `[this.schemaBytes, deltaBytes]` synchronously to `tableFromIPC(...)` on every delta frame, avoiding the 1-frame lookahead stall present in `apache-arrow` JS's async `RecordBatchReader`.

**Morph protection:** `<arrow-grid>` uses Light DOM (no Shadow DOM) so global AG Grid CSS applies directly. Its inner mount `<div>` carries `data-ignore-morph` so Datastar can update the `ticket` attribute on `<arrow-grid>` without destroying the mounted AG Grid instance.
