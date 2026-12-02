#!/usr/bin/env python3
from pathlib import Path
import stat

ROOT = Path(".") if Path.cwd().name == "roc-axum-arrow" else Path("roc-axum-arrow")
FENCE = "`" * 3

FILES = {
    "README.md": r'''# roc-axum-arrow

Prototype workspace combining:

- **Roc 0.1.0** — Pure TEA (Model-View-Update) + Domain-Driven Design (opaque types, sum/product ADTs, *parse don't validate*, *making illegal states unrepresentable*).
- **Rust / Axum 0.8 + Datastar 1.0.4 (`datastar` 0.4.2)** — Control-plane HTTP/SSE host with HMAC-signed Arrow Flight tickets.
- **Arrow Flight -> Binary WebSocket Bridge** — Schema-once streaming Arrow IPC (`arrow-ipc` + `arrow-flight`) with a 1-byte transaction opcode (`0x00` Schema, `0x01` Add, `0x02` Upsert, `0x03` Remove).
- **Light-DOM `<arrow-grid>` Web Component** — Minimal JS (~100 lines, zero bundler) decoding Arrow IPC into AG Grid via `applyTransactionAsync` and bubbling selection/query events back to Datastar -> Roc.

## Quick Start

1. **Prerequisites:**
   - Rust toolchain (MSRV 1.89+ for `datastar` 0.4.2)
   - Roc `0.1.0` (`roc` on `PATH`)
2. **Sync Roc ABI glue (first time):**
   Verify `host/src/ffi.rs`'s `RocOps` layout against your installed Roc `0.1.0` (`lukewilliamboswell/roc-platform-template-rust` / `roc glue`).
3. **Build & Run:**
   __FENCE__bash
   ./scripts/build.sh
   __FENCE__
   - By default (when `FLIGHT_ADDR` is unset), `/ws/flight` streams mock Arrow `RecordBatch` ticks every 250ms.
   - To connect to a live Arrow Flight server:
     __FENCE__bash
     FLIGHT_ADDR="http://127.0.0.1:50051" TICKET_SECRET="change-me" ./scripts/build.sh
     __FENCE__
4. Open `http://127.0.0.1:3000`.
''',

    "DESIGN.md": r'''# Architecture & Design Specification: Roc + Axum + Datastar + Arrow Flight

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
''',

    "AGENTS.md": r'''# Agent Handoff Instructions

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
''',

    "scripts/build.sh": r'''#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "==> Building Rust Axum host staticlib..."
cargo build --release --manifest-path "${ROOT_DIR}/host/Cargo.toml"

mkdir -p "${ROOT_DIR}/platform/targets"
cp "${ROOT_DIR}/host/target/release/libhost.a" "${ROOT_DIR}/platform/targets/libhost.a"

echo "==> Building & running Roc 0.1.0 application..."
cd "${ROOT_DIR}"
roc run app/main.roc
''',

    "host/Cargo.toml": r'''[package]
name = "roc-axum-host"
version = "0.1.0"
edition = "2024"

[lib]
name = "host"
crate-type = ["staticlib"]

[dependencies]
anyhow = "1"
arrow-array = "54"
arrow-flight = "54"
arrow-ipc = "54"
arrow-schema = "54"
axum = { version = "0.8", features = ["ws"] }
base64 = "0.22"
datastar = { version = "0.4.2", features = ["axum"] }
futures-util = "0.3"
hmac = "0.12"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
sha2 = "0.10"
tokio = { version = "1", features = ["full"] }
tokio-stream = { version = "0.1", features = ["sync"] }
tonic = "0.12"
tower-http = { version = "0.6", features = ["fs"] }
''',

    "host/src/ffi.rs": r'''use serde::{Deserialize, Serialize};
use std::{
    alloc::{alloc, dealloc, realloc, Layout},
    ffi::c_void,
    ptr,
    slice,
};

/// C-ABI layout for Roc's `List(U8)` (ptr, len, capacity).
#[repr(C)]
pub struct RocBytes {
    ptr: *mut u8,
    len: usize,
    cap: usize,
}

impl RocBytes {
    pub fn empty() -> Self {
        Self {
            ptr: ptr::null_mut(),
            len: 0,
            cap: 0,
        }
    }

    pub fn as_slice(&self) -> &[u8] {
        if self.ptr.is_null() || self.len == 0 {
            &[]
        } else {
            unsafe { slice::from_raw_parts(self.ptr, self.len) }
        }
    }
}

/// Host memory & runtime hooks passed into Roc 0.1.0 entrypoints.
/// Verify field order against `roc glue` for your exact Roc 0.1.0 build.
#[repr(C)]
pub struct RocOps {
    pub env: *mut c_void,
    pub roc_alloc: unsafe extern "C" fn(*mut RocAlloc, *mut c_void),
    pub roc_dealloc: unsafe extern "C" fn(*mut RocDealloc, *mut c_void),
    pub roc_realloc: unsafe extern "C" fn(*mut RocRealloc, *mut c_void),
    pub roc_dbg: unsafe extern "C" fn(*const RocDbg, *mut c_void),
    pub roc_expect_failed: unsafe extern "C" fn(*const RocExpectFailed, *mut c_void),
    pub roc_crashed: unsafe extern "C" fn(*const RocCrashed, *mut c_void),
}

#[repr(C)]
pub struct RocAlloc {
    pub alignment: usize,
    pub length: usize,
    pub answer: *mut c_void,
}

#[repr(C)]
pub struct RocDealloc {
    pub alignment: usize,
    pub ptr: *mut c_void,
}

#[repr(C)]
pub struct RocRealloc {
    pub alignment: usize,
    pub new_length: usize,
    pub answer: *mut c_void,
}

#[repr(C)]
pub struct RocDbg {
    pub utf8_bytes: *const u8,
    pub len: usize,
}

#[repr(C)]
pub struct RocExpectFailed {
    pub utf8_bytes: *const u8,
    pub len: usize,
}

#[repr(C)]
pub struct RocCrashed {
    pub utf8_bytes: *const u8,
    pub len: usize,
}

const HEADER_SIZE: usize = std::mem::size_of::<usize>();

unsafe extern "C" fn host_alloc(args: *mut RocAlloc, _env: *mut c_void) {
    unsafe {
        let a = &mut *args;
        let align = a.alignment.max(std::mem::align_of::<usize>());
        let total = a.length + align;
        let layout = Layout::from_size_align(total, align).expect("valid alloc layout");
        let raw = alloc(layout);
        assert!(!raw.is_null(), "OOM in roc_alloc");

        let data_ptr = raw.add(align);
        *(data_ptr.sub(HEADER_SIZE) as *mut usize) = total;
        a.answer = data_ptr as *mut c_void;
    }
}

unsafe extern "C" fn host_dealloc(args: *mut RocDealloc, _env: *mut c_void) {
    unsafe {
        let a = &*args;
        if a.ptr.is_null() {
            return;
        }
        let align = a.alignment.max(std::mem::align_of::<usize>());
        let data_ptr = a.ptr as *mut u8;
        let total = *(data_ptr.sub(HEADER_SIZE) as *const usize);
        let raw = data_ptr.sub(align);
        let layout = Layout::from_size_align(total, align).expect("valid dealloc layout");
        dealloc(raw, layout);
    }
}

unsafe extern "C" fn host_realloc(args: *mut RocRealloc, _env: *mut c_void) {
    unsafe {
        let a = &mut *args;
        let align = a.alignment.max(std::mem::align_of::<usize>());
        let old_data = a.answer as *mut u8;
        let old_total = *(old_data.sub(HEADER_SIZE) as *const usize);
        let old_raw = old_data.sub(align);
        let old_layout = Layout::from_size_align(old_total, align).expect("valid old layout");

        let new_total = a.new_length + align;
        let new_raw = realloc(old_raw, old_layout, new_total);
        assert!(!new_raw.is_null(), "OOM in roc_realloc");

        let new_data = new_raw.add(align);
        *(new_data.sub(HEADER_SIZE) as *mut usize) = new_total;
        a.answer = new_data as *mut c_void;
    }
}

unsafe extern "C" fn host_dbg(args: *const RocDbg, _env: *mut c_void) {
    unsafe {
        let s = slice::from_raw_parts((*args).utf8_bytes, (*args).len);
        eprintln!("[roc dbg] {}", String::from_utf8_lossy(s));
    }
}

unsafe extern "C" fn host_expect_failed(args: *const RocExpectFailed, _env: *mut c_void) {
    unsafe {
        let s = slice::from_raw_parts((*args).utf8_bytes, (*args).len);
        eprintln!("[roc expect failed] {}", String::from_utf8_lossy(s));
    }
}

unsafe extern "C" fn host_crashed(args: *const RocCrashed, _env: *mut c_void) {
    unsafe {
        let s = slice::from_raw_parts((*args).utf8_bytes, (*args).len);
        panic!("[roc crashed] {}", String::from_utf8_lossy(s));
    }
}

fn make_roc_ops() -> RocOps {
    RocOps {
        env: ptr::null_mut(),
        roc_alloc: host_alloc,
        roc_dealloc: host_dealloc,
        roc_realloc: host_realloc,
        roc_dbg: host_dbg,
        roc_expect_failed: host_expect_failed,
        roc_crashed: host_crashed,
    }
}

unsafe extern "C" {
    fn roc__step(
        ops: *mut RocOps,
        req_ptr: *const u8,
        req_len: usize,
        out_ptr: *mut RocBytes,
    );
}

#[derive(Serialize)]
struct StepRequest<'a> {
    state_b64: String,
    event: HostEvent<'a>,
}

#[derive(Serialize)]
#[serde(tag = "type")]
pub enum HostEvent<'a> {
    HttpAction { path: &'a str, signals_json: &'a str },
    TicketMinted { ticket: &'a str },
}

#[derive(Deserialize)]
pub struct StepResponse {
    pub next_state_b64: String,
    pub cmds: Vec<HostCmd>,
}

#[derive(Deserialize)]
#[serde(tag = "type")]
pub enum HostCmd {
    MintFlightTicket { dataset: String, filter: String },
    PatchElements { selector: String, html: String },
}

pub fn step_tea(state_b64: &str, event: HostEvent<'_>) -> anyhow::Result<StepResponse> {
    let req_bytes = serde_json::to_vec(&StepRequest {
        state_b64: state_b64.to_owned(),
        event,
    })?;

    let mut ops = make_roc_ops();
    let mut out = RocBytes::empty();

    unsafe {
        roc__step(&mut ops, req_bytes.as_ptr(), req_bytes.len(), &mut out);
    }

    let resp: StepResponse = serde_json::from_slice(out.as_slice())?;
    Ok(resp)
}
''',

    "host/src/tickets.rs": r'''use anyhow::{anyhow, bail, Result};
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine};
use hmac::{Hmac, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use std::time::{SystemTime, UNIX_EPOCH};

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlightTicketClaims {
    pub session_id: String,
    pub dataset: String,
    pub filter: String,
    pub exp_unix: u64,
}

#[derive(Clone)]
pub struct TicketSigner {
    secret: Vec<u8>,
}

impl TicketSigner {
    pub fn new(secret: impl Into<Vec<u8>>) -> Self {
        Self {
            secret: secret.into(),
        }
    }

    /// Mints `<base64url(json_claims)>.<base64url(hmac_sha256)>`.
    pub fn mint(
        &self,
        session_id: String,
        dataset: String,
        filter: String,
        ttl_secs: u64,
    ) -> Result<String> {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        let claims = FlightTicketClaims {
            session_id,
            dataset,
            filter,
            exp_unix: now + ttl_secs,
        };

        let payload_bytes = serde_json::to_vec(&claims)?;
        let payload_b64 = URL_SAFE_NO_PAD.encode(&payload_bytes);

        let mut mac = HmacSha256::new_from_slice(&self.secret)?;
        mac.update(payload_b64.as_bytes());
        let sig_b64 = URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes());

        Ok(format!("{payload_b64}.{sig_b64}"))
    }

    /// Constant-time HMAC verification + expiry check.
    /// Returns both parsed claims and the raw JSON bytes to forward to Arrow Flight.
    pub fn verify(&self, token: &str) -> Result<(FlightTicketClaims, Vec<u8>)> {
        let (payload_b64, sig_b64) = token
            .split_once('.')
            .ok_or_else(|| anyhow!("malformed ticket"))?;

        let sig_bytes = URL_SAFE_NO_PAD.decode(sig_b64)?;
        let mut mac = HmacSha256::new_from_slice(&self.secret)?;
        mac.update(payload_b64.as_bytes());
        mac.verify_slice(&sig_bytes)
            .map_err(|_| anyhow!("invalid ticket signature"))?;

        let payload_bytes = URL_SAFE_NO_PAD.decode(payload_b64)?;
        let claims: FlightTicketClaims = serde_json::from_slice(&payload_bytes)?;

        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        if claims.exp_unix < now {
            bail!("ticket expired");
        }

        Ok((claims, payload_bytes))
    }
}
''',

    "host/src/flight_ws.rs": r'''use crate::tickets::FlightTicketClaims;
use arrow_array::{Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_flight::{FlightClient, Ticket};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema};
use axum::extract::ws::{Message, WebSocket};
use futures_util::TryStreamExt;
use std::{sync::Arc, time::Duration};
use tonic::transport::Channel;

#[repr(u8)]
#[derive(Copy, Clone)]
enum FrameOp {
    Schema = 0x00,
    Add = 0x01,
    Upsert = 0x02,
    Remove = 0x03,
}

fn frame_with_op(op: FrameOp, payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(1 + payload.len());
    frame.push(op as u8);
    frame.extend_from_slice(payload);
    frame
}

/// Streams real Arrow Flight RecordBatches over a WebSocket using schema-once Arrow IPC.
pub async fn bridge_flight_to_ws(
    mut ws: WebSocket,
    channel: Channel,
    ticket_bytes: Vec<u8>,
) -> anyhow::Result<()> {
    let mut client = FlightClient::new(channel);
    let mut stream = client.do_get(Ticket::new(ticket_bytes)).await?;

    let mut writer: Option<StreamWriter<Vec<u8>>> = None;

    while let Some(batch) = stream.try_next().await? {
        let w = match writer.as_mut() {
            Some(existing) => existing,
            None => {
                let mut sw = StreamWriter::try_new(Vec::new(), &batch.schema())?;
                let schema_bytes = std::mem::take(sw.get_mut());
                if ws
                    .send(Message::Binary(
                        frame_with_op(FrameOp::Schema, &schema_bytes).into(),
                    ))
                    .await
                    .is_err()
                {
                    return Ok(());
                }
                writer.insert(sw)
            }
        };

        let op = match batch.schema().metadata().get("grid_op").map(String::as_str) {
            Some("add") => FrameOp::Add,
            Some("remove") => FrameOp::Remove,
            _ => FrameOp::Upsert,
        };

        w.write(&batch)?;
        let batch_bytes = std::mem::take(w.get_mut());
        if ws
            .send(Message::Binary(frame_with_op(op, &batch_bytes).into()))
            .await
            .is_err()
        {
            break;
        }
    }

    Ok(())
}

/// Local mock Arrow stream used when `FLIGHT_ADDR` is not configured.
/// Uses the exact same schema-once IPC + 1-byte opcode wire protocol.
pub async fn stream_mock_flight(mut ws: WebSocket, claims: FlightTicketClaims) -> anyhow::Result<()> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("dataset", DataType::Utf8, false),
        Field::new("symbol", DataType::Utf8, false),
        Field::new("price", DataType::Float64, false),
    ]));

    let mut writer = StreamWriter::try_new(Vec::new(), &schema)?;
    let schema_bytes = std::mem::take(writer.get_mut());
    if ws
        .send(Message::Binary(
            frame_with_op(FrameOp::Schema, &schema_bytes).into(),
        ))
        .await
        .is_err()
    {
        return Ok(());
    }

    let mut tick: i64 = 0;
    let mut interval = tokio::time::interval(Duration::from_millis(250));

    loop {
        interval.tick().await;
        tick += 1;

        let ids = Int64Array::from(vec![1, 2, 3]);
        let ds = StringArray::from(vec![claims.dataset.as_str(); 3]);
        let syms = StringArray::from(vec!["AAPL", "NVDA", "MSFT"]);
        let prices = Float64Array::from(vec![
            225.0 + (tick % 20) as f64 * 0.25,
            140.0 + (tick % 15) as f64 * 0.50,
            430.0 + (tick % 10) as f64 * 0.10,
        ]);

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(ids), Arc::new(ds), Arc::new(syms), Arc::new(prices)],
        )?;

        writer.write(&batch)?;
        let batch_bytes = std::mem::take(writer.get_mut());
        if ws
            .send(Message::Binary(
                frame_with_op(FrameOp::Upsert, &batch_bytes).into(),
            ))
            .await
            .is_err()
        {
            break;
        }
    }

    Ok(())
}
''',

    "host/src/lib.rs": r'''mod ffi;
mod flight_ws;
mod tickets;

use crate::{
    ffi::{HostCmd, HostEvent},
    tickets::TicketSigner,
};
use axum::{
    extract::{Path, Query, State, WebSocketUpgrade},
    http::StatusCode,
    response::{
        sse::{Event as SseEvent, KeepAlive, Sse},
        IntoResponse,
    },
    routing::{any, get},
    Router,
};
use datastar::{axum::ReadSignals, prelude::PatchElements};
use futures_util::Stream;
use serde::Deserialize;
use std::{collections::HashMap, convert::Infallible, sync::Arc};
use tokio::sync::{broadcast, RwLock};
use tokio_stream::{wrappers::BroadcastStream, StreamExt};
use tonic::transport::Channel;
use tower_http::services::ServeDir;

#[derive(Clone)]
struct AppState {
    sse_channels: Arc<RwLock<HashMap<String, broadcast::Sender<SseEvent>>>>,
    tea_states: Arc<RwLock<HashMap<String, String>>>,
    signer: TicketSigner,
    flight_channel: Option<Channel>,
}

#[derive(Deserialize)]
struct TicketQuery {
    ticket: String,
}

#[unsafe(no_mangle)]
pub extern "C" fn main() -> i32 {
    let rt = tokio::runtime::Runtime::new().expect("tokio runtime");
    if let Err(err) = rt.block_on(serve()) {
        eprintln!("server error: {err:#}");
        return 1;
    }
    0
}

async fn serve() -> anyhow::Result<()> {
    let secret = std::env::var("TICKET_SECRET").unwrap_or_else(|_| "dev-only-secret".into());
    let flight_channel = match std::env::var("FLIGHT_ADDR") {
        Ok(addr) => {
            println!("Connecting to Arrow Flight server at {addr}");
            Some(Channel::from_shared(addr)?.connect().await?)
        }
        Err(_) => {
            println!("FLIGHT_ADDR not set; using built-in mock Arrow IPC stream");
            None
        }
    };

    let state = AppState {
        sse_channels: Arc::new(RwLock::new(HashMap::new())),
        tea_states: Arc::new(RwLock::new(HashMap::new())),
        signer: TicketSigner::new(secret),
        flight_channel,
    };

    let app = Router::new()
        .route("/session/{id}/stream", get(sse_stream))
        .route("/session/{id}/action/{*path}", any(handle_action))
        .route("/ws/flight", get(ws_flight_handler))
        .fallback_service(ServeDir::new("static"))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await?;
    println!("Listening on http://127.0.0.1:3000");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn sse_stream(
    State(app): State<AppState>,
    Path(session_id): Path<String>,
) -> Sse<impl Stream<Item = Result<SseEvent, Infallible>>> {
    let rx = {
        let mut map = app.sse_channels.write().await;
        map.entry(session_id)
            .or_insert_with(|| broadcast::channel(64).0)
            .subscribe()
    };

    let stream = BroadcastStream::new(rx).filter_map(|res| res.ok().map(Ok));
    Sse::new(stream).keep_alive(KeepAlive::default())
}

async fn handle_action(
    State(app): State<AppState>,
    Path((session_id, path)): Path<(String, String)>,
    ReadSignals(signals): ReadSignals<serde_json::Value>,
) -> StatusCode {
    let signals_json = signals.to_string();
    let current = app
        .tea_states
        .read()
        .await
        .get(&session_id)
        .cloned()
        .unwrap_or_default();

    let path_owned = format!("/{path}");
    let step = match tokio::task::spawn_blocking(move || {
        ffi::step_tea(
            &current,
            HostEvent::HttpAction {
                path: &path_owned,
                signals_json: &signals_json,
            },
        )
    })
    .await
    {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            eprintln!("roc step error: {e:#}");
            return StatusCode::INTERNAL_SERVER_ERROR;
        }
        Err(e) => {
            eprintln!("roc worker panic: {e:#}");
            return StatusCode::INTERNAL_SERVER_ERROR;
        }
    };

    app.tea_states
        .write()
        .await
        .insert(session_id.clone(), step.next_state_b64.clone());

    execute_cmds(&app, &session_id, step.next_state_b64, step.cmds).await;
    StatusCode::NO_CONTENT
}

async fn execute_cmds(
    app: &AppState,
    session_id: &str,
    mut state_b64: String,
    cmds: Vec<HostCmd>,
) {
    for cmd in cmds {
        match cmd {
            HostCmd::MintFlightTicket { dataset, filter } => {
                let Ok(signed) = app
                    .signer
                    .mint(session_id.to_owned(), dataset, filter, 300)
                else {
                    continue;
                };

                let prev_state = state_b64.clone();
                if let Ok(Ok(follow_up)) = tokio::task::spawn_blocking(move || {
                    ffi::step_tea(&prev_state, HostEvent::TicketMinted { ticket: &signed })
                })
                .await
                {
                    state_b64 = follow_up.next_state_b64.clone();
                    app.tea_states
                        .write()
                        .await
                        .insert(session_id.to_owned(), state_b64.clone());

                    for next_cmd in follow_up.cmds {
                        if let HostCmd::PatchElements { selector, html } = next_cmd {
                            publish_patch(app, session_id, selector, html).await;
                        }
                    }
                }
            }
            HostCmd::PatchElements { selector, html } => {
                publish_patch(app, session_id, selector, html).await;
            }
        }
    }
}

async fn publish_patch(app: &AppState, session_id: &str, selector: String, html: String) {
    let ev = PatchElements::new(html)
        .selector(selector)
        .write_as_axum_sse_event();
    if let Some(tx) = app.sse_channels.read().await.get(session_id) {
        let _ = tx.send(ev);
    }
}

async fn ws_flight_handler(
    ws: WebSocketUpgrade,
    Query(q): Query<TicketQuery>,
    State(app): State<AppState>,
) -> Result<impl IntoResponse, StatusCode> {
    let (claims, raw_ticket_bytes) = app
        .signer
        .verify(&q.ticket)
        .map_err(|_| StatusCode::UNAUTHORIZED)?;

    let flight_channel = app.flight_channel.clone();

    Ok(ws.on_upgrade(move |socket| async move {
        let res = match flight_channel {
            Some(ch) => flight_ws::bridge_flight_to_ws(socket, ch, raw_ticket_bytes).await,
            None => flight_ws::stream_mock_flight(socket, claims).await,
        };
        if let Err(err) = res {
            eprintln!("flight->ws bridge ended: {err:#}");
        }
    }))
}
''',

    "platform/main.roc": r'''platform "axum-tea"
    requires {
        [Model : model] for app : {
            init : {} -> (model, List(Cmd)),
            update : model, Event -> (model, List(Cmd)),
            view : model -> Str,
        }
    }
    exposes [
        Event,
        Cmd,
        Html,
    ]
    packages {}
    provides {
        "roc__step": step_for_host,
    }
    targets: {
        inputs_dir: "targets/",
        x64glibc: { inputs: ["libhost.a", app] },
        arm64macos: { inputs: ["libhost.a", app] },
    }

import Event exposing [Event]
import Cmd exposing [Cmd]

# Thin FFI adapter invoked by `host/src/ffi.rs`.
# Decode the incoming JSON StepRequest, call `app.init` / `app.update`,
# and encode StepResponse back into `List(U8)`.
step_for_host : List(U8) -> List(U8)
step_for_host = |_req_bytes| {
    # Wire your preferred Roc JSON codec here to decode:
    #   { state_b64, event } -> call `app.update` -> encode { next_state_b64, cmds }
    []
}
''',

    "platform/Event.roc": r'''Event : [
    HttpAction({
        path : Str,
        signals_json : Str,
    }),
    TicketMinted({
        ticket : Str,
    }),
]
''',

    "platform/Cmd.roc": r'''Cmd : [
    MintFlightTicket({
        dataset : Str,
        filter : Str,
    }),
    PatchElements({
        selector : Str,
        html : Str,
    }),
]
''',

    "platform/Html.roc": r'''Attr : { name : Str, value : Str }

Html :: [
    Element({ tag : Str, attrs : List(Attr), children : List(Html) }),
    Text(Str),
].{
    attr : Str, Str -> Attr
    attr = |name, value| { name, value }

    text : Str -> Html
    text = |s| Text(s)

    element : Str, List(Attr), List(Html) -> Html
    element = |tag, attrs, children| Element({ tag, attrs, children })

    div : List(Attr), List(Html) -> Html
    div = |attrs, children| element("div", attrs, children)

    button : List(Attr), List(Html) -> Html
    button = |attrs, children| element("button", attrs, children)

    escape : Str -> Str
    escape = |raw|
        raw
        .replace_each("&", "&amp;")
        .replace_each("<", "&lt;")
        .replace_each(">", "&gt;")
        .replace_each("\"", "&quot;")

    render : Html -> Str
    render = |node| match node {
        Text(s) => escape(s)
        Element({ tag, attrs, children }) => {
            attr_str =
                attrs
                .map(|{ name, value }|
                    if value.is_empty() {
                        " $(name)"
                    } else {
                        " $(name)=\"$(escape(value))\""
                    }
                )
                .join_with("")
            inner = children.map(render).join_with("")
            "<$(tag)$(attr_str)>$(inner)</$(tag)>"
        }
    }
}
''',

    "platform/targets/.gitkeep": "",

    "app/Domain/Grid.roc": r'''FlightTicket :: Str.{
    from_host : Str -> FlightTicket
    from_host = |raw| FlightTicket(raw)

    to_str : FlightTicket -> Str
    to_str = |FlightTicket(s)| s
}

RowId :: Str.{
    parse : Str -> Try(RowId, [EmptyRowId])
    parse = |raw| {
        trimmed = raw.trim()
        if trimmed.is_empty() {
            Err(EmptyRowId)
        } else {
            Ok(RowId(trimmed))
        }
    }

    to_str : RowId -> Str
    to_str = |RowId(s)| s
}

Dataset : [Positions, Trades]

SortDir : [Asc, Desc]

SortableCol : [Id, Symbol, Price]

SortSpec : { col : SortableCol, dir : SortDir }

GridQuery : {
    dataset : Dataset,
    sort : List(SortSpec),
    filter : Str,
}

parse_dataset : Str -> Try(Dataset, [UnknownDataset(Str)])
parse_dataset = |raw| match raw.trim() {
    "positions" => Ok(Positions)
    "trades" => Ok(Trades)
    other => Err(UnknownDataset(other))
}

dataset_to_str : Dataset -> Str
dataset_to_str = |ds| match ds {
    Positions => "positions"
    Trades => "trades"
}
''',

    "app/main.roc": r'''app [Model, init, update, view] {
    pf: platform "../platform/main.roc",
    roc: "0.1.0",
}

import pf.Event exposing [Event]
import pf.Cmd exposing [Cmd]
import pf.Html exposing [Html]
import Domain.Grid exposing [
    Dataset,
    FlightTicket,
    GridQuery,
    RowId,
    dataset_to_str,
    parse_dataset,
]

Model : {
    query : GridQuery,
    active_ticket : Try(FlightTicket, [NoTicket]),
    selected_row : Try(RowId, [NoneSelected]),
    last_error : Try({}, [UnknownDataset(Str), EmptyRowId]),
}

init : {} -> (Model, List(Cmd))
init = |{}| {
    initial_query = { dataset: Positions, sort: [], filter: "" }
    (
        {
            query: initial_query,
            active_ticket: Err(NoTicket),
            selected_row: Err(NoneSelected),
            last_error: Ok({}),
        },
        [MintFlightTicket({ dataset: "positions", filter: "" })],
    )
}

update : Model, Event -> (Model, List(Cmd))
update = |model, event| match event {
    HttpAction({ path: "/select-dataset", signals_json }) =>
        match parse_dataset(signals_json) {
            Ok(ds) => {
                next_query = { ..model.query, dataset: ds }
                next = { ..model, query: next_query, last_error: Ok({}) }
                (
                    next,
                    [MintFlightTicket({ dataset: dataset_to_str(ds), filter: next_query.filter })],
                )
            }
            Err(err) => ({ ..model, last_error: Err(err) }, [])
        }

    HttpAction({ path: "/select-row", signals_json }) =>
        match RowId.parse(signals_json) {
            Ok(row_id) => {
                next = { ..model, selected_row: Ok(row_id), last_error: Ok({}) }
                (next, [PatchElements({ selector: "#inspector-panel", html: view_inspector(next) })])
            }
            Err(err) => ({ ..model, last_error: Err(err) }, [])
        }

    HttpAction({ path: "/query-changed", signals_json }) => {
        next_query = { ..model.query, filter: signals_json }
        next = { ..model, query: next_query, last_error: Ok({}) }
        (
            next,
            [MintFlightTicket({ dataset: dataset_to_str(next_query.dataset), filter: signals_json })],
        )
    }

    TicketMinted({ ticket }) => {
        next = { ..model, active_ticket: Ok(FlightTicket.from_host(ticket)) }
        (next, [PatchElements({ selector: "#live-grid", html: view_grid(next) })])
    }

    _ => (model, [])
}

view : Model -> Str
view = |model|
    """
    <div id="app-root">
      <div class="toolbar">
        <button data-on-click="\$dataset = 'positions'; @post('/session/default/action/select-dataset')">Positions</button>
        <button data-on-click="\$dataset = 'trades'; @post('/session/default/action/select-dataset')">Trades</button>
      </div>
      $(view_grid(model))
      $(view_inspector(model))
    </div>
    """

view_grid : Model -> Str
view_grid = |model| {
    ticket_attr = match model.active_ticket {
        Ok(t) => [Html.attr("ticket", FlightTicket.to_str(t))]
        Err(_) => []
    }

    Html.element(
        "arrow-grid",
        [
            Html.attr("id", "live-grid"),
            Html.attr("ws-url", "/ws/flight"),
            Html.attr("row-id", "id"),
            Html.attr("data-on-grid-row-selected", "\$selectedRow = evt.detail.rowId; @post('/session/default/action/select-row')"),
            Html.attr("data-on-grid-query-changed", "\$gridQuery = evt.detail; @post('/session/default/action/query-changed')"),
        ]
        .concat(ticket_attr),
        [
            Html.div(
                [
                    Html.attr("class", "ag-theme-quartz"),
                    Html.attr("style", "height: 500px; width: 100%;"),
                    Html.attr("data-ignore-morph", ""),
                ],
                [],
            ),
        ],
    )
    |> Html.render
}

view_inspector : Model -> Str
view_inspector = |model| {
    label = match model.selected_row {
        Ok(id) => "Selected row: $(RowId.to_str(id))"
        Err(_) => "Click a row to inspect details."
    }
    Html.div([Html.attr("id", "inspector-panel")], [Html.text(label)])
    |> Html.render
}
''',

    "static/index.html": r'''<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Roc + Axum + Datastar + Arrow Flight</title>
  <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/ag-grid-community@33/styles/ag-grid.css" />
  <link rel="stylesheet" href="https://cdn.jsdelivr.net/npm/ag-grid-community@33/styles/ag-theme-quartz.css" />
  <script type="module" src="https://cdn.jsdelivr.net/gh/starfederation/datastar@1.0.4/bundles/datastar.js"></script>
  <script type="module" src="/arrow-grid.js"></script>
  <style>
    body { font-family: system-ui, -apple-system, sans-serif; margin: 1.5rem; }
    .toolbar { display: flex; gap: 0.5rem; margin-bottom: 1rem; }
    #inspector-panel { margin-top: 1rem; padding: 0.75rem; border: 1px solid #ddd; border-radius: 6px; }
  </style>
</head>
<body data-on-load="@get('/session/default/stream')">
  <div id="app-root">
    <div class="toolbar">
      <button data-on-click="$dataset = 'positions'; @post('/session/default/action/select-dataset')">Positions</button>
      <button data-on-click="$dataset = 'trades'; @post('/session/default/action/select-dataset')">Trades</button>
    </div>
    <arrow-grid
      id="live-grid"
      ws-url="/ws/flight"
      row-id="id"
      data-on-grid-row-selected="$selectedRow = evt.detail.rowId; @post('/session/default/action/select-row')"
      data-on-grid-query-changed="$gridQuery = evt.detail; @post('/session/default/action/query-changed')">
      <div class="ag-theme-quartz" style="height: 500px; width: 100%;" data-ignore-morph></div>
    </arrow-grid>
    <div id="inspector-panel">Click a row to inspect details.</div>
  </div>
</body>
</html>
''',

    "static/arrow-grid.js": r'''import { tableFromIPC } from 'https://cdn.jsdelivr.net/npm/apache-arrow@18/+esm';
import { createGrid } from 'https://cdn.jsdelivr.net/npm/ag-grid-community@33/+esm';

const OP_SCHEMA = 0x00;
const OP_ADD    = 0x01;
const OP_UPSERT = 0x02;
const OP_REMOVE = 0x03;

class ArrowGrid extends HTMLElement {
  static observedAttributes = ['ticket'];

  connectedCallback() {
    this.mountEl = this.firstElementChild;
    this.schemaBytes = null;
    this.queryTimer = null;

    this.gridApi = createGrid(this.mountEl, {
      getRowId: (p) => String(p.data[this.getAttribute('row-id')]),
      rowSelection: { mode: 'singleRow' },
      asyncTransactionWaitMillis: 50,

      onRowSelected: (e) => {
        if (!e.node.isSelected()) return;
        this.dispatchEvent(new CustomEvent('grid-row-selected', {
          bubbles: true,
          detail: { rowId: e.node.id },
        }));
      },

      onSortChanged: () => this.scheduleQueryChange(),
      onFilterChanged: () => this.scheduleQueryChange(),
    });

    this.connect(this.getAttribute('ticket'));
  }

  scheduleQueryChange() {
    clearTimeout(this.queryTimer);
    this.queryTimer = setTimeout(() => {
      const sort = this.gridApi
        .getColumnState()
        .filter((c) => c.sort)
        .map((c) => ({ col: c.colId, dir: c.sort }));
      const filter = this.gridApi.getFilterModel();

      this.dispatchEvent(new CustomEvent('grid-query-changed', {
        bubbles: true,
        detail: { sort, filter },
      }));
    }, 150);
  }

  attributeChangedCallback(name, oldVal, newVal) {
    if (name === 'ticket' && oldVal !== newVal && this.gridApi) {
      this.gridApi.setGridOption('rowData', []);
      this.schemaBytes = null;
      this.connect(newVal);
    }
  }

  connect(ticket) {
    this.ws?.close();
    if (!ticket) return;

    const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
    const wsUrl = `${proto}//${location.host}${this.getAttribute('ws-url')}?ticket=${encodeURIComponent(ticket)}`;
    this.ws = new WebSocket(wsUrl);
    this.ws.binaryType = 'arraybuffer';

    this.ws.onmessage = ({ data }) => {
      const bytes = new Uint8Array(data);
      if (bytes.length < 2) return;

      const op = bytes[0];
      const payload = bytes.subarray(1);

      if (op === OP_SCHEMA) {
        this.schemaBytes = payload;
        const emptyTable = tableFromIPC(payload);
        const colDefs = emptyTable.schema.fields.map((f) => ({
          field: f.name,
          sortable: true,
          filter: true,
          comparator: () => 0,
        }));
        this.gridApi.setGridOption('columnDefs', colDefs);
        return;
      }

      if (!this.schemaBytes) return;

      const table = tableFromIPC([this.schemaBytes, payload]);
      const rows = table.toArray().map((r) => r.toJSON());

      if (op === OP_ADD) {
        this.gridApi.applyTransactionAsync({ add: rows });
      } else if (op === OP_UPSERT) {
        const add = [];
        const update = [];
        const idCol = this.getAttribute('row-id');
        for (const r of rows) {
          if (this.gridApi.getRowNode(String(r[idCol]))) {
            update.push(r);
          } else {
            add.push(r);
          }
        }
        this.gridApi.applyTransactionAsync({ add, update });
      } else if (op === OP_REMOVE) {
        this.gridApi.applyTransactionAsync({ remove: rows });
      }
    };
  }

  disconnectedCallback() {
    clearTimeout(this.queryTimer);
    this.ws?.close();
    this.gridApi?.destroy();
  }
}

customElements.define('arrow-grid', ArrowGrid);
''',
}

for rel_path, content in FILES.items():
    dest = ROOT / rel_path
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_text(content.replace("__FENCE__", FENCE), encoding="utf-8")
    if rel_path.endswith(".sh"):
        dest.chmod(dest.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)

print(f"Wrote {len(FILES)} files into {ROOT.resolve()}")
