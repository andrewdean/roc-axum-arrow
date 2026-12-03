# Architecture & Design Specification: Roc + Axum + Datastar + Arrow IPC & Flight

This document specifies the architecture of **roc-axum-arrow**, covering the cross-language boundaries between **Roc 0.1.0**, **Rust (Axum 0.8 + Apache Arrow 54 + Apache DataFusion 46 + Parquet 54 + Arrow Flight gRPC)**, and **air-gapped Browser JavaScript (Datastar 1.0.4 + Apache Arrow JS 18 + AG Grid 33 + React 19)**, how three Light-DOM islands stay synchronized via declarative TEA subscriptions, how **embedded DataFusion/Parquet** and **external Apache Arrow Flight gRPC servers (`FLIGHT_ADDR`)** share one zero-change control plane, and our deliberate non-use of WebAssembly (WASM).

---

## 1. Architectural Overview & Core Invariants

The system splits every user interaction into three isolated planes so that **domain logic, multi-island UI coordination, and HTML stay fast to iterate in pure Roc**, while **columnar data processing, parallel sorting/aggregation, Arrow Flight gRPC bridging, live CDC streaming, and networking live in a generic, compile-once Rust host**:

| Plane | Language / Runtime | Primary Files | Responsibility | Transport |
| :--- | :--- | :--- | :--- | :--- |
| **Control Plane** | **Roc 0.1.0** (native machine code) | `app/main.roc`, `app/Domain/{Grid,Equity,Account,Trade}.roc`, `platform/{main,Event,Cmd,Sub,Html,Wire,WireJson,Query}.roc` | Domain ADTs, opaque IDs, pure TEA `init(flags)`/`update`/`subscriptions`, declarative `Query` IR, URL navigation codec (`Cmd.ReplaceUrl`), typed Datastar HTML rendering | Native C-ABI FFI (`roc_init`, `roc_update`, `roc_drop_model`) over opaque `Box(Model)` + type-tagged binary `Wire` ↔ Rust; Datastar HTTP `POST` + SSE ↔ Browser |
| **Data Plane & Host** | **Rust** (`staticlib`, Axum 0.8, Tokio, Arrow 54, DataFusion 46, Parquet 54, Arrow Flight / Tonic 0.12) | `host/src/{lib,ffi,wire,replay,catalog,datafusion_engine,live_feed,tickets,flight_ws}.rs` | HTTP/SSE server, per-tab HMAC session IDs, same-origin CSRF/CSWSH guard, `/healthz`, `/metrics`, `/export` (CSV/Parquet), per-session serialization + idle eviction (`roc_drop_model`), subscription diffing, optional dev SSE action-replay, HMAC-SHA256 ticket signing & pre-upgrade verification, schema-agnostic `DataCatalog` (CSV/Parquet + bounded `QueryCache`), Apache DataFusion SQL/KPI engine (`mode=summary`), schema-agnostic `LiveFeed` (`0x02 Upsert`/`0x03 Remove`), and multi-mode **Arrow Flight gRPC proxy (`FLIGHT_ADDR`)** | Native C-ABI ↔ Roc; gRPC (`arrow-flight`) ↔ external Flight server; Binary WebSocket (`/ws/flight`) + HTTP (`/export`) ↔ Browser |
| **Client Islands** | **JavaScript** (air-gapped vendored ESM in `static/vendor/`, zero CDN, zero bundler) | `static/{index.html,arrow-grid.js,arrow-chart.js,arrow-kpi.js}`, `static/vendor/*` | Three Light-DOM custom-element islands (`<arrow-grid>` AG Grid v33 `infinite` + live CDC overlay; `<arrow-chart>` React 19 + live CDC bars; `<arrow-kpi>` DataFusion VWAP/Notional strip + CSV/Parquet export) isolated via `data-ignore` + `data-ignore-morph` with automatic expired-ticket recovery | SSE (`EventSource`) + `fetch` (`@post`) + Binary WebSocket (`ArrayBuffer`) |

### System Topology

```mermaid
flowchart LR
    subgraph Browser["Browser (Air-Gapped Local /vendor ESM, Zero CDN, Zero Bundler, No WASM)"]
        DS["Datastar 1.0.4 (Per-Tab Session + Signals + SSE Morph + URL Sync)"]
        AG["Island 1: arrow-grid (AG Grid 33 infinite + Live CDC)"]
        RC["Island 2: arrow-chart (React 19 + Live CDC)"]
        KPI["Island 3: arrow-kpi (DataFusion KPI/VWAP + CSV/Parquet Export)"]
        AJS["apache-arrow 18 JS (Local Vendored)"]
    end

    subgraph NativeBin["Single Native Executable (data-explorer)"]
        subgraph RustHost["Rust Host (libhost.a - Compiled Once)"]
            AX["Axum 0.8 HTTP/SSE + Origin Guard + Per-Tab Sessions + Sub Diff + /healthz /metrics /export"]
            TKT["TicketSigner (HMAC-SHA256)"]
            WS["flight_ws.rs (Pre-Upgrade Auth: paged / aggregate / summary / stream)"]
            CAT["DataCatalog (CSV & Parquet 54 + QueryCache + Parallel Top-K/Group-By)"]
            DF["DataFusion 46 Engine (Out-of-Core Parquet Pushdown + VWAP/KPI Agg)"]
            LIVE["LiveFeed (Schema-Agnostic CDC 0x02 Upsert / 0x03 Remove)"]
            FFI["ffi.rs + wire.rs (Opaque Box Model + Binary Wire C-ABI)"]
            REP["replay.rs (Optional Dev SSE Action Replay)"]
        end

        subgraph RocApp["Roc 0.1.0 Control Plane (Pure Functional)"]
            PF["platform/main.roc (roc_init / roc_update / roc_drop_model)"]
            TEA["app/main.roc (TEA init/update/subscriptions)"]
            DOM["app/Domain/*.roc (Equity, Account, Trade, Grid)"]
            QIR["platform/Query.roc + Sub.roc + Wire.roc"]
        end
    end

    DATAFILES["DATA_DIR/*.csv & *.parquet (equity-000, account-000, trades-10m, ...)"]
    FLIGHT["Optional External Arrow Flight gRPC Server (FLIGHT_ADDR)"]

    DS -- "POST /session/:id/action/* (JSON Signals)" --> AX
    AX -- "SSE PatchElements + ExecuteScript(replaceState)" --> DS
    DS -. "Morph outer attrs (skips data-ignore + data-ignore-morph)" .-> AG
    DS -. "Morph outer attrs (skips data-ignore + data-ignore-morph)" .-> RC
    DS -. "Morph outer attrs (skips data-ignore + data-ignore-morph)" .-> KPI
    AG -- "CustomEvents (grid-row-selected, grid-query-changed)" --> DS
    RC -- "CustomEvents (chart-slice-selected)" --> DS
    KPI -- "GET /export?ticket=T2&format=csv|parquet" --> AX

    AG -- "WS /ws/flight?ticket=T1&mode=paged&live=..." --> WS
    RC -- "WS /ws/flight?ticket=T2&mode=aggregate&live=..." --> WS
    KPI -- "WS /ws/flight?ticket=T2&mode=summary" --> WS
    WS -- "Binary Arrow IPC (0x00 Schema, 0x01 Add, 0x02 Upsert, 0x03 Remove, 0x04 Page)" --> AJS
    AJS --> AG
    AJS --> RC
    AJS --> KPI

    AX <--> FFI
    AX <--> TKT
    AX --> CAT
    AX -. "DEV_REPLAY_FILE" .-> REP
    WS --> TKT
    WS --> CAT
    WS --> DF
    WS --> LIVE
    WS -. "Optional gRPC FlightClient::do_get (FLIGHT_ADDR)" .-> FLIGHT
    CAT --> DATAFILES
    DF --> DATAFILES

    FFI -- "Box(Model) + Binary Wire (zero JSON escaping)" --> PF
    PF --> TEA
    TEA --> DOM
    TEA --> QIR
```

### Key Architectural Invariants

1. **Zero Arrow bytes cross into Roc:** Raw columnar `RecordBatch` payloads never traverse the Rust ↔ Roc FFI boundary. Roc operates solely on typed domain metadata (`Equity.State`, `Account.State`, `Trade.State`, opaque `RowId`, opaque `FlightTicket`) and declarative `Query` IR.
2. **Schema-agnostic Rust host (compile once):** Adding a new `.csv` or `.parquet` dataset—or adding a new synchronized UI island like `<arrow-kpi>`—requires **zero Rust changes and zero Cargo rebuilds**. All dataset-specific ADTs, query predicates, column display configs, chart specs, and KPI specs live purely in Roc.
3. **Opaque `Box(Model)` + compiler-generated cleanup:** `Model` never gets serialized to JSON between requests; the Rust host holds an opaque `OwnedRocModel(Box(Model))` per session and invokes Roc's compiler-generated `roc_drop_model` on session eviction.
4. **Pre-upgrade Origin + HMAC authentication:** Same-origin `Origin` checks (`403`) and constant-time HMAC-SHA256 ticket verification (`401`) run in `host/src/flight_ws.rs` **before** `ws.on_upgrade(...)` is called—and in `/export` before reading any dataset—regardless of whether data is served from embedded DataFusion/Parquet or an external Arrow Flight gRPC server.
5. **Light-DOM island isolation (`data-ignore` + `data-ignore-morph`):** Every interactive client island mounts in Light DOM (no Shadow DOM) so global stylesheets apply directly, while its inner mount `<div>` carries **both** `data-ignore-morph` (protects mounted AG Grid / React / KPI roots from Datastar SSE morphing) and `data-ignore` (short-circuits Datastar's document-wide `MutationObserver` on high-frequency DOM mutations inside the island).

---

## 2. WebAssembly (WASM) Usage & Rationale

**Current WASM usage: None (0%).**

No component in this architecture compiles to or executes WebAssembly:

* **Server side (`Roc 0.1.0` + `Rust`):** Both Roc and Rust compile to **native machine code** (`arm64mac`, `x64mac`, `x64glibc`, `arm64glibc`) and link statically into a single native executable (`data-explorer`) communicating via direct in-process C-ABI calls.
* **Client side (`Browser`):** All client libraries are **vendored locally under `static/vendor/`** as pure JS/TS native ESM modules with zero CDN dependencies, zero bundler, and zero `.wasm` payloads (`datastar@1.0.4`, `apache-arrow@18` + `flatbuffers`, `ag-grid-community@33`, and singleton `react@19` + `react-dom@19/client`).

### Why TEA Stays Server-Native Here (and Future WASM Options)

Keeping TEA server-side with Datastar ensures **authorization, HMAC ticket signing, per-session state, and 10M-row Arrow data locality** stay strictly on the server with zero client/server state drift and ~2–3s native Roc rebuilds.

Projects like [Joy](https://github.com/niclas-ahden/joy) show that Roc 0.1.0 compiles to compact WASM (~27.5 KB brotli including its JS runtime)—so if a future feature calls for zero-latency offline/optimistic UI or replacing React inside `<arrow-chart>` with pure Roc, compiling pure `app/` modules to `wasm32` (or mounting cached Arrow IPC blocks in DuckDB-WASM) remains a clean extension point.

---

## 3. Declarative Multi-Island TEA Subscriptions & End-to-End Flow

A central architectural pattern in **roc-axum-arrow** (adapted from Joy's `subscriptions : Model -> List(Sub)`) is that **any number of islands (`1`, `2`, `3`, or `N`) subscribe declaratively as a pure function of `Model`, and the Rust host diffs subscriptions by canonical identity on every transition**.

### 3.1 Declarative Subscriptions & Host Diffing (`platform/Sub.roc`, `app/main.roc`, `host/src/lib.rs`)

Instead of imperative multi-hop `MintFlightTicket` → `TicketMinted` fan-out or fragile JS pub/sub, `app/main.roc` declares:

```roc
subscriptions : Model -> List(Sub)
subscriptions = |model| [
    grid_subscription(model),
    kpi_subscription(model),
    chart_subscription(model),
]
```

Each `Sub.Island` carries `(id, selector, dataset, filter, render_key, html_template)` with a `__FLIGHT_TICKET__` placeholder, returned alongside one-off `cmds` in a **single binary `Wire` FFI call** (`roc_init` or `roc_update`). After every transition, `reconcile_subscriptions` in `host/src/lib.rs` computes `fingerprint = "{dataset}\0{filter}\0{render_key}"` and diffs against `SessionTeaState.active_subs`:

* **Unchanged fingerprint:** **No-op** — zero ticket minted, zero SSE patch sent, zero WebSocket reconnect.
  * For unlimited datasets (`limit == 0`: Equities, Accounts, Trades `All (10M)`), both `#live-kpi` and `#live-chart` use `chart_query_spec` which strips `sort` clauses because sort order does not alter group-by totals or VWAP/Notional. Sorting 10M rows by `Price` updates `#live-grid` while leaving **both `#live-kpi` and `#live-chart` completely untouched** (0 redundant 10M-row scans!).
  * For limited top-K slices (`Trades 500–250k`), `chart_query_spec` includes `sort` + `limit` because sorting changes which top-K rows enter the chart and KPI summary.
  * Clicking a row (`/select-row`) updates only `#inspector-panel`—none of the three islands is touched.
* **Shared ticket reuse:** When multiple islands in the same reconciliation share identical `(dataset, filter)` (as `#live-kpi` and `#live-chart` do), the host mints **one** HMAC-SHA256 ticket and injects it into both islands.
* **Omitted subscription ID:** Automatically pruned from `active_subs` (and toggling `Live Tape` off or switching tabs removes `live="true"`, tearing down live CDC streams immediately).
* **SSE Reconnect / Ticket Refresh (`force_resync = true`):** Re-patches all active islands with fresh tickets cleanly without resetting `Model`.

### 3.2 End-to-End 3-Island & Live CDC Sequence Diagram

```mermaid
sequenceDiagram
    autonumber
    participant GRID as Island 1: arrow-grid (AG Grid)
    participant KPI as Island 3: arrow-kpi (DataFusion)
    participant CHART as Island 2: arrow-chart (React 19)
    participant DS as Datastar 1.0.4
    participant AX as Rust Host (Axum + Sub Diff + QueryCache)
    participant ROC as Roc 0.1.0 (roc_update + subscriptions)
    participant DATA as Data Plane (DataCatalog / DataFusion / LiveFeed / Flight)

    Note over GRID,AX: Example A: Filter change ("Preferred" or "BUY + IEX") -> All 3 islands diff & sync
    GRID->>DS: CustomEvent "grid-query-changed" (or toolbar/chart filter click)
    DS->>AX: POST /session/s_abc.../action/* (Origin checked + per-session Mutex)
    AX->>ROC: roc_update(Box(Model), Binary Wire HttpAction)
    ROC-->>AX: (Box(next_model), Binary Wire [cmds, subs(#live-grid, #live-kpi, #live-chart)])
    AX->>AX: reconcile_subscriptions(): diff fingerprints -> mint T1 (grid) & shared T2 (kpi + chart)
    AX-->>DS: HTTP 204 + SSE PatchElements (#live-grid[T1], #live-kpi[T2], #live-chart[T2]) + ReplaceUrl

    par Island 1: AG Grid infinite viewport paging (+ optional Live CDC)
        DS-. "Morph ticket=T1 (skips data-ignore div)" .-> GRID
        GRID->>DATA: WS /ws/flight?ticket=T1&mode=paged&live=...
        DATA-->>GRID: [0x00 Schema] + {"type":"ready","totalRows":N}
        GRID->>DATA: {"reqId":1,"start":0,"end":500}
        DATA-->>GRID: [0x04 | reqId=1 | Arrow IPC 500-row block]
        opt Live Tape Active
            DATA-->>GRID: [0x02 Upsert | filtered ticks] & [0x03 Remove | cancelled rows]
        end
    and Island 3: DataFusion KPI / VWAP / Notional strip (shares ticket T2)
        DS-. "Morph ticket=T2 (skips data-ignore div)" .-> KPI
        KPI->>DATA: WS /ws/flight?ticket=T2&mode=summary&price_col=...&value_col=...
        DATA-->>KPI: [0x00 Schema] + [0x01 Add: 1-row DataFusion VWAP/Notional batch] + {"type":"ready"}
    and Island 2: React 19 chart aggregation (shares ticket T2; local useState preserved)
        DS-. "Morph ticket=T2 (skips data-ignore div)" .-> CHART
        CHART->>DATA: WS /ws/flight?ticket=T2&mode=aggregate&group_by=...&live=...
        DATA-->>CHART: [0x00 Schema] + [0x01 Add: group/count/total batch] + {"type":"ready"}
        opt Live Tape Active
            DATA-->>CHART: [0x02 Upsert | incremental grouped batch] + {"type":"tick","totalRows":N}
        end
    end

    Note over GRID,CHART: Example B: Pure Price sort on Trades All (10M) -> ONLY #live-grid updates; #live-kpi & #live-chart are no-ops!
```

---

## 4. Boundary 1: Rust ↔ Roc 0.1.0 Native FFI (`host/src/{ffi,wire}.rs` ↔ `platform/{main,Wire}.roc`)

### 4.1 Static Archive Linking & Entrypoints

Roc's platform linker drives final binary linking:

1. Cargo compiles `host/` as `crate-type = ["staticlib"]` (`host/Cargo.toml`) → `host/target/release/libhost.a`.
2. `mise run host-build` installs `libhost.a` into `platform/targets/<roc-target>/libhost.a` (`arm64mac`, `x64mac`, `x64glibc`, `arm64glibc`) and writes a cache stamp (`platform/targets/.host-built`).
3. `platform/main.roc` provides three native C-ABI entrypoints (single-underscore names, since `roc__` is reserved in Roc 0.1.0):
   * `"roc_init": List(U8) -> (Box(Model), List(U8))`
   * `"roc_update": Box(Model), List(U8) -> (Box(Model), List(U8))`
   * `"roc_drop_model": Box(Model) -> {}` (consuming no-op so the Roc compiler generates the full recursive decref!)
4. `roc build app/main.roc --output=data-explorer` links native Roc object code with `libhost.a` (which exports C `main()` and Roc's six C runtime symbols).

### 4.2 Roc 0.1.0 Runtime Symbols, `Box(Model)` & Compile-Time ABI Guards

In Roc `0.1.0` (`src/builtins/host_abi.zig` `ExternHostFns`), compiled binaries resolve memory and diagnostics via six exported C linker symbols in `host/src/ffi.rs`: `roc_alloc`, `roc_dealloc`, `roc_realloc`, `roc_dbg`, `roc_expect_failed`, and `roc_crashed`.

* **`RocStepResult` (`(Box(Model), List(U8))`):** Verified with compile-time `size_of` / `align_of` / `offset_of!` assertions in `host/src/ffi.rs` (`model: RocBox` at offset 0, `wire_out: RocList` at offset 8 on 64-bit, total 32 bytes).
* **`OwnedRocModel` RAII wrapper:** Each session stores `Option<OwnedRocModel>` inside its `tokio::sync::Mutex<SessionTeaState>`. Dropping a session (e.g., on idle TTL eviction) automatically calls `roc_drop_model`, freeing the entire recursive Roc `Model` graph with zero Rust knowledge of `Model`'s layout.
* **`RocList` ownership:** Positive refcounts starting at `1` (`0` = `REFCOUNT_STATIC_DATA`, `isize::MIN` = `REFCOUNT_FRAME`), seamless-slice aware (`SEAMLESS_SLICE_TAG = 1`). Verified **`0 leaks for 0 total leaked bytes`** via macOS `leaks` across session evictions, DataFusion aggregations, and live 10M-row browser sessions.

### 4.3 Type-Tagged Binary `Wire` Codec (`platform/Wire.roc` ↔ `host/src/wire.rs`)

Instead of JSON-escaping large HTML fragments across FFI, every `roc_init` and `roc_update` call exchanges compact **type-tagged binary `Wire` payloads** (inspired by Joy's `Wire.roc`):

* Every value is prefixed with a 1-byte type tag (`1=u8`, `3=u32`, `4=u64`, `7=bool`, `8=bytes`, `9=str`), followed by little-endian fixed bytes or `u32` byte-length + raw UTF-8.
* HTML patches and island templates cross as **raw UTF-8 byte slices** with zero JSON escaping/unescaping overhead.
* Any Rust ↔ Roc schema mismatch fails loudly with a pinpoint `WireError::Mismatch { value, wanted, found }`.

### 4.4 Per-Tab Sessions, URL Navigation & Dev SSE Action Replay (`host/src/{lib,replay}.rs`)

* **Per-tab isolated sessions:** `GET /` reads `static/index.html`, mints a fresh 128-bit HMAC session ID (`s_<32-hex>`), validates all incoming session IDs against `[A-Za-z0-9_-]{1,64}`, and injects it into `__SESSION_ID__`. Two open browser tabs never clobber one another's TEA state.
* **Boot `flags` & `Cmd.ReplaceUrl`:** `data-init="@get('/session/__SESSION_ID__/stream' + window.location.search)"` passes the browser's URL query string into `init(flags)` so deep links like `/?view=trades&side=BUY&venue=IEX&row_limit=all&live=on` hydrate directly into the matching Roc domain ADT. View/filter/clear updates emit `Cmd.ReplaceUrl`, executed via Datastar `ExecuteScript` (`window.history.replaceState` with strict same-origin relative path validation).
* **Per-session serialization & bounded memory:** Per-session `tokio::sync::Mutex<SessionTeaState>` serializes concurrent actions on the same session (`0` lost updates) while running different sessions in parallel. Each session uses a 16-slot SSE broadcast ring buffer; a background sweeper evicts idle disconnected sessions (`SESSION_IDLE_TTL_SECS`, default `300s`), dropping `OwnedRocModel` via `roc_drop_model`.
* **Opt-in dev SSE action replay (`DEV_REPLAY_FILE`):** Enabled automatically by `mise run dev` (`DEV_REPLAY_FILE=.dev-replay.jsonl`, disabled / zero-overhead when unset). Records each session's boot query and actions; when a developer edits Roc code and restarts the server (~2s), open browser tabs' EventSources automatically reconnect to `/session/{id}/stream` and the host replays their recorded actions into the rebuilt Roc binary—restoring the exact view, filters, sort, and row selection without reloading.

---

## 5. Boundary 2: Roc Query IR → Rust Arrow Data Plane & Arrow Flight (`platform/Query.roc` ↔ `host/src/{catalog,datafusion_engine,live_feed,tickets,flight_ws}.rs`)

### 5.1 Pure Roc Domain-to-IR Compilation

Domain modules in `app/Domain/` (`Equity.roc`, `Account.roc`, `Trade.roc`) keep all validation, ADTs, column configs (`col_config_json`), chart specs (`chart_spec`), and KPI specs (`kpi_spec`) pure in Roc, compiling state into `pf.Query` JSON predicates/sort/limit/batchSize.

### 5.2 Pre-Upgrade HMAC-SHA256 Tickets & Security (`host/src/tickets.rs`, `host/src/lib.rs`, `host/src/flight_ws.rs`)

* **Ticket format:** `TicketSigner` mints `<base64url(json_claims)>.<base64url(hmac_sha256)>` (300s TTL), where `json_claims` is:
  ```json
  {
    "session_id": "s_9971b1c4...",
    "dataset": "trades-10m.csv",
    "filter": "{\"predicates\":[{\"col\":\"side\",\"op\":\"eq\",\"val\":\"BUY\"}],\"defaultSort\":[],\"gridQuery\":{}}",
    "exp_unix": 1796260687
  }
  ```
* **Pre-upgrade enforcement:** `ws_flight_handler` verifies the `Origin` header (`403 Forbidden` on cross-origin unless `ALLOWED_ORIGIN` matches) and HMAC signature + expiry in constant time (`401 Unauthorized` on failure) **before** calling `ws.on_upgrade(...)`. `GET /export` enforces the exact same ticket check before exporting CSV or Parquet bytes.
* **Production secret guard & observability:** Setting `APP_ENV=production` refuses startup with the default `"dev-only-secret"`. `GET /healthz` and `GET /metrics` expose active sessions, cached datasets, `QueryCache` hit/miss counters, active live subscribers, and query engine mode.

### 5.3 Embedded Data Plane: `DataCatalog`, Apache DataFusion 46, Parquet 54 & `LiveFeed`

When `FLIGHT_ADDR` is unset, `DataCatalog` + `DataFusionEngine` + `LiveFeed` execute verified ticket claims locally against any safe `.csv` or `.parquet` basename in `DATA_DIR`:

* **Parquet + CSV auto-discovery & chunked caching:** Reads `.parquet` files directly (and automatically prefers a companion `<stem>.parquet` when present next to `<stem>.csv`) or streams CSVs into cached **65,536-row** Arrow `RecordBatch`es with per-file `load_locks` cold-load deduplication.
* **Shared ticket-keyed `QueryCache`:** Bounded 32-entry / 60s TTL cache keyed by `(dataset, filter_json)` storing `Arc<PagedQuery>`, tracked via `/metrics` so repeated queries or multiple islands hit in **`<1 ms`**.
* **Apache DataFusion 46 Engine (`host/src/datafusion_engine.rs`):** Registers out-of-core Parquet tables via `register_parquet` (predicate pushdown, row-group pruning, column projection) or zero-copy cached `MemTable`s. Compiles Roc `Query` IR + compound AG Grid `AND`/`OR`/`inRange` filters into type-safe DataFusion `Expr` trees (zero SQL string interpolation). Powers `mode=summary` (`<arrow-kpi>`: `row_count`, `total_qty`, `avg`, `min`, `max`, **VWAP**, **Total Notional**), full `QUERY_ENGINE=datafusion` paging, and `FLIGHT_ADDR` summary parity.
* **Schema-agnostic `LiveFeed` CDC (`host/src/live_feed.rs`):** Samples 512 evenly strided rows across any dataset's full range and broadcasts realistic `[0x02 Upsert]` and `[0x03 Remove]` Arrow `RecordBatch` deltas (~400 ms) **only while at least one subscriber is connected** (`0` background tasks when idle). Every tick is filtered through the exact verified ticket predicates before reaching `<arrow-grid>` or `<arrow-chart>`.
* **Ticket-authenticated CSV & Zstd Parquet export (`GET /export?ticket=...&format=csv|parquet`):** Streams the exact authorized filtered/sorted slice (up to 500,000 rows) as CSV or Zstd-compressed Apache Parquet.
* **Pre-sorted `O(1)` sorts, parallel Top-K & parallel group-by:** Retains `detect_sorted_asc_columns` (`<0.1 ms`), parallel `std::thread::scope` key-packed Top-K (`select_nth_unstable`), low-cardinality `Utf8` bucket counting sort (`13–29 ms`), and parallel group-by aggregation (`11 ms` across 10M rows).

### 5.4 External Apache Arrow Flight gRPC Capability (`FLIGHT_ADDR`)

Because the Rust host decouples authorization and transport from storage, **pointing `FLIGHT_ADDR` (e.g., `FLIGHT_ADDR=http://127.0.0.1:8815`) to any external Apache Arrow Flight gRPC server requires zero changes to Roc (`app/`, `platform/`) or the browser islands (`static/`)**.

```mermaid
flowchart LR
    B["Browser Islands (arrow-grid / arrow-kpi / streaming client)"]
    WS["Axum /ws/flight (Origin Guard + Pre-Upgrade HMAC Verify)"]
    FC["arrow_flight::FlightClient::do_get (Tonic gRPC Channel)"]
    EXT["External Arrow Flight Server (DuckDB / DataFusion / Ballista / Python pyarrow.flight)"]
    DFB["DataFusionEngine::summarize_batches & PagedQuery::from_batches"]

    B -- "WS /ws/flight?ticket=HMAC_T&mode=paged|summary|stream" --> WS
    WS -- "1. Verify HMAC & TTL pre-upgrade" --> WS
    WS -- "2. Forward raw verified JSON claims as Flight Ticket" --> FC
    FC -- "3. gRPC DoGet(Ticket)" --> EXT
    EXT -- "4. Stream Arrow FlightData RecordBatches" --> FC
    FC -- "mode=stream: zero-copy IPC + grid_op metadata" --> B
    FC -- "mode=paged / mode=summary" --> DFB
    DFB -- "500-row 0x04 pages or 1-row DataFusion VWAP/KPI batch" --> B
```

#### How the Arrow Flight Bridge Works (`host/src/lib.rs`, `host/src/flight_ws.rs`)

1. **Startup Connection (`host/src/lib.rs`):** When `FLIGHT_ADDR` is non-empty, Axum opens a multiplexed `tonic::transport::Channel` at startup and stores it in `AppState.flight_channel`.
2. **Zero-Trust Ticket Forwarding:** The browser **never** talks directly to the Flight server and cannot forge a `Ticket`. `ws_flight_handler` verifies the HMAC-SHA256 signature and `exp_unix` TTL first, extracts the verified raw `json_claims` bytes (`{ session_id, dataset, filter, exp_unix }`), and passes them as `arrow_flight::Ticket::new(raw_ticket_bytes)` into `FlightClient::do_get(...)`.
3. **Multi-Mode Bridging (`bridge_flight_to_ws` in `host/src/flight_ws.rs`):**
   * **`mode=stream` *(zero-copy streaming)*:** Streams each incoming Flight `RecordBatch` directly over WebSocket using schema-once Arrow IPC (`0x00 Schema` sent once on the first batch, then one binary frame per batch). Honors optional Arrow schema metadata key `grid_op`:
     * `"add"` → `0x01 Add`
     * `"remove"` → `0x03 Remove`
     * `"upsert"` *(or omitted)* → `0x02 Upsert`
   * **`mode=paged` *(AG Grid `infinite` parity)*:** Collects the Flight `do_get` stream into `PagedQuery::from_batches(schema, batches)`, sends `[0x00 Schema]` + `{"type":"ready","totalRows":N,"queryMs":...}`, and serves random-access `{reqId, start, end}` viewport blocks (`0x04 Page`) cleanly to `<arrow-grid>`.
   * **`mode=summary` *(DataFusion `<arrow-kpi>` parity)*:** Collects the Flight `do_get` stream and evaluates `DataFusionEngine::summarize_batches` (`row_count`, `total_qty`, `avg`, `min`, `max`, **VWAP**, **Total Notional**), streaming the 1-row summary batch to `<arrow-kpi>` (`engine: "flight+datafusion"`).
   * **Note on `mode=aggregate` over `FLIGHT_ADDR`:** Currently `bridge_flight_to_ws` routes `paged`, `summary`, and `stream` explicitly; extending it to `mode=aggregate` (either via local group-by over Flight batches or by forwarding `group_by`/`value_col` inside Flight SQL / ticket claims) is a drop-in arm in `bridge_flight_to_ws`.

#### Contract for Implementing a Compatible External Flight Server

Any external Arrow Flight server (Rust `arrow-flight`, Python `pyarrow.flight`, DuckDB/DataFusion Flight service) plugs directly into `roc-axum-arrow` by implementing `DoGet(Ticket)`:
1. Parse `ticket.ticket` as UTF-8 JSON matching `FlightTicketClaims` (`session_id`, `dataset`, `filter`, `exp_unix`).
2. Parse `filter` JSON (`predicates`, `defaultSort`, `gridQuery.{sort,filter}`, `limit`, `batchSize`) and execute against the backing warehouse/engine.
3. Stream Arrow `RecordBatch`es back over gRPC (optionally tagging schema metadata `"grid_op": "add" | "upsert" | "remove"` for streaming CDC).

---

## 6. Boundary 3: Server ↔ Browser Light-DOM Islands (`static/`)

### 6.1 Control Channel (Datastar 1.0.4) & Light-DOM Isolation (`data-ignore` + `data-ignore-morph`)

* **Race-free bootstrap:** Axum subscribes the SSE broadcast receiver **before** spawning `/init` so initial patches are never missed.
* **Why BOTH `data-ignore-morph` AND `data-ignore` are required on every island mount `<div>`:**
  * `data-ignore-morph` protects mounted AG Grid / React / KPI roots when Datastar SSE morphs attributes (`ticket`, `col-config`, `group-by`, `active-value`, `live`, `clear-seq`) on the outer custom element.
  * `data-ignore` tells Datastar's document-wide `MutationObserver` to skip scanning every DOM node created/destroyed inside the island during AG Grid virtual scrolling or React reconciliation.
* **Typed HTML & XSS safety:** All HTML fragments are built via typed helpers in `platform/Html.roc` (`Html.ds_on`, `Html.ds_post_action`, `Html.ds_ignore_island`), automatically escaping `&`, `<`, `>`, `"`, and `'`.

### 6.2 Binary WebSocket Arrow IPC Wire Protocol (`/ws/flight`)

| Mode (`?mode=`) | Binary Opcodes & Control Frames | Consumer |
| :--- | :--- | :--- |
| **`paged`** *(+ `&live=true`)* | Server→Client: `[0x00 \| Arrow Schema]`, `{"type":"ready","totalRows":N,"queryMs":...}`, optional live `[0x02 Upsert]` & `[0x03 Remove]` Arrow IPC.<br>Client→Server: `{"reqId":1,"start":0,"end":500}` → Server→Client: `[0x04 \| reqId:u32le \| Arrow RecordBatch IPC]`. | `<arrow-grid>` (AG Grid `infinite` + live CDC overlay) |
| **`aggregate`** *(+ `&live=true`)* | Server→Client: `[0x00 \| Arrow Schema]`, `[0x01 \| Arrow RecordBatch (group, count, total)]`, `{"type":"ready",...}`, optional live `[0x02 Upsert]` + `{"type":"tick",...}`. | `<arrow-chart>` (React 19 chart island) |
| **`summary`** | Server→Client: `[0x00 \| Arrow Schema]`, `[0x01 \| 1-row DataFusion KPI Arrow RecordBatch (row_count, total_qty, avg, min, max, vwap, notional)]`, `{"type":"ready","engine":"DataFusion · ..."}`. | `<arrow-kpi>` (DataFusion KPI/VWAP & export strip) |
| **`stream`** *(default)* | Server→Client: `[0x00 \| Arrow Schema]`, chunked `[0x01 Add \| 0x02 Upsert \| 0x03 Remove \| Arrow RecordBatch IPC]` with `tokio::select!` early-close cancellation. | Streaming clients, benchmarks, `FLIGHT_ADDR` |

### 6.3 Three Air-Gapped Light-DOM Islands (`static/vendor/` + `static/arrow-{grid,chart,kpi}.js`)

All client libraries (`datastar.js`, `ag-grid-community.mjs`, `ag-grid.css`, `ag-theme-quartz.css`, `apache-arrow.mjs` + `fb/*.mjs`, `react.mjs`, `react-dom-client.mjs`) are vendored locally under `static/vendor/` for **zero-CDN offline operation**:

* **`<arrow-grid>`:** AG Grid Community v33 `infinite` row model (`cacheBlockSize: 500`, `maxBlocksInCache: 20`, `rowBuffer: 25`, `checkboxes: false`), live CDC overlay (`0x02 Upsert`/`0x03 Remove`), `clear-seq` synchronized filter reset (`Clear Filters`), and `ticket-expired` automatic recovery.
* **`<arrow-chart>`:** Zero-bundler singleton React 19 ESM preserving local `useState('count')` metric toggles across Datastar morphs and live CDC tick updates, bubbling `chart-slice-selected` events back into TEA.
* **`<arrow-kpi>`:** Pure-Roc 3rd subscribed island sharing `#live-chart`'s HMAC ticket, rendering Apache DataFusion KPI/VWAP/Notional summaries (`mode=summary`) and ticket-authenticated `Export CSV` / `Export Parquet` links.

---

## 7. Developer Workflow & Build Architecture (`mise.toml`)

* **Bootstrapping:** `mise.toml` pins `"github:roc-lang/roc" = "0.1.0"` and `rust = "stable"`.
* **Compile Rust once, iterate in Roc (~2–3s):** `mise run host-build` caches `libhost.a` via `sources`/`outputs` (`platform/targets/.host-built`), so `mise run build` and `mise run run` skip Cargo automatically when `host/` is unchanged. `mise run dev` runs with `DEV_REPLAY_FILE=.dev-replay.jsonl` and never invokes Cargo; `mise run test` executes all **48 Roc unit tests** (~3 ms) and **23 Rust host tests** (~1.2 s).
* **Adding a new CSV or Parquet dataset (pure Roc):** Drop `<name>.csv` or `<name>.parquet` into `DATA_DIR`, create `app/Domain/<Name>.roc` (ADTs, `to_predicates`, `col_config_json`, `chart_spec`, `kpi_spec`), add a variant to `ActiveView` in `app/main.roc`, and run `mise run dev`.

---

## 8. Verified Performance, Security & Concurrency Profile (Apple Silicon macOS)

| Workload | Measured Result |
| :--- | :--- |
| **Control Plane throughput** (64 workers, 3,840 POSTs → FFI → HMAC → SSE) | **`15,867 RPS`** (`p50=3.94 ms`, `p99=5.65 ms`, `0` errors) |
| **Same-session concurrent actions** (per-session mutex) | **`0/10` lost updates** |
| **Pre-upgrade invalid ticket flood & Origin CSRF guard** | **`300/300` HTTP `401`** before WS upgrade; **`403`** on cross-origin `POST`/WS; **`401`** on tampered `/export` |
| **10M-row CSV cold load** (16-way thundering herd, deduplicated single parse) | **`0.77 s`**, `501 MB` cached columnar RSS |
| **Concurrent zero-copy Arrow streaming** (16 × 250k = 4.0M rows in 16k chunks) | **`85.5M rows/s`** (`3.96 GB/s` wire+decode) |
| **Concurrent 10M-row filtered scans** (16 × 10M = 160M rows scanned) | **`2.87B rows scanned/s`** (`56 ms` wall) |
| **`250k` & `10M` parallel sorts (`mode=paged`) + `QueryCache`** | `trade_id DESC`: **`0.02–0.05 ms`**; `Symbol`: **`12–29 ms`**; `Price`: **`29–50 ms`** (`250k`) / **`90–177 ms`** (`10M`); cached slice hit: **`<1 ms`** |
| **10M-row React chart group-by (`mode=aggregate`)** | **`11 ms`** (all 10M rows), **`4 ms`** (`BUY + IEX` = 1.25M rows); **`0 ms`** (skipped via subscription diffing on pure unlimited sorts) |
| **Apache DataFusion 46 KPI / VWAP / Notional (`mode=summary`)** | Equities (`255` rows): **`2–7 ms`**; Trades `BUY + IEX` (`1.25M` rows): **`651 ms`** (`VWAP: $238.50`, `Notional: $76.02B`) |
| **Live CDC Tape (`0x02 Upsert` / `0x03 Remove`) + Air-Gapped Offline UI** | Filtered `BUY \| IEX` live ticks streamed to both AG Grid & React 19; **`0` external CDN requests**, **`0` console errors**, **`0` idle live tasks** |
| **Memory correctness (`macOS leaks`)** | **`0 leaks for 0 total leaked bytes`** across opaque `Box(Model)` evictions (`roc_drop_model`), binary `Wire` FFI, DataFusion 10M-row VWAP, Live CDC, and CSV/Parquet exports |
