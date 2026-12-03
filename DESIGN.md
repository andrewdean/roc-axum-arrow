# Architecture & Design Specification: Roc + Axum + Datastar + Arrow IPC & Flight

This document specifies the architecture of **roc-axum-arrow**, covering the cross-language boundaries between **Roc 0.1.0**, **Rust (Axum 0.8 + Apache Arrow 54 + Apache DataFusion 46 + Parquet 54 + Arrow Flight gRPC)**, and **air-gapped Browser JavaScript (Datastar 1.0.4 + Apache Arrow JS 18 + AG Grid 33 + React 19 + CodeMirror 6)**, how four Light-DOM islands stay synchronized via declarative TEA subscriptions, how **embedded DataFusion/Parquet** and **external Apache Arrow Flight gRPC servers (`FLIGHT_ADDR`)** share one zero-change control plane, and our deliberate non-use of WebAssembly (WASM).

---

## 1. Architectural Overview & Core Invariants

The system splits every user interaction into three isolated planes so that **domain logic, multi-island UI coordination, and HTML stay fast to iterate in pure Roc**, while **columnar data processing, parallel sorting/aggregation, Arrow Flight gRPC bridging, live CDC streaming, and networking live in a generic, compile-once Rust host**:

| Plane | Language / Runtime | Primary Files | Responsibility | Transport |
| :--- | :--- | :--- | :--- | :--- |
| **Control Plane** | **Roc 0.1.0** (native machine code) | `app/main.roc`, `app/Domain/{Auth,Grid,Equity,Account,Trade,VenueAnalytics,SqlWorkbench}.roc`, `platform/{main,Event,Cmd,Sub,Html,Wire,WireJson,Query}.roc` | Domain ADTs, pure-Roc RBAC & Row-Level Security (`Auth.Role`), opaque IDs, pure TEA `init(flags)`/`update`/`subscriptions`, declarative `Query` IR (incl. `InList`, `JoinSpec`, & read-only SQL Workbench `__sql__`), URL navigation codec (`Cmd.ReplaceUrl`), typed Datastar HTML rendering | Native C-ABI FFI (`roc_init`, `roc_update`, `roc_drop_model`) over opaque `Box(Model)` + type-tagged binary `Wire` ↔ Rust; Datastar HTTP `POST` + SSE ↔ Browser |
| **Data Plane & Host** | **Rust** (`staticlib`, Axum 0.8, Tokio, Arrow 54, DataFusion 46, Parquet 54, Arrow Flight / Tonic 0.12, AWS Cedar 4.15, `jsonwebtoken` 9 + `rustls`) | `host/src/{lib,authn,authz,audit,ffi,wire,replay,catalog,datafusion_engine,live_feed,tickets,flight_ws}.rs`, `policies/authz.cedar` | HTTP/SSE server, optional **JWT/OIDC AuthN** (`AUTH_JWT_SECRET` HS256 / `AUTH_JWKS_URL` RS256/ES256, `Bearer` + cookie, role-lock), authoritative **AWS Cedar 4.15 PDP** (`partial-eval` RBAC + RLS + hot-reload), **structured JSONL Cedar audit trail** (`AUDIT_LOG_FILE`), `X-Auth-Role` gateway header extraction, per-tab HMAC session IDs, same-origin CSRF/CSWSH guard, `/healthz`, `/metrics`, `/export` (CSV/Parquet, embedded + Flight), per-session serialization + idle eviction (`roc_drop_model`), subscription diffing, optional dev SSE action-replay, HMAC-SHA256 principal+role-bound ticket signing & pre-upgrade verification, schema-agnostic `DataCatalog` (CSV/Parquet + bounded `QueryCache`), Apache DataFusion SQL/Join/KPI engine (`mode=summary`, `JoinSpec`), schema-agnostic `LiveFeed` (`0x02 Upsert`/`0x03 Remove`), and full 4-mode **Arrow Flight gRPC pushdown & Live CDC proxy (`FLIGHT_ADDR`)** | Native C-ABI ↔ Roc; gRPC (`arrow-flight`) ↔ external Flight server; Binary WebSocket (`/ws/flight`) + HTTP (`/export`) ↔ Browser |
| **Arrow Flight Server** | **Rust** (`flight-server`, Tonic 0.12 + Arrow Flight 54 + DataFusion 46 + Parquet 54) | `flight-server/{Cargo.toml,src/main.rs}` | Standalone out-of-process Apache Arrow Flight gRPC server (`do_get`, `list_flights`) backed by DataFusion 46 + Parquet 54 (single-table + multi-table SQL joins + RLS predicates), plus `--convert-parquet` CSV → Zstd Parquet CLI | gRPC (`grpc://FLIGHT_BIND_ADDR`) ↔ `data-explorer` host (`FLIGHT_ADDR`) |
| **Client Islands** | **JavaScript** (air-gapped vendored ESM in `static/vendor/`, zero CDN, zero bundler) | `static/{index.html,arrow-grid.js,arrow-chart.js,arrow-kpi.js,arrow-sql-editor.js}`, `static/vendor/*` | Four Light-DOM custom-element islands (`<arrow-grid>` AG Grid v33 `infinite` + live CDC overlay; `<arrow-chart>` React 19 + live CDC bars; `<arrow-kpi>` DataFusion VWAP/Notional strip + CSV/Parquet/Arrow export; `<arrow-sql-editor>` CodeMirror 6 SQL editor with Cedar CLS-scoped autocomplete, SQL formatter, schema drawer & DataFusion `EXPLAIN` syntax viewer) isolated via `data-ignore` + `data-ignore-morph` with automatic expired-ticket recovery | SSE (`EventSource`) + `fetch` (`@post`) + Binary WebSocket (`ArrayBuffer`) |

### System Topology

```mermaid
flowchart LR
    subgraph Browser["Browser (Air-Gapped Local /vendor ESM, Zero CDN, Zero Bundler, No WASM)"]
        DS["Datastar 1.0.4 (Per-Tab Session + Signals + SSE Morph + URL Sync)"]
        AG["Island 1: arrow-grid (AG Grid 33 infinite + Live CDC)"]
        RC["Island 2: arrow-chart (React 19 + Live CDC)"]
        KPI["Island 3: arrow-kpi (DataFusion KPI/VWAP + CSV/Parquet/Arrow Export)"]
        SQLE["Island 4: arrow-sql-editor (CodeMirror 6 SQL + Cedar Schema + EXPLAIN)"]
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
            DOM["app/Domain/*.roc (Auth RBAC/RLS, Equity, Account, Trade, VenueAnalytics, Grid)"]
            QIR["platform/Query.roc (Predicates + InList + JoinSpec) + Sub.roc + Wire.roc"]
        end
    end

    DATAFILES["DATA_DIR/*.parquet & *.csv (trades-10m.parquet, venues-000, equity-000, account-000)"]
    FLIGHT["Standalone Arrow Flight gRPC Server (flight-server/ via FLIGHT_ADDR)"]

    DS -- "POST /session/:id/action/* (JSON Signals)" --> AX
    AX -- "SSE PatchElements + ExecuteScript(replaceState)" --> DS
    DS -. "Morph outer attrs (skips data-ignore + data-ignore-morph)" .-> AG
    DS -. "Morph outer attrs (skips data-ignore + data-ignore-morph)" .-> RC
    DS -. "Morph outer attrs (skips data-ignore + data-ignore-morph)" .-> KPI
    DS -. "Morph outer attrs (skips data-ignore + data-ignore-morph)" .-> SQLE
    AG -- "CustomEvents (grid-row-selected, grid-query-changed)" --> DS
    RC -- "CustomEvents (chart-slice-selected)" --> DS
    SQLE -- "CustomEvents (sql-run, sql-explain)" --> DS
    KPI -- "GET /export?ticket=T2&format=csv|parquet|arrow" --> AX

    AG -- "WS /ws/flight?ticket=T1&mode=paged&live=..." --> WS
    RC -- "WS /ws/flight?ticket=T2&mode=aggregate&live=..." --> WS
    KPI -- "WS /ws/flight?ticket=T2&mode=summary" --> WS
    SQLE -- "WS /ws/flight?ticket=T1&mode=paged (EXPLAIN) + GET /api/schema" --> WS
    WS -- "Binary Arrow IPC (0x00 Schema, 0x01 Add, 0x02 Upsert, 0x03 Remove, 0x04 Page)" --> AJS
    AJS --> AG
    AJS --> RC
    AJS --> KPI
    AJS --> SQLE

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

1. **Zero Arrow bytes cross into Roc:** Raw columnar `RecordBatch` payloads never traverse the Rust ↔ Roc FFI boundary. Roc operates solely on typed domain metadata (`Auth.Role`, `Equity.State`, `Account.State`, `Trade.State`, `VenueAnalytics.State`, opaque `RowId`, opaque `FlightTicket`) and declarative `Query` IR.
2. **Schema-agnostic Rust host (compile once):** Adding a new `.csv`, `.parquet`, or multi-table joined dataset—or adding a new synchronized UI island like `<arrow-kpi>`—requires **zero Rust changes and zero Cargo rebuilds**. All dataset-specific ADTs, RBAC/RLS policies, query predicates/joins, column display configs, chart specs, and KPI specs live purely in Roc.
3. **Full RBAC + RLS + CLS Governance Triad (AWS Cedar 4.15 PDP + Pure-Roc `Auth.roc`):** Authoritative policy enforcement runs in `host/src/authz.rs` using **AWS Cedar (`cedar-policy` 4.15)** partial evaluation (`is_authorized_partial` over `policies/authz.cedar` or `CEDAR_POLICY_FILE`) across actions (`Query`, `Export`, `LiveTape`, `ViewColumn`, `SqlQuery`), compiling residual `.cedar` RLS predicates once per ticket/request into Arrow/DataFusion filter pushdowns AND stripping CLS-denied columns (`Action::"ViewColumn"`, `resource is Column`) zero-copy from Arrow `Schema`/`RecordBatch`es before IPC serialization, Flight gRPC transfer, or CSV/Parquet export. Pure-Roc `app/Domain/Auth.roc` mirrors role state and RLS badges in the UI and strips only user predicates on `Clear Filters`; JWT claims and `X-Auth-Role` headers take strict precedence over `?role=`.
4. **Opaque `Box(Model)` + compiler-generated cleanup:** `Model` never gets serialized to JSON between requests; the Rust host holds an opaque `OwnedRocModel(Box(Model))` per session and invokes Roc's compiler-generated `roc_drop_model` on session eviction.
5. **Pre-upgrade Origin + HMAC authentication:** Same-origin `Origin` checks (`403`) and constant-time HMAC-SHA256 ticket verification (`401`) run in `host/src/flight_ws.rs` **before** `ws.on_upgrade(...)` is called—and in `/export` before reading any dataset—regardless of whether data is served from embedded DataFusion/Parquet or an external Arrow Flight gRPC server.
6. **Light-DOM island isolation (`data-ignore` + `data-ignore-morph`):** Every interactive client island mounts in Light DOM (no Shadow DOM) so global stylesheets apply directly, while its inner mount `<div>` carries **both** `data-ignore-morph` (protects mounted AG Grid / React / KPI roots from Datastar SSE morphing) and `data-ignore` (short-circuits Datastar's document-wide `MutationObserver` on high-frequency DOM mutations inside the island).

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

1. Cargo compiles `host/` as `crate-type = ["staticlib"]` (`host/Cargo.toml`, workspace root `Cargo.toml` sharing `crates/query-core`) → `target/release/libhost.a`.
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

## 5. Boundary 2: Roc Query IR → Rust Arrow Data Plane & Arrow Flight (`platform/Query.roc` ↔ `host/src/{catalog,datafusion_engine,live_feed,tickets,flight_ws}.rs` + `flight-server/`)

### 5.1 Pure Roc Domain-to-IR Compilation, SQL Joins & AWS Cedar 4.15 RBAC / Row-Level Security

Domain modules in `app/Domain/` (`Auth.roc`, `Equity.roc`, `Account.roc`, `Trade.roc`, `VenueAnalytics.roc`) keep all validation, ADTs, UI RBAC/RLS state, multi-table join definitions, column configs (`col_config_json`), chart specs (`chart_spec`), and KPI specs (`kpi_spec`) pure in Roc, compiling state into `pf.Query` JSON (`predicates` including `Eq`/`Contains`/`InList`, optional `join`, `defaultSort`, `gridQuery`, `limit`, `batchSize`):

* **Authoritative AWS Cedar 4.15 PDP (`host/src/authz.rs`, `policies/authz.cedar`) + Pure-Roc `Auth.roc`:**
  * Externalizable Cedar policies (`CEDAR_POLICY_FILE`, defaulting to `policies/authz.cedar` with embedded fallback) define both **action-level RBAC** (`Action::"Query"`, `Action::"Export"`, `Action::"LiveTape"`, `Action::"SqlQuery"`) and **row-level security**:
    * `Role::"admin"`: unrestricted `Query`, `Export`, `LiveTape`, and `SqlQuery` across all datasets.
    * `Role::"emea_desk"`: `Query`, `Export`, and **`SqlQuery`** (scoped via per-table Cedar RLS+CLS views!) with Cedar partial-eval RLS (`voting_rights == true` on Equities, `currency_code IN (EUR, GBP)` on Accounts, `venue IN (NYSE, BATS)` on Trades/Venue Analytics); **`LiveTape` denied (`403 Forbidden`)**.
    * `Role::"iex_trader"`: Equities unrestricted; Accounts `currency_code == "USD"`; Trades `venue == "IEX"` for `Query` & `LiveTape`; **`Export` denied (`403 Forbidden`) on `trades-10m.csv`** and **`SqlQuery` denied (`403 Forbidden`)**.
    * Reference dimension `venues-000.csv`: read-only `Query` permitted across roles, while CLS forbids `fee_bps` and `lit_market` on both `trades-10m.csv` and `venues-000.csv` for `iex_trader`.
    * Any unknown or tampered role fails closed (`Deny` → `403 Forbidden`).
  * `CedarAuthorizer::authorize_dataset` runs `Authorizer::is_authorized_partial` with known principal/action/`resource.dataset` and unknown row attributes (`RestrictedExpression::new_unknown`), compiling residual Cedar policies **once per ticket/request** into deduplicated Arrow/DataFusion filter predicates pushed straight into Parquet row-group pruning and vectorized scans.
  * **Column-Level Security (CLS) via AWS Cedar (`Action::"ViewColumn"`, `resource is Column`):** Cedar `forbid` rules strip sensitive columns server-side before any Arrow IPC, gRPC, CSV, or Parquet bytes leave the system (e.g., `EMEA Desk` hides `external_account_number` on Accounts; `IEX Trader` hides `fee_bps` and `lit_market` on Trades/Venue Join). `flight-server` strips `denied_columns` at the DataFusion projection layer before gRPC transfer, and `host/` enforces zero-copy `RecordBatch::project` locally across `mode=paged`, `mode=stream`, `live_cdc`, and `/export`. `reconcile_subscriptions` dynamically evaluates CLS against `#live-grid`'s `col-config` JSON keys (zero hardcoded schemas!) and injects `cls-hidden="__CLS_HIDDEN__"` into `<arrow-kpi>` to display `CLS: <cols> hidden` live (including across `.cedar` hot-reloads!).
  * **Live `.cedar` Hot-Reload & UI Action Capability Parity:** A 500 ms host watcher tracks `reload_count()` (catching reloads from both background ticks and request threads) via `CedarAuthorizer::reload_if_changed()` (atomic swap on valid parse; logs warning and retains the last valid policy set on syntax errors). On every reload, the host pushes `/sync-caps` to all active SSE sessions so open browser tabs update live with **zero server restart and zero page reload**. Live Cedar `capabilities_for_principal` directly drives `<arrow-kpi can-export="__CAN_EXPORT__">` (`Export Denied (Cedar)`) and `Model.can_live_tape` (`Live Tape (Denied · Cedar)`).
  * **Optional JWT / OIDC Authentication + PKCE (`S256`) Login Flow & `jwks_uri` Auto-Discovery (`host/src/authn.rs`):** Setting `AUTH_JWT_SECRET` (HS256/HS384/HS512), `AUTH_JWKS_URL` (RS256/ES256 with 5-minute cached JWKS refresh), or `OIDC_ISSUER_URL` alone (which automatically discovers `jwks_uri` from `/.well-known/openid-configuration`, defaulting issuer to `OIDC_ISSUER_URL` and audience to `OIDC_CLIENT_ID`) enables fail-closed authentication (`401 Unauthorized` on missing/invalid `Authorization: Bearer` or `Cookie: auth_token`). Extracts `sub` → Cedar `User::"<sub>"` and `role`/`roles[0]`/`groups[0]` → Cedar `Role::"<role>"`, locks the session (`role_locked = true`, returning `403 Forbidden` on `/set-role` escalation attempts), and displays the verified `JWT: <sub> · <Role>` badge + `Sign Out` (`/logout`) link in `#app-header`. Adding `OIDC_ISSUER_URL` + `OIDC_CLIENT_ID` + `OIDC_REDIRECT_URI` (optional `OIDC_CLIENT_SECRET`, `OIDC_SCOPES`) enables stateless OIDC Authorization Code + PKCE (`S256`) discovery, `GET /login` (setting HMAC-signed `HttpOnly; SameSite=Lax` `oidc_tx` cookie), `GET /auth/callback` (constant-time `state` + PKCE exchange + JWT verification + `HttpOnly` `auth_token` cookie), `GET /logout`, and automatic `GET /` redirect when unauthenticated.
  * **Structured JSONL Cedar Audit Trail + Live Ring Buffer, `GET /audit/recent` & Admin-Only `audit_events` SQL Table (`host/src/audit.rs`):** Every Cedar enforcement decision (ticket mint, `/ws/flight` upgrade, `/export`, `/audit/recent`) updates atomic decision counters (`audit_allow_total`, `audit_allow_rls_total`, `audit_deny_total` on `/metrics`), pushes into a bounded 1,000-entry in-memory ring buffer, and when `AUDIT_LOG_FILE` is set, appends flushed JSONL records (`ts_unix_ms`, `principal`, `role`, `action`, `dataset`, `decision`, `rls_predicates`, `latency_us`). Gated strictly by Cedar `Action::"ViewAudit"` (Admin-only; `403 Forbidden` for other roles), Admins can inspect live decisions via `GET /audit/recent?limit=100` OR run arbitrary DataFusion SQL directly over the live `audit_events` virtual Arrow table (`Cedar Audit Log` preset in SQL Workbench — working identically in both Embedded and Arrow Flight Pushdown modes!).
  * On boot (`init(flags)`), JWT claims take highest precedence, followed by an authenticated gateway header (`X-Auth-Role`), then `?role=` in dev/demo mode. Because RLS is enforced by Cedar inside every principal+role-bound HMAC ticket at mint time AND re-verified pre-upgrade in `/ws/flight` and `/export`, `Clear Filters` resets only user predicates while keeping RLS un-bypassable across `<arrow-grid>`, `<arrow-chart>`, `<arrow-kpi>`, `/export`, and `FLIGHT_ADDR`.
* **Declarative Multi-Table DataFusion SQL Joins (`Query.inner_join` / `JoinSpec`):** `app/Domain/VenueAnalytics.roc` declares an inner join (`trades-10m.csv` / `.parquet` ⋈ `venues-000.csv` on `venue = venue`) via `Query.encode_filter_with_join`. Neither `host/` nor `flight-server/` hardcodes any schema or table name—both execute the generic `JoinSpec` via DataFusion 46's `DataFrame::join(...)` and drop duplicate right-hand join keys cleanly.
* **Cedar-Gated Read-Only DataFusion SQL Workbench with Per-User RLS + CLS Scoped Views (`app/Domain/SqlWorkbench.roc`, `__sql__` tickets):**
  * 5th pure-Roc tab (`SQL Workbench (DataFusion)`) gated strictly by Cedar `Action::"SqlQuery"` (granted to `Role::"admin"` and `Role::"emea_desk"`, denied by default for `iex_trader`, hot-reloadable via `/sync-caps`). When denied, Roc renders a Cedar denial banner and declares `subscriptions(model) == []` (zero SQL tickets minted), while `host/src/lib.rs` and `host/src/flight_ws.rs` enforce `AuthzAction::SqlQuery` pre-upgrade and on `/export`.
  * **Per-table Cedar RLS + CLS DataFusion `ViewTable` scoping (`authz::sql_table_scopes`):** Before executing user SQL, `CedarAuthorizer` partial-evaluates both `Action::"Query"` (RLS predicates) and `Action::"ViewColumn"` (`resource.column == Unknown("column")` CLS column forbids) for each logical table (`equities`, `accounts`, `trades`, `venues`). Both **Embedded DataFusion** (`host/src/datafusion_engine.rs`) and **Arrow Flight Pushdown** (`flight-server/src/main.rs` via host-injected `sql_scopes` inside verified tickets) register each permitted table as a DataFusion `ViewTable` with RLS filters + CLS column projections applied and immediately deregister the temporary `__raw_<alias>` table so user SQL can never bypass RLS, read forbidden columns (e.g., `external_account_number` for `emea_desk`), or query raw backing tables.
  * **Defense-in-depth read-only validation + `Explain Plan` & Session Query History:** `validate_readonly_sql` strips an optional trailing `;` and accepts only single `SELECT`, `WITH`, or `EXPLAIN SELECT`/`EXPLAIN WITH` statements; `ensure_readonly_logical_plan` inspects the parsed DataFusion `LogicalPlan` (recursing into `Explain` and `Analyze` nodes) and forbids `Dml`, `Ddl`, `Copy`, and `Statement` plans; results are bounded at `50,000` rows. Clicking **`Explain Plan`** (`#explain-sql-btn`) streams DataFusion's `logical_plan` and `physical_plan` straight into `<arrow-grid>` (visually proving pushed-down Cedar RLS predicates and CLS column projections in both Embedded and Arrow Flight modes!), while pure-Roc `SqlWorkbench.State.history` retains the last 5 unique queries as XSS-safe index-based 1-click re-run chips alongside `⌘/Ctrl+Enter` execution.
  * **Cedar-Scoped `information_schema`, `GET /api/schema`, Stateless `POST /api/query` (incl. Zero-Copy Arrow IPC) & Admin Cedar Tooling (`GET /api/cedar/policies`, `POST /api/cedar/{check,validate,reload}`):** Enabling `SessionConfig::with_information_schema(true)` in both Embedded DataFusion and `flight-server` lets analysts query `information_schema.tables` / `information_schema.columns` (or click the 1-click **`Schema Catalog`** preset) while Cedar CLS `ViewTable` projections automatically hide forbidden columns (e.g. `external_account_number` is omitted for `EMEA Desk`) and hide `audit_events` from non-admins. `GET /api/schema` exposes that exact Cedar-scoped JSON metadata (`403` when `SqlQuery` is denied). `POST /api/query` (`?format=json|ndjson|csv|parquet|arrow`, `?limit=1..50000`) provides a stateless authenticated REST SQL API—including zero-copy `application/vnd.apache.arrow.stream` IPC readable directly by PyArrow/Polars/DuckDB—enforcing identical Origin CSRF, rate limiting, JWT/Header AuthN, Cedar `Action::"SqlQuery"` + RLS/CLS views, read-only validation (`400` on DDL/DML), and `QUERY_TIMEOUT_SECS` over both Embedded DataFusion and Arrow Flight Pushdown (with a 1-click pure-Roc **`Copy cURL`** button in SQL Workbench, **`Export Arrow`** link in `<arrow-kpi>`, and zero-JS native Invoker Commands **`API & Ops`** `[popover]` quick-reference in `#app-header`). Admin-only (`Action::"ViewAudit"`) `GET /api/cedar/policies` inspects the active `.cedar` source, `POST /api/cedar/check` dry-runs single decisions, `POST /api/cedar/validate` compiles candidate `.cedar` text in-memory without side effects (`400` on syntax error or `200` + 12-cell preview matrix), and `POST /api/cedar/reload` triggers an immediate atomic reload and SSE `/sync-caps` fanout. Axum applies transparent `gzip` compression (`tower-http` `CompressionLayer`, skipping SSE) and a `512 KiB` `DefaultBodyLimit`; Prometheus `/metrics/prometheus` exposes `roc_arrow_query_duration_ms_{bucket,sum,count}` latency histograms, and `ACCESS_LOG_JSON=1` enables structured JSON HTTP access logging.
  * Arbitrary resulting Arrow schemas stream straight into `<arrow-grid>` (`col-config="{}"` auto-generates columns from the Arrow IPC Schema frame), `<arrow-kpi>` (`mode=summary` over SQL results), and `/export?format=csv|parquet`. SQL syntax or validation errors return clean JSON `{"type":"error","message":"..."}` WebSocket frames rendered in `#stream-status` without triggering `ticket-expired` reconnect loops.

### 5.2 Pre-Upgrade HMAC-SHA256 Role-Bound Tickets & Security (`host/src/tickets.rs`, `host/src/authz.rs`, `host/src/lib.rs`, `host/src/flight_ws.rs`)

* **Ticket format:** `TicketSigner::mint_for_role` mints `<base64url(json_claims)>.<base64url(hmac_sha256)>` (300s TTL), binding the principal's normalized Cedar `role`, Cedar-hardened RLS predicates, user filters, and optional multi-table `join` specs:
  ```json
  {
    "session_id": "s_9971b1c4...",
    "role": "iex_trader",
    "dataset": "trades-10m.csv",
    "filter": "{\"predicates\":[{\"col\":\"venue\",\"op\":\"eq\",\"val\":\"IEX\"}],\"join\":{\"rightDataset\":\"venues-000.csv\",\"leftKey\":\"venue\",\"rightKey\":\"venue\",\"joinType\":\"inner\"},\"defaultSort\":[],\"gridQuery\":{}}",
    "exp_unix": 1796260687
  }
  ```
* **Pre-upgrade enforcement:** `ws_flight_handler` verifies the `Origin` header (`403 Forbidden`), constant-time HMAC signature + expiry (`401 Unauthorized`), and Cedar `Query` / `LiveTape` policy + RLS predicate injection (`403 Forbidden` on deny) **before** calling `ws.on_upgrade(...)`. `GET /export` enforces the exact same HMAC + Cedar `Action::"Export"` check before exporting CSV or Parquet bytes (embedded or over Arrow Flight).
* **Production secret guard, HTTP hardening, rate limiting, query timeouts, graceful shutdown & Prometheus observability (`host/src/security.rs`):** Setting `APP_ENV=production` refuses startup with the default `"dev-only-secret"` and enables HSTS (`Strict-Transport-Security`). Every HTTP response carries defense-in-depth headers: strict air-gapped `Content-Security-Policy` (`default-src 'self'`, `object-src 'none'`, `frame-ancestors 'none'`), `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, `Referrer-Policy`, `Permissions-Policy`, and sanitized/minted `X-Request-Id`. Bounded per-client token-bucket rate limiters (`RATE_LIMIT_RPS`, `EXPORT_RATE_LIMIT_RPM`) return `429 Too Many Requests` + `Retry-After` and track `roc_arrow_rate_limited_total`; `QUERY_TIMEOUT_SECS` (default `30s`) bounds DataFusion SQL Workbench & `/export` execution (`408` / clean WS error). Both `data-explorer` (`axum::serve(...).with_graceful_shutdown(...)`) and `flight-server` (`serve_with_shutdown(...)`) catch `SIGINT`/`SIGTERM`, drain active requests cleanly, and explicitly drop all remaining Roc `OwnedRocModel` sessions via `roc_drop_model` before exit. `GET /healthz`, `GET /metrics` (JSON by default, or Prometheus 0.0.4 text format when `Accept: text/plain` / `openmetrics`), and `GET /metrics/prometheus` expose active sessions, cached datasets, `QueryCache` hit/miss counters, active live subscribers, Cedar policy/reload counters, audit decision totals (`allow`/`allow_rls`/`deny`), `roc_arrow_flight_enabled`, and `roc_arrow_rate_limited_total`.

### 5.3 Embedded Data Plane: `DataCatalog`, Apache DataFusion 46, Out-of-Core Parquet 54 & `LiveFeed`

When `FLIGHT_ADDR` is unset, `DataCatalog` + `DataFusionEngine` + `LiveFeed` execute verified ticket claims locally against any safe `.csv` or `.parquet` basename in `DATA_DIR`:

* **Out-of-core Parquet conversion & auto-discovery:** `mise run convert-parquet` (via `flight-server --convert-parquet`) converts `trades-10m.csv` (**319.08 MB**, 10M rows) into Zstd-compressed **`trades-10m.parquet` (15.88 MB — 20.1× smaller)** in **`1.49 s`**. Both `DataCatalog` and `DataFusionEngine` automatically prefer `<stem>.parquet` when present alongside `<stem>.csv` and disable DataFusion 46's `execution.parquet.schema_force_view_types` (`false`) so Parquet string columns emit standard `DataType::Utf8` (full compatibility with `apache-arrow@18` JS, which does not decode IPC Type ID 24 `Utf8View`).
* **Shared ticket-keyed `QueryCache`:** Bounded 32-entry / 60s TTL cache keyed by `(dataset, filter_json)` storing `Arc<PagedQuery>`, tracked via `/metrics` so repeated queries or multiple islands hit in **`<1 ms`**.
* **Apache DataFusion 46 Engine (`host/src/datafusion_engine.rs`):** Registers out-of-core Parquet tables via `register_parquet` (predicate pushdown, row-group pruning, column projection) or zero-copy cached `MemTable`s. Compiles Roc `Query` IR (`Eq`, `Contains`, `InList`), `JoinSpec` multi-table joins (`trades-10m ⋈ venues-000`), and compound AG Grid `AND`/`OR`/`inRange` filters into type-safe DataFusion `Expr` trees (zero SQL string interpolation). Powers `mode=summary` (`<arrow-kpi>`: `row_count`, `total_qty`, `avg`, `min`, `max`, **VWAP**, **Total Notional**), joined queries (`paged`/`aggregate`/`summary`/`/export`), full `QUERY_ENGINE=datafusion` paging, and `FLIGHT_ADDR` parity.
* **Schema-agnostic `LiveFeed` CDC (`host/src/live_feed.rs`):** Samples 512 evenly strided rows across any dataset's full range and broadcasts realistic `[0x02 Upsert]` and `[0x03 Remove]` Arrow `RecordBatch` deltas (~400 ms) **only while at least one subscriber is connected** (`0` background tasks when idle). Every tick is filtered through the exact verified ticket predicates (including RLS!) before reaching `<arrow-grid>` or `<arrow-chart>`.
* **Ticket-authenticated CSV & Zstd Parquet export (`GET /export?ticket=...&format=csv|parquet`):** Streams the exact authorized filtered/joined/RLS-enforced slice (up to 500,000 rows) as CSV or Zstd-compressed Apache Parquet—working identically against embedded DataCatalog, DataFusion joins, and `FLIGHT_ADDR`.
* **Pre-sorted `O(1)` sorts, Rayon parallel Top-K & parallel group-by:** Retains `detect_sorted_asc_columns` (`<0.1 ms`), per-batch `BoundPredicate<'a>` hoisting, Rayon work-stealing parallel scans/Top-K (`select_nth_unstable`), low-cardinality `Utf8` bucket counting sort (`20–25 ms`), and parallel group-by aggregation (`8.4 ms` across 10M rows), scaling cleanly across Linux x86_64 (AMD/Intel), Linux ARM64, and macOS.

### 5.4 Standalone Apache Arrow Flight gRPC Server (`flight-server/`) & Full Mode Parity (`FLIGHT_ADDR`)

Because the Rust host decouples authorization and transport from storage, **pointing `FLIGHT_ADDR` (e.g., `FLIGHT_ADDR=http://127.0.0.1:8815`) to our standalone `flight-server` binary—or any external Apache Arrow Flight gRPC server—requires zero changes to Roc (`app/`, `platform/`) or the browser islands (`static/`)**.

```mermaid
flowchart LR
    B["Browser Islands (arrow-grid / arrow-chart / arrow-kpi) + /export"]
    WS["Axum /ws/flight & /export (Origin Guard + Pre-Upgrade HMAC Verify)"]
    FC["arrow_flight::FlightClient::do_get (Tonic gRPC Channel)"]
    EXT["Standalone flight-server/ (Tonic + Arrow Flight 54 + DataFusion 46 + Parquet 54)"]
    DFB["Host Adapters: PagedQuery / DataFusion summarize & aggregate / CSV+Parquet Export"]

    B -- "WS /ws/flight?ticket=HMAC_T&mode=paged|aggregate|summary|stream" --> WS
    B -- "GET /export?ticket=HMAC_T&format=csv|parquet" --> WS
    WS -- "1. Verify HMAC & TTL pre-upgrade (with Roc RLS + JoinSpec inside claims)" --> WS
    WS -- "2. Forward raw verified JSON claims as Flight Ticket" --> FC
    FC -- "3. gRPC DoGet(Ticket)" --> EXT
    EXT -- "4. Out-of-core Parquet / SQL Join RecordBatches (incl. empty-schema 0-row batch)" --> FC
    FC -- "mode=stream: zero-copy IPC + grid_op metadata" --> B
    FC -- "mode=paged / aggregate / summary / /export" --> DFB
    DFB -- "500-row 0x04 pages, grouped bars, 1-row VWAP/KPI batch, or CSV/Parquet download" --> B
```

#### How the Arrow Flight Server & Pushdown Bridge Work (`flight-server/src/main.rs`, `host/src/{lib,flight_ws}.rs`)

1. **Standalone Flight Server (`flight-server/`):** Ships as a dedicated Rust crate (`mise run flight-server`, listening on `FLIGHT_BIND_ADDR`, default `127.0.0.1:8815`). Implements `FlightService::list_flights` and `FlightService::do_get`, executing every verified `FlightTicketClaims` payload (single-table scans, RLS `Eq`/`Contains`/`InList` predicates, multi-table `JoinSpec` SQL joins, sorting, and limits) via Apache DataFusion 46 + Parquet 54 (`schema_force_view_types = false`, with cached small CSV `MemTable`s).
2. **Resilient Lazy Auto-Reconnect Channel, Kubernetes `/readyz` & Pure-Rust TLS / mTLS (`host/src/lib.rs`, `flight-server/src/main.rs`):** When `FLIGHT_ADDR` is non-empty, Axum constructs a lazy self-healing `tonic::transport::Channel` (`connect_lazy()` with `5s` connect timeout, `QUERY_TIMEOUT_SECS` RPC timeout, and `30s` TCP + HTTP/2 keepalives) so `data-explorer` boots cleanly in any startup order and automatically reconnects if `flight-server` restarts with zero host downtime. `GET /readyz` probes Cedar readiness + live `FlightClient::list_flights` (`200 OK` when connected, `503 Service Unavailable` when unreachable). Setting `FLIGHT_TLS_CERT` + `FLIGHT_TLS_KEY` (and optional `FLIGHT_TLS_CLIENT_CA`) on `flight-server`, paired with `FLIGHT_ADDR=https://...`, `FLIGHT_TLS_CA_CERT`, optional `FLIGHT_TLS_DOMAIN`, and optional `FLIGHT_TLS_CLIENT_CERT` + `FLIGHT_TLS_CLIENT_KEY` on `data-explorer`, encrypts all east-west Arrow Flight gRPC traffic with pure-Rust `rustls` TLS or **mutual TLS (mTLS)** (zero OpenSSL system dependencies). The browser **never** talks directly to the Flight server and cannot forge a `Ticket`; `ws_flight_handler` and `export_filtered` verify the HMAC-SHA256 signature, `exp_unix` TTL, and Cedar PDP policy first, then forward the raw verified `json_claims` bytes (enriched with an optional `"rpc"` pushdown directive and `"sql_scopes"`) as `arrow_flight::Ticket`.
3. **Pushdown Arrow Flight RPC Modes + Generic Fallback (`bridge_flight_to_ws` in `host/src/flight_ws.rs`):**
   * **`mode=paged` (`op: "page_meta"` + `op: "page"` + optional `live=true` `op: "live_cdc"`):** Handshake sends `{"op":"page_meta"}` — `flight-server` runs DataFusion `COUNT(*)` and returns a **0-row** Flight Schema message tagged with `flight_pushdown=page_meta` + `total_rows=<N>` (`stream.schema()`). On every AG Grid viewport scroll request (`{reqId, start, end}`), the host issues `{"op":"page","offset":start,"limit":end-start}` and transfers **only ≤500 rows** over gRPC! When `live=true`, the host simultaneously subscribes to `{"op":"live_cdc"}` over Arrow Flight gRPC (sampling rows strictly matching the verified ticket's filters/joins/RLS and tagging trailing `__cdc_op` `"upsert"`/`"remove"`) and multiplexes `[0x02 Upsert]` / `[0x03 Remove]` frames onto the WebSocket via `tokio::select!`.
   * **`mode=aggregate` (`op: "aggregate"` + optional `live=true` `op: "live_cdc"`):** Sends `{"op":"aggregate","group_by":...,"value_col":...}` — `flight-server` executes DataFusion `GROUP BY` remotely and returns **only the N grouped bars** (`1–20` rows, `<1 KB`) tagged with `flight_pushdown=aggregate` + `total_rows=<N>`. When `live=true`, subscribes to `{"op":"live_cdc"}`, incrementally updates the ≤20 in-memory group buckets, and pushes `[0x02 Upsert]` + `{"type":"tick","totalRows":N,"ticks":K}` live to `<arrow-chart>`.
   * **`mode=summary` (`op: "summary"`):** Sends `{"op":"summary","price_col":...,"value_col":...}` — `flight-server` computes `row_count`, `total_qty`, `avg`, `min`, `max`, **VWAP**, and **Total Notional** remotely and returns **1 single row** (`~300 bytes`) tagged with `flight_pushdown=summary` (`engine: "Arrow Flight Pushdown · DataFusion"`).
   * **Automatic Generic Flight Fallback:** If connected to a third-party Arrow Flight server that ignores `"rpc"` and omits `flight_pushdown` schema metadata, `bridge_flight_to_ws` automatically falls back to host-side `PagedQuery::from_batches`, `DataFusionEngine::aggregate_batches`, and `DataFusionEngine::summarize_batches`.
   * **`mode=stream` & `GET /export?ticket=...&format=csv|parquet`:** Stream full authorized/RLS-filtered batches directly (honoring optional `grid_op` metadata on streaming CDC, and writing CSV or Zstd Parquet downloads on `/export`).

#### Contract for Plugging In Any External Flight Server

Any external Arrow Flight server (our `flight-server/`, DuckDB, Ballista, Python `pyarrow.flight`, or a cloud warehouse Flight endpoint) plugs directly into `roc-axum-arrow` by implementing `DoGet(Ticket)`:
1. Parse `ticket.ticket` as UTF-8 JSON matching `FlightTicketClaims` (`session_id`, `dataset`, `filter`, `exp_unix`).
2. Parse `filter` JSON (`predicates`, optional `join`, `defaultSort`, `gridQuery.{sort,filter}`, `limit`, `batchSize`) and execute against the backing warehouse/engine.
3. Stream Arrow `RecordBatch`es (standard `Utf8` strings; emit an empty schema-bearing batch on 0 matches; optionally tag schema metadata `"grid_op": "add" | "upsert" | "remove"` for streaming CDC).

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
* **`<arrow-kpi>`:** Pure-Roc 3rd subscribed island sharing `#live-chart`'s HMAC ticket, rendering Apache DataFusion KPI/VWAP/Notional summaries (`mode=summary`) and ticket-authenticated `Export CSV` / `Export Parquet` / `Export Arrow` links.
* **`<arrow-sql-editor>`:** Pure-Roc 4th subscribed Light-DOM island (`static/arrow-sql-editor.js` + air-gapped vendored `static/vendor/codemirror-sql.mjs`, 129 KB gzipped, zero Web Workers, zero CSP relaxation, **zero Rust host changes**), providing PostgreSQL/DataFusion SQL syntax highlighting with `light-dark()` adaptive tokens, live AWS Cedar CLS-scoped schema autocomplete from `GET /api/schema`, `⌘/Ctrl+Enter` / `⌘/Ctrl+Shift+Enter` execution shortcuts, and an integrated read-only syntax-highlighted DataFusion `EXPLAIN` Plan viewer (`Both` / `Logical Plan` / `Physical Plan` tabs + `Copy Plan`) streaming Arrow IPC over the shared HMAC-verified `/ws/flight?mode=paged` ticket.

---

## 7. Developer Workflow, Containerization & CI (`mise.toml`, `Dockerfile`, `.github/workflows/ci.yml`)

* **Bootstrapping:** `mise.toml` pins `"github:roc-lang/roc" = "0.1.0"` and `rust = "stable"`.
* **Compile Rust once, iterate in Roc (~2–3s):** `mise run host-build` caches `libhost.a` via `sources`/`outputs` (`platform/targets/.host-built`), so `mise run build` and `mise run run` skip Cargo automatically when `host/` is unchanged. `mise run dev` runs with `DEV_REPLAY_FILE=.dev-replay.jsonl` and never invokes Cargo; `mise run convert-parquet` converts `trades-10m.csv` → Zstd `trades-10m.parquet`; `mise run flight-server` launches the standalone Arrow Flight gRPC server.
* **Pure-Roc Dark / Light / System Theme & Row Detail Inspector (`app/main.roc` + `static/index.html` + `static/arrow-grid.js`):** `Model.theme : [System, Light, Dark]` hydrates from `?theme=dark|light`, cycles via `/cycle-theme`, and sets `data-theme="system|light|dark"` on `#app-header`, using `<meta name="color-scheme" content="light dark">`, CSS `light-dark(...)`, and `:root:has(#app-header[data-theme="dark"|"light"])` with **zero JS**. Clicking any row across all 5 tabs renders a pure-Roc XSS-escaped key-value **Row Detail Inspector** (`.row-detail-grid`, respecting Cedar CLS automatically) plus a 1-click **`Copy Link`** button in `#inspector-panel`.
* **Testing, Benchmarking, OpenAPI 3.1 & Kubernetes Deployment:** `mise run test` executes all **80 Roc unit tests** (~5–11 ms, incl. `SqlWorkbench` presets + `SchemaCatalog` + `AuditSummary`, `EXPLAIN` mode, deduplicated session query history, pure-Roc `Theme` cycling, Row Detail Inspector rendering, JSON escaping, JWT `Sign Out` header rendering, and Cedar `can_sql_query` gating), **35 Rust host tests** (incl. OpenAPI 3.1 `/openapi.json` spec validation, HS256 JWT AuthN, full in-process mock OIDC Discovery + `jwks_uri` auto-discovery + PKCE `S256` `/login`/`/auth/callback`/`/logout` flow, token-bucket rate limiter & `X-Request-Id` sanitization, structured JSONL Cedar audit logging + live ring buffer & Arrow `RecordBatch` materialization, AWS Cedar partial-eval RBAC/RLS/CLS/`SqlQuery`/`ViewAudit`/`sql_table_scopes`, read-only SQL RLS+CLS scoped views + `EXPLAIN` plan + `information_schema` CLS omission + Admin-only `audit_events` virtual table & write-rejection validation, Prometheus exposition format, capabilities, and safe hot-reload, ~1.2 s), and **1 Arrow Flight gRPC integration test** (~0.09 s). `deploy/k8s/` ships hardened non-root, read-only-rootfs Kustomize manifests (`flight-server.yaml`, `data-explorer.yaml`, `cedar-configmap.yaml`) with `/healthz`/`/readyz` probes and Prometheus scrape annotations. `mise run bench` (`scripts/bench.mjs`) runs a zero-dependency repeatable benchmark suite. `tests/e2e/smoke.spec.mjs` runs automated Playwright browser verification locally and in CI against **both** Embedded DataFusion and Arrow Flight Pushdown (incl. live mTLS `grpcs://` and post-restart auto-reconnected Flight) modes (zero-CDN air-gapped check, strict CSP with zero violations, security headers & `X-Request-Id`, `/openapi.json`, pure-Roc Row Detail Inspector & Dark Theme toggle, 3-island sync, `Clear Filters`, un-clearable `EMEA Desk` RLS + CLS-stripped CSV export, Cedar `Live Tape (Denied · Cedar)` & `Export Denied (Cedar)` & `CLS:` UI parity, AG Grid column omission, direct `/export` HTTP `403`, joined `Venue Analytics` view, Cedar-gated `SQL Workbench` denial for `IEX Trader`, scoped RLS+CLS SQL views + `Explain Plan` + `Recent` history chip for `EMEA Desk`, unscoped SQL + `Cedar Audit Log` + `Schema Catalog` + `/audit/recent` + `/api/schema` `200`/`403`, live `.cedar` hot-reload with zero page reload, `/healthz`, `/readyz`, `/metrics`, and `/metrics/prometheus`).
* **Production Container, Compose & GitHub Actions CI:** Multi-stage non-root `Dockerfile` ships both `data-explorer` and `flight-server` on `debian:bookworm-slim` with a built-in `/healthz` `HEALTHCHECK`. `docker-compose.yml` wires the 2-service `flight-server` + `data-explorer` stack with live-mounted `policies/authz.cedar`, `AUDIT_LOG_FILE`, and optional JWT/OIDC env vars. `.github/workflows/ci.yml` runs unit tests, release builds, Playwright E2E (embedded + Arrow Flight), and a `docker-build` validation job on every push/PR.
* **Adding a new CSV, Parquet, or Joined dataset (pure Roc):** Drop `<name>.csv` or `<name>.parquet` into `DATA_DIR`, create `app/Domain/<Name>.roc` (ADTs, RLS rules in `Auth.roc`, `to_predicates`, optional `JoinSpec`, `col_config_json`, `chart_spec`, `kpi_spec`), add a variant to `ActiveView` in `app/main.roc`, and run `mise run dev`.

---

## 8. Verified Performance, Security & Concurrency Profile (Apple Silicon macOS)

| Workload | Measured Result |
| :--- | :--- |
| **Control Plane throughput** (64 workers, 3,840 POSTs → FFI → HMAC → SSE) | **`15,867 RPS`** (`p50=3.94 ms`, `p99=5.65 ms`, `0` errors) |
| **Same-session concurrent actions** (per-session mutex) | **`0/10` lost updates** |
| **Pre-upgrade invalid ticket flood & Origin CSRF guard** | **`300/300` HTTP `401`** before WS upgrade; **`403`** on cross-origin `POST`/WS; **`401`** on tampered `/export` |
| **AWS Cedar 4.15 PDP (RBAC + RLS + CLS)** | `X-Auth-Role`/JWT overrides `?role=`; partial-eval RLS + `Action::"ViewColumn"` CLS strips `external_account_number` (`EMEA Desk`) and `fee_bps`/`lit_market` (`IEX Trader`) across AG Grid, Flight gRPC, and CSV/Parquet `/export`; `403` on denied `LiveTape`/`Export`; live `.cedar` hot-reload verified with `0` page reloads |
| **Prometheus Observability (`/metrics/prometheus`)** | Standard Prometheus 0.0.4 text format (+ `Accept: text/plain` on `/metrics`) exposing session, cache, Cedar policy/reload, audit decision, and Flight gauges/counters |
| **10M-row CSV → Zstd Parquet conversion (`mise run convert-parquet`)** | **`319.08 MB` → `15.88 MB` (20.1× smaller)** in **`1.49 s`** |
| **10M-row CSV cold load** (16-way thundering herd, deduplicated single parse) | **`0.77 s`**, `501 MB` cached columnar RSS |
| **Concurrent zero-copy Arrow streaming** (16 × 250k = 4.0M rows in 16k chunks) | **`85.5M rows/s`** (`3.96 GB/s` wire+decode) |
| **Concurrent 10M-row filtered scans** (16 × 10M = 160M rows scanned) | **`2.87B rows scanned/s`** (`56 ms` wall) |
| **`250k` & `10M` parallel sorts (`mode=paged`) + `QueryCache`** | `trade_id DESC`: **`0.02–0.05 ms`**; `Symbol`: **`12–29 ms`**; `Price`: **`29–50 ms`** (`250k`) / **`90–177 ms`** (`10M`); cached slice hit: **`<1 ms`** |
| **10M-row React chart group-by (`mode=aggregate`)** | **`11 ms`** (all 10M rows), **`4 ms`** (`BUY + IEX` = 1.25M rows); **`0 ms`** (skipped via subscription diffing on pure unlimited sorts) |
| **Apache DataFusion 46 KPI / VWAP / Notional (`mode=summary`)** | Equities (`255` rows): **`2–7 ms`**; Trades `BUY + IEX` (`1.25M` rows): **`651 ms`** (`VWAP: $238.50`, `Notional: $76.02B`) |
| **Arrow Flight Pushdown RPC at 10M-row scale (`trades-10m.parquet`)** | `page_meta` (`0` wire rows): **`1.6–2 ms`**; `summary` (`1` wire row, 10M VWAP/Notional): **`9.2–10 ms`**; `aggregate` (`6` wire rows): **`24–25 ms`**; deep-scroll `page` (`500` wire rows at row 37,500): **`3.0–3.9 ms`** |
| **Arrow Flight Pushdown + DataFusion SQL Join (`2.5M` `IEX` rows: `trades-10m ⋈ venues-000`)** | `page_meta` (`0` wire rows): **`81 ms`**; `summary` (`1` wire row): **`77 ms`**; `aggregate` (`1` wire row): **`101–103 ms`**; `page` (`500` wire rows): **`27 ms`**; **`data-explorer` peak RSS: `13.9 MB` (`918 KB` heap)** |
| **JWT/OIDC AuthN + Cedar JSONL Audit Trail** | HS256/JWKS verification (`401` on missing/invalid JWT, `403` on `/set-role` escalation); Cedar partial-eval + JSONL audit flush in **`15–41 µs`** |
| **Arrow Flight Live CDC (`mode=paged&live=true` + `mode=aggregate&live=true` over `FLIGHT_ADDR`)** | Filtered `BUY \| IEX` live CDC ticks streamed over gRPC to both AG Grid & React 19 (`0` non-matching rows, **`16.7 MB` peak RSS**, `0` console errors, `0` leaked bytes) |
| **Cedar-Gated Read-Only DataFusion SQL Workbench (`Action::"SqlQuery"` + Per-User RLS & CLS Views)** | Verified in Embedded & Arrow Flight Pushdown modes: `IEX Trader` denied with zero minted tickets; `EMEA Desk` executes preset (`Venue VWAP Join` → `NYSE`/`BATS` only) & `SELECT * FROM accounts` (`EUR`/`GBP` only, `external_account_number` omitted via Cedar CLS view, `__raw_*` unreachable); `Admin` unscoped + CSV/Parquet `/export` (`200 OK`); destructive `DROP TABLE` rejected cleanly |
| **Graceful `SIGTERM` / `SIGINT` Shutdown** | Both `data-explorer` and `flight-server` drain cleanly on `SIGTERM` (exit `0`), explicitly releasing all remaining Roc `OwnedRocModel` sessions via `roc_drop_model` |
| **Pure-Rust `rustls` mTLS Arrow Flight gRPC (`grpcs://`)** | Full Playwright E2E verified over live mutual TLS (`FLIGHT_TLS_CERT`/`KEY`/`CLIENT_CA` ↔ `FLIGHT_TLS_CA_CERT`/`CLIENT_CERT`/`CLIENT_KEY`); client without certificate rejected cleanly (`HTTP 502`); `0` leaked bytes |
| **Live Cedar Audit Ring Buffer (`GET /audit/recent` & `audit_events` SQL Table)** | Cedar `Action::"ViewAudit"` returns `200 OK` JSON & live SQL `Cedar Audit Log` rows for `Admin`, and `403 Forbidden` / table hidden for `EMEA Desk` |
| **HTTP Hardening, Rate Limiting & Pure-Roc Dark Theme** | Strict air-gapped CSP (`0` console errors in Playwright), `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, `X-Request-Id`, `RATE_LIMIT_RPS` `429` + `roc_arrow_rate_limited_total`, `QUERY_TIMEOUT_SECS`, and zero-JS CSS `light-dark()` + `:has()` theme toggle |
| **Arrow Flight Auto-Reconnect, `/readyz` & Cedar-Scoped `/api/schema`** | Verified live: `data-explorer` starts before `flight-server` (`/readyz=503`), connects automatically (`/readyz=200`), survives `flight-server` crash & restart (`/readyz=503` → `200`) with zero host restart; `information_schema` & `/api/schema` omit CLS columns for `EMEA Desk` and return `403` for `IEX Trader` |
| **Stateless REST SQL (`POST /api/query`), Cedar Tooling (`/policies`, `/check`, `/validate`, `/reload`), Gzip, Arrow IPC & K8s Hardening** | Verified in Embedded & Flight modes: `Accept-Encoding: gzip` verified on `/openapi.json`, `EMEA Desk` receives RLS+CLS-enforced JSON rows, `NDJSON` returns 4 venue lines, `format=arrow` returns valid `application/vnd.apache.arrow.stream` IPC (`0xFFFFFFFF` continuation), `DROP TABLE` returns `400`, `IEX Trader` receives `403`, Admin `/api/cedar/{policies,check,validate,reload}` verified (`200`/`400`/`403`), native Invoker Commands `API & Ops` `[popover]` verified, Prometheus exports `roc_arrow_query_duration_ms` histogram, `deploy/k8s/` ships `NetworkPolicy` + `PodDisruptionBudget`; `cargo clippy -- -D warnings` clean across both crates |
| **`v2.0.0–v2.2.0` Full 3-Island SQL Workbench + Dynamic SQL Discovery + Flight `GetSchema`/`GetFlightInfo` + Query Headers** | All 5 tabs run synchronized `<arrow-kpi>` + `<arrow-chart>` + `<arrow-grid>` (with `__auto__` SQL column detection, `EXPLAIN` & `theme` URL deep-link sync); dropping any `.parquet`/`.csv` into `DATA_DIR` registers dynamically across Embedded & Arrow Flight (`flight-server`, incl. standard `ListFlights`/`GetSchema`/`GetFlightInfo`); `POST /api/query` & `/export` attach `X-Query-Elapsed-Ms`, `X-Row-Count`, and `X-Authz-Role` headers; 10M-row Flight Pushdown `mise run bench`: **`11,046 RPS`** (`p50=2.72 ms`), 10M `mode=paged` **`9.9 ms`**, deep-scroll `page` **`6.2 ms`**, 10M `mode=summary` **`11.7 ms`**, 10M `mode=aggregate` **`20.8 ms`**, 10M REST `POST /api/query` **`164.8 ms`** JSON / **`160.6 ms`** Arrow IPC |
| **Automated Playwright E2E (`tests/e2e/smoke.spec.mjs`)** | **PASSED** locally against both Embedded DataFusion + live Cedar hot-reload AND Arrow Flight Pushdown + live Cedar hot-reload (`0` console errors, `0` CDN requests) |
| **Memory correctness (`macOS leaks`)** | **`0 leaks for 0 total leaked bytes`** across opaque `Box(Model)` evictions (`roc_drop_model`), binary `Wire` FFI, Arrow Flight gRPC joins, DataFusion 10M-row VWAP, Live CDC, and CSV/Parquet exports |
