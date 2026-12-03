# roc-axum-arrow — Generic Data Explorer

Schema-agnostic web application platform combining:

- **Roc 0.1.0** (`app/`, `platform/`) — Pure TEA (Model-View-Update) + Domain-Driven Design. All business logic, domain ADTs (`Equity`, `Account`), opaque IDs (`FlightTicket`, `RowId`), declarative `Query` predicates/sorts, column display hints, and HTML views live purely in Roc. Adding a new CSV dataset requires **zero Rust changes or Cargo rebuilds**.
- **Generic Rust / Axum 0.8 + Datastar 1.0.4 Host** (`host/`) — Compiled once into `libhost.a`. Includes:
  - `host/src/catalog.rs`: Schema-agnostic CSV → Apache Arrow `DataCatalog` (`arrow-csv` schema inference + `arrow-select::take` slicing + generic predicate/sort IR execution for any `.csv` in `DATA_DIR`).
  - `host/src/flight_ws.rs`: Pre-upgrade HMAC-SHA256 ticket verification (`401 Unauthorized` on failure) and schema-once Arrow IPC binary WebSocket streaming (`0x00` Schema, `0x01` Add, `0x02` Upsert, `0x03` Remove). Set `FLIGHT_ADDR` to bridge to an external Arrow Flight gRPC server instead.
  - `host/src/ffi.rs`: Roc `0.1.0` C-ABI runtime symbols (`roc_alloc`/`roc_dealloc`/`roc_realloc`/`roc_dbg`/`roc_expect_failed`/`roc_crashed`) + `RocList` bridge to `roc_step`.
- **Light-DOM `<arrow-grid>` Web Component** (`static/arrow-grid.js`) — Minimal zero-bundler custom element inferring defaults directly from the Arrow IPC schema, applying optional declarative `col-config` overrides from Roc, and preserving `data-ignore-morph` on the inner AG Grid v33 mount `<div>`.
- **Mise (`mise.toml`)** — Bootstraps `roc 0.1.0` and `rust stable`, with `sources`/`outputs` caching on `host-build` so day-to-day Roc edits skip Cargo completely (~1.4s link).

## Included Datasets (Pure Roc Views on One Prebuilt Host)

- **Equities (`equity-000.csv`, 255 rows)** — [app/Domain/Equity.roc](app/Domain/Equity.roc)
- **Accounts (`account-000.csv`, 14 rows)** — [app/Domain/Account.roc](app/Domain/Account.roc)

## Quick Start with `mise`

1. **Install toolchains (`roc 0.1.0` + `rust stable`):**
   ```bash
   mise trust
   mise install
   ```
2. **Compile the generic host once & run:**
   ```bash
   mise run run
   ```
   Open `http://127.0.0.1:3000`.
3. **Fast Roc-only inner loop (zero Cargo invocation):**
   ```bash
   mise run roc-test   # ~25ms
   mise run dev        # ~1.4s Roc-only link & run against prebuilt libhost.a
   ```
   `mise run build` and `mise run run` also automatically skip `host-build` whenever `host/` has not changed.

## Adding Another CSV Dataset (Roc-Only)

1. Drop `<dataset>.csv` into `DATA_DIR` (defaults to repo root).
2. Add a pure Roc domain module under `app/Domain/` that maps your domain ADTs into `pf.Query.Predicate` / `pf.Query.SortSpec` values and column formatting hints (`col-config`).
3. Wire it into `ActiveView` in `app/main.roc` and run `mise run dev` — no Rust edits or Cargo rebuilds required.

## Available `mise` Tasks

| Task | Description |
| :--- | :--- |
| `mise run check` | Type-check Roc (`platform/`, `app/`) and Rust (`host/`) |
| `mise run test` | Run all Roc (`roc test`) and Rust (`cargo test`) unit tests |
| `mise run host-build` | Build generic `libhost.a` (skipped automatically when `host/` is unchanged) |
| `mise run roc-build` | Link `./data-explorer` against prebuilt `libhost.a` (zero Cargo) |
| `mise run dev` | Fast Roc-only `roc run app/main.roc` against prebuilt `libhost.a` |
| `mise run build` | Ensure `libhost.a` is up-to-date, then link `./data-explorer` |
| `mise run run` | Ensure `libhost.a` is up-to-date, then launch the server |
