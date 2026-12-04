//! Authenticated binary Arrow IPC WebSocket bridge (`/ws/flight`) supporting
//! all four pushdown modes (`paged`, `aggregate`, `summary`, `stream`),
//! live CDC streaming, Cedar RBAC/RLS/CLS, and compile-time protocol safety:
//!
//! - [`FlightUpgrade<S>`] typestate enforces `Origin` -> `HMAC Ticket` ->
//!   `Cedar RBAC+RLS` verification *before* `ws.on_upgrade(...)` is callable.
//! - [`ArrowWsSession<S>`] typestate enforces `0x00 Schema` + [`ClsProjection`]
//!   before any data/page/control frame can be written to the socket.

use crate::{
    AppState,
    authz::{AuthzAction, CedarAuthorizer, ClsProjection, SqlTableScope},
    catalog::{DataCatalog, PagedQuery},
    datafusion_engine::{
        DataFusionEngine, SQL_WORKBENCH_DATASET, extract_sql_from_filter, filter_has_join,
    },
    live_feed::LiveFeed,
    tickets::{AuthorizedTicket, FlightRpc, TicketSigner, VerifiedTicket},
};
use arrow_array::{Array, RecordBatch};
use arrow_flight::{FlightClient, Ticket};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Schema};
use axum::{
    extract::{
        Query, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use futures_util::{SinkExt, StreamExt, TryStreamExt};
use query_core::{CdcOp, ColumnSelector, GroupRow, cap_top_groups};
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, sync::Arc, time::Instant};
use tonic::transport::Channel;

const MAX_PAGE_ROWS: usize = 16_384;

#[derive(Deserialize)]
pub struct TicketQuery {
    pub ticket: String,
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub group_by: Option<String>,
    #[serde(default)]
    pub value_col: Option<String>,
    #[serde(default)]
    pub price_col: Option<String>,
    #[serde(default)]
    pub live: Option<bool>,
}

/// Parsed WebSocket streaming mode ADT (replaces `Option<String>` + 4 loose options).
#[derive(Debug, Clone)]
pub enum WsQueryMode {
    Paged {
        live: bool,
    },
    Aggregate {
        group_by: String,
        value_col: Option<String>,
        live: bool,
    },
    Summary {
        price_col: Option<String>,
        value_col: Option<String>,
    },
    Stream,
}

impl WsQueryMode {
    pub fn from_query(q: &TicketQuery) -> Self {
        let live = q.live.unwrap_or(false);
        match q.mode.as_deref() {
            Some("paged") => Self::Paged { live },
            Some("aggregate") => Self::Aggregate {
                group_by: q.group_by.clone().unwrap_or_default(),
                value_col: q.value_col.clone(),
                live,
            },
            Some("summary") => Self::Summary {
                price_col: q.price_col.clone(),
                value_col: q.value_col.clone(),
            },
            _ => Self::Stream,
        }
    }

    pub const fn is_live(&self) -> bool {
        matches!(self, Self::Paged { live: true } | Self::Aggregate { live: true, .. })
    }
}

#[derive(Deserialize)]
struct RawPageRequest {
    #[serde(rename = "reqId")]
    req_id: u32,
    start: usize,
    end: usize,
}

/// Validated bounded viewport page request (consistent clamping across Flight & Catalog).
#[derive(Debug, Copy, Clone)]
struct PageRequest {
    req_id: u32,
    start: usize,
    len: usize,
}

impl From<RawPageRequest> for PageRequest {
    fn from(raw: RawPageRequest) -> Self {
        let len = raw.end.saturating_sub(raw.start).min(MAX_PAGE_ROWS);
        Self {
            req_id: raw.req_id,
            start: raw.start,
            len,
        }
    }
}

impl PageRequest {
    fn parse_json(txt: &str) -> Option<Self> {
        serde_json::from_str::<RawPageRequest>(txt).ok().map(Self::from)
    }

    const fn end(self) -> usize {
        self.start.saturating_add(self.len)
    }
}

/// Explicit socket loop continuation ADT replacing `anyhow::Result<bool>`.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum SocketControl {
    Continue,
    Close,
}

/// Typed binary Arrow IPC batch operation (excluding `Schema` & `Page` which have dedicated types).
#[repr(u8)]
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum BatchOp {
    Add = 0x01,
    Upsert = 0x02,
    Remove = 0x03,
}

impl From<CdcOp> for BatchOp {
    fn from(op: CdcOp) -> Self {
        match op {
            CdcOp::Upsert => Self::Upsert,
            CdcOp::Remove => Self::Remove,
        }
    }
}

/// Binary WebSocket wire frame ADT making unframed `Page` responses (missing `req_id`) impossible.
enum WsFrame<'a> {
    Schema(&'a [u8]),
    Batch { op: BatchOp, payload: &'a [u8] },
    Page { req_id: u32, payload: &'a [u8] },
}

impl WsFrame<'_> {
    fn encode(&self) -> Vec<u8> {
        match *self {
            Self::Schema(payload) => {
                let mut out = Vec::with_capacity(1 + payload.len());
                out.push(0x00);
                out.extend_from_slice(payload);
                out
            }
            Self::Batch { op, payload } => {
                let mut out = Vec::with_capacity(1 + payload.len());
                out.push(op as u8);
                out.extend_from_slice(payload);
                out
            }
            Self::Page { req_id, payload } => {
                let mut out = Vec::with_capacity(5 + payload.len());
                out.push(0x04);
                out.extend_from_slice(&req_id.to_le_bytes());
                out.extend_from_slice(payload);
                out
            }
        }
    }
}

/// Typed JSON WebSocket control message (fixes `"ticks"` vs `"liveTicks"` drift).
#[derive(Serialize)]
#[serde(tag = "type", rename_all = "camelCase")]
enum WsControlEvent<'a> {
    #[serde(rename_all = "camelCase")]
    Ready {
        #[serde(skip_serializing_if = "Option::is_none")]
        total_rows: Option<usize>,
        query_ms: f64,
        #[serde(skip_serializing_if = "Option::is_none")]
        live: Option<bool>,
        #[serde(skip_serializing_if = "Option::is_none")]
        engine: Option<&'a str>,
    },
    #[serde(rename_all = "camelCase")]
    Tick { total_rows: usize, live_ticks: u64 },
    Error { message: String },
}

fn elapsed_ms(since: Instant) -> f64 {
    (since.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0
}

// ---------------------------------------------------------------------------
// Pre-Upgrade Security Typestate (`AGENTS.md` Constraint #3)
// ---------------------------------------------------------------------------

struct RawUpgrade {
    headers: HeaderMap,
    query: TicketQuery,
    request_id: Option<String>,
}

struct OriginChecked {
    query: TicketQuery,
    request_id: Option<String>,
}

struct TicketChecked {
    ticket: VerifiedTicket,
    mode: WsQueryMode,
    request_id: Option<String>,
}

struct AuthorizedUpgrade {
    ticket: AuthorizedTicket,
    mode: WsQueryMode,
    request_id: Option<String>,
}

/// Compile-time security state machine guaranteeing that `Origin`, HMAC ticket
/// signature/expiry, and live Cedar RBAC+RLS authorization ALL succeed *before*
/// `ws.on_upgrade(...)` is reachable.
struct FlightUpgrade<S> {
    ws: WebSocketUpgrade,
    state: S,
}

impl FlightUpgrade<RawUpgrade> {
    fn new(
        ws: WebSocketUpgrade,
        headers: HeaderMap,
        query: TicketQuery,
        request_id: Option<String>,
    ) -> Self {
        Self {
            ws,
            state: RawUpgrade {
                headers,
                query,
                request_id,
            },
        }
    }

    fn check_origin(
        self,
        allowed: &crate::AllowedOrigins,
    ) -> Result<FlightUpgrade<OriginChecked>, StatusCode> {
        if !allowed.is_allowed(&self.state.headers) {
            return Err(StatusCode::FORBIDDEN);
        }
        Ok(FlightUpgrade {
            ws: self.ws,
            state: OriginChecked {
                query: self.state.query,
                request_id: self.state.request_id,
            },
        })
    }
}

impl FlightUpgrade<OriginChecked> {
    fn verify_ticket(
        self,
        signer: &TicketSigner,
    ) -> Result<FlightUpgrade<TicketChecked>, StatusCode> {
        let ticket = signer
            .verify(&self.state.query.ticket)
            .map_err(|_| StatusCode::UNAUTHORIZED)?;
        let mode = WsQueryMode::from_query(&self.state.query);
        Ok(FlightUpgrade {
            ws: self.ws,
            state: TicketChecked {
                ticket,
                mode,
                request_id: self.state.request_id,
            },
        })
    }
}

impl FlightUpgrade<TicketChecked> {
    fn authorize_cedar(
        self,
        authz: &CedarAuthorizer,
    ) -> Result<FlightUpgrade<AuthorizedUpgrade>, StatusCode> {
        let claims = self.state.ticket.claims();
        let action = if claims.dataset == SQL_WORKBENCH_DATASET {
            AuthzAction::SqlQuery
        } else if self.state.mode.is_live() {
            AuthzAction::LiveTape
        } else {
            AuthzAction::Query
        };
        let authorized = self
            .state
            .ticket
            .authorize(authz, action)
            .map_err(|_| StatusCode::FORBIDDEN)?;
        Ok(FlightUpgrade {
            ws: self.ws,
            state: AuthorizedUpgrade {
                ticket: authorized,
                mode: self.state.mode,
                request_id: self.state.request_id,
            },
        })
    }
}

impl FlightUpgrade<AuthorizedUpgrade> {
    /// The ONLY typestate on which `ws.on_upgrade(...)` can be invoked.
    fn upgrade(self, app: AppState) -> impl IntoResponse {
        let ticket = self.state.ticket;
        let mode = self.state.mode;
        let claims = ticket.claims();
        let flt_lower = claims.filter.to_ascii_lowercase();
        let uses_host_virtual_table = claims.dataset == SQL_WORKBENCH_DATASET
            && (flt_lower.contains("audit_events") || flt_lower.contains("information_schema"));
        let flight_channel = if uses_host_virtual_table {
            None
        } else {
            app.flight_transport.channel()
        };
        let http_metrics = app.security.http_metrics.clone();
        let req_id = self
            .state
            .request_id
            .clone();
        let ws_span = tracing::info_span!(
            "ws_flight",
            request_id = req_id.as_deref().unwrap_or(""),
            dataset = %claims.dataset,
            role = %claims.role,
        );

        self.ws.on_upgrade(move |socket| {
            use tracing::Instrument as _;
            async move {
                let _ws_guard = http_metrics.track_ws();
                let res = match flight_channel {
                    Some(ch) => {
                        bridge_flight_to_ws(socket, ch, ticket, mode, &app, req_id.as_deref()).await
                    }
                    None => serve_local_ws(socket, ticket, mode, &app).await,
                };
                if let Err(err) = res {
                    tracing::warn!(error = %format!("{err:#}"), "flight->ws bridge ended");
                }
            }
            .instrument(ws_span)
        })
    }
}

/// WebSocket upgrade endpoint for `/ws/flight?ticket=...&mode=paged|aggregate|summary|stream&live=true|false`.
pub async fn ws_flight_handler(
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    request_id: Option<axum::Extension<crate::security::RequestId>>,
    Query(q): Query<TicketQuery>,
    State(app): State<AppState>,
) -> Result<impl IntoResponse, StatusCode> {
    let req_id_str = request_id.map(|axum::Extension(r)| r.as_str().to_owned());
    Ok(FlightUpgrade::new(ws, headers, q, req_id_str)
        .check_origin(&app.allowed_origins)?
        .verify_ticket(&app.signer)?
        .authorize_cedar(&app.authz)?
        .upgrade(app))
}

// ---------------------------------------------------------------------------
// Binary Arrow IPC WebSocket Session Typestate (AwaitingSchema -> SchemaSent)
// ---------------------------------------------------------------------------

struct AwaitingSchema;

struct SchemaSent {
    writer: StreamWriter<Vec<u8>>,
    cls: ClsProjection,
}

/// Enforces the binary Arrow IPC framing invariant: `0x00 Schema` (projected
/// through [`ClsProjection`]) MUST be transmitted before any data, page, or
/// `ready` control message.
struct ArrowWsSession<S> {
    ws: WebSocket,
    state: S,
}

impl ArrowWsSession<AwaitingSchema> {
    fn new(ws: WebSocket) -> Self {
        Self {
            ws,
            state: AwaitingSchema,
        }
    }

    async fn send_control_only(mut self, ev: &WsControlEvent<'_>) -> anyhow::Result<()> {
        let json = serde_json::to_string(ev)?;
        let _ = self.ws.send(Message::Text(json.into())).await;
        Ok(())
    }

    /// Sends `[0x00 | Arrow IPC Schema]` and transitions into [`ArrowWsSession<SchemaSent>`].
    /// Returns `Ok(None)` if the client disconnected during schema write.
    async fn send_schema(
        mut self,
        cls: ClsProjection,
    ) -> anyhow::Result<Option<ArrowWsSession<SchemaSent>>> {
        let mut writer = StreamWriter::try_new(Vec::new(), cls.schema())?;
        let schema_bytes = std::mem::take(writer.get_mut());
        if self
            .ws
            .send(Message::Binary(WsFrame::Schema(&schema_bytes).encode().into()))
            .await
            .is_err()
        {
            return Ok(None);
        }
        Ok(Some(ArrowWsSession {
            ws: self.ws,
            state: SchemaSent { writer, cls },
        }))
    }
}

impl ArrowWsSession<SchemaSent> {
    fn schema(&self) -> &Arc<Schema> {
        self.state.cls.schema()
    }

    async fn send_batch(&mut self, op: BatchOp, batch: &RecordBatch) -> anyhow::Result<SocketControl> {
        let proj = self.state.cls.project_batch(batch)?;
        self.state.writer.write(&proj)?;
        let bytes = std::mem::take(self.state.writer.get_mut());
        let frame = WsFrame::Batch {
            op,
            payload: &bytes,
        }
        .encode();
        Ok(if self.ws.send(Message::Binary(frame.into())).await.is_ok() {
            SocketControl::Continue
        } else {
            SocketControl::Close
        })
    }

    async fn send_page(
        &mut self,
        req_id: u32,
        batch: Option<&RecordBatch>,
    ) -> anyhow::Result<SocketControl> {
        let frame = match batch {
            Some(b) => {
                let proj = self.state.cls.project_batch(b)?;
                self.state.writer.write(&proj)?;
                let bytes = std::mem::take(self.state.writer.get_mut());
                WsFrame::Page {
                    req_id,
                    payload: &bytes,
                }
                .encode()
            }
            None => WsFrame::Page {
                req_id,
                payload: &[],
            }
            .encode(),
        };
        Ok(if self.ws.send(Message::Binary(frame.into())).await.is_ok() {
            SocketControl::Continue
        } else {
            SocketControl::Close
        })
    }

    async fn send_control(&mut self, ev: &WsControlEvent<'_>) -> anyhow::Result<SocketControl> {
        let json = serde_json::to_string(ev)?;
        Ok(if self.ws.send(Message::Text(json.into())).await.is_ok() {
            SocketControl::Continue
        } else {
            SocketControl::Close
        })
    }

    async fn recv(&mut self) -> Option<Result<Message, axum::Error>> {
        self.ws.recv().await
    }

    async fn drain_until_close(mut self) {
        while let Some(Ok(msg)) = self.ws.recv().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Shared Pure Helpers (Functional Core)
// ---------------------------------------------------------------------------

/// Strips the synthetic trailing `__cdc_op` column from an Arrow Flight `live_cdc` batch.
fn split_flight_cdc_batch(
    batch: &RecordBatch,
    target_schema: &Arc<Schema>,
) -> anyhow::Result<Option<(CdcOp, RecordBatch)>> {
    if batch.num_rows() == 0 || batch.num_columns() < target_schema.fields().len() + 1 {
        return Ok(None);
    }
    let op_str = batch
        .column(batch.num_columns() - 1)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .and_then(|a| (!a.is_null(0)).then(|| a.value(0)))
        .unwrap_or("upsert");
    let cdc_op = CdcOp::parse_wire(op_str);
    let data_cols = batch.columns()[..target_schema.fields().len()].to_vec();
    let aligned = RecordBatch::try_new(target_schema.clone(), data_cols)?;
    Ok(Some((cdc_op, aligned)))
}

fn read_agg_key(col: &dyn Array, row: usize) -> String {
    if col.is_null(row) {
        return "(null)".to_owned();
    }
    match col.data_type() {
        DataType::Utf8 => col
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .map_or_else(|| "(other)".to_owned(), |a| a.value(row).to_owned()),
        DataType::Int64 => col
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .map_or_else(|| "(other)".to_owned(), |a| a.value(row).to_string()),
        DataType::Boolean => col
            .as_any()
            .downcast_ref::<arrow_array::BooleanArray>()
            .map_or_else(|| "(other)".to_owned(), |a| a.value(row).to_string()),
        _ => "(other)".to_owned(),
    }
}

fn read_agg_num(col: &dyn Array, row: usize) -> f64 {
    if col.is_null(row) {
        return 0.0;
    }
    let val = match col.data_type() {
        DataType::Float64 => col
            .as_any()
            .downcast_ref::<arrow_array::Float64Array>()
            .map_or(0.0, |a| a.value(row)),
        DataType::Int64 => col
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .map_or(0.0, |a| a.value(row) as f64),
        DataType::Float32 => col
            .as_any()
            .downcast_ref::<arrow_array::Float32Array>()
            .map_or(0.0, |a| a.value(row) as f64),
        DataType::Int32 => col
            .as_any()
            .downcast_ref::<arrow_array::Int32Array>()
            .map_or(0.0, |a| a.value(row) as f64),
        _ => 0.0,
    };
    if val.is_finite() { val } else { 0.0 }
}

/// Pure functional core for incremental live CDC chart aggregation over Arrow Flight.
struct LiveAggBuckets {
    buckets: HashMap<String, (i64, f64)>,
    total_rows: usize,
}

impl LiveAggBuckets {
    fn from_initial_batch(init_batch: Option<&RecordBatch>, total_rows: usize) -> Self {
        let buckets = init_batch
            .and_then(|b| {
                let g = b.column(0).as_any().downcast_ref::<arrow_array::StringArray>()?;
                let c = b.column(1).as_any().downcast_ref::<arrow_array::Int64Array>()?;
                let t = b.column(2).as_any().downcast_ref::<arrow_array::Float64Array>()?;
                Some(
                    (0..b.num_rows())
                        .map(|r| (g.value(r).to_owned(), (c.value(r), t.value(r))))
                        .collect(),
                )
            })
            .unwrap_or_default();
        Self {
            buckets,
            total_rows,
        }
    }

    fn apply_cdc_batch(
        &mut self,
        cdc_batch: &RecordBatch,
        group_by: &str,
        value_col: Option<&str>,
    ) -> bool {
        if cdc_batch.num_rows() == 0 {
            return false;
        }
        let op_str = cdc_batch
            .column(cdc_batch.num_columns() - 1)
            .as_any()
            .downcast_ref::<arrow_array::StringArray>()
            .and_then(|a| (!a.is_null(0)).then(|| a.value(0)))
            .unwrap_or("upsert");
        let op = CdcOp::parse_wire(op_str);
        let sign = op.sign();

        let cdc_schema = cdc_batch.schema();
        let Ok(g_idx) = cdc_schema.index_of(group_by) else {
            return false;
        };
        let v_idx = value_col
            .filter(|s| !s.is_empty())
            .and_then(|v| cdc_schema.index_of(v).ok());
        let g_arr = cdc_batch.column(g_idx);
        let v_arr = v_idx.map(|i| cdc_batch.column(i));

        for r in 0..cdc_batch.num_rows() {
            let k = read_agg_key(g_arr.as_ref(), r);
            let dv = v_arr.map_or(1.0, |a| read_agg_num(a.as_ref(), r));
            let entry = self.buckets.entry(k).or_insert((0, 0.0));
            entry.0 = (entry.0 + sign).max(0);
            entry.1 = (entry.1 + (sign as f64) * dv).max(0.0);
        }
        match op {
            CdcOp::Upsert => self.total_rows = self.total_rows.saturating_add(cdc_batch.num_rows()),
            CdcOp::Remove => self.total_rows = self.total_rows.saturating_sub(cdc_batch.num_rows()),
        }
        true
    }

    fn to_record_batch(&self, agg_schema: &Arc<Schema>) -> anyhow::Result<Option<RecordBatch>> {
        let raw: Vec<GroupRow> = self
            .buckets
            .iter()
            .filter(|(_, (c, _))| *c > 0)
            .map(|(group, &(count, total))| GroupRow {
                group: group.clone(),
                count,
                total,
            })
            .collect();
        if raw.is_empty() {
            return Ok(None);
        }
        let entries = cap_top_groups(raw, 20);
        let groups =
            arrow_array::StringArray::from_iter_values(entries.iter().map(|e| e.group.as_str()));
        let counts = arrow_array::Int64Array::from_iter_values(entries.iter().map(|e| e.count));
        let totals = arrow_array::Float64Array::from_iter_values(entries.iter().map(|e| e.total));
        Ok(Some(RecordBatch::try_new(
            agg_schema.clone(),
            vec![Arc::new(groups), Arc::new(counts), Arc::new(totals)],
        )?))
    }
}

/// Builds an Arrow Flight client stamped with the active W3C `traceparent` and optional `x-request-id`.
pub(crate) fn traced_flight_client(channel: Channel, request_id: Option<&str>) -> FlightClient {
    let mut client = FlightClient::new(channel);
    query_core::telemetry::inject_grpc_trace_context(client.metadata_mut(), request_id);
    client
}

/// Forwards a validated `.csv`/`.parquet` dataset payload to a remote `flight-server`
/// over the existing TLS/mTLS gRPC channel via Arrow Flight `DoAction("upload_dataset")`.
pub(crate) async fn upload_dataset_via_flight(
    channel: Channel,
    dataset_name: &str,
    payload: &[u8],
    request_id: Option<&str>,
) -> anyhow::Result<()> {
    let source = query_core::DatasetSource::parse(dataset_name)?;
    let body = query_core::encode_upload_action_body(&source, payload);
    let inner = arrow_flight::flight_service_client::FlightServiceClient::new(channel)
        .max_encoding_message_size(query_core::MAX_UPLOAD_BYTES + 1024 * 1024);
    let mut client = FlightClient::new_from_inner(inner);
    query_core::telemetry::inject_grpc_trace_context(client.metadata_mut(), request_id);
    let mut stream = client
        .do_action(arrow_flight::Action {
            r#type: query_core::ACTION_UPLOAD_DATASET.to_owned(),
            body: body.into(),
        })
        .await?;
    while stream.try_next().await?.is_some() {}
    Ok(())
}

/// Drains an Arrow Flight `do_get` stream into `(schema, non_empty_batches)`.
pub(crate) async fn collect_flight_batches(
    client: &mut FlightClient,
    ticket_bytes: Vec<u8>,
) -> anyhow::Result<(Option<Arc<Schema>>, Vec<RecordBatch>)> {
    let mut stream = client.do_get(Ticket::new(ticket_bytes)).await?;
    let mut schema_opt: Option<Arc<Schema>> = None;
    let mut batches: Vec<RecordBatch> = Vec::new();
    while let Some(batch) = stream.try_next().await? {
        if schema_opt.is_none() {
            schema_opt = Some(batch.schema());
        }
        if batch.num_rows() > 0 {
            batches.push(batch);
        }
    }
    if schema_opt.is_none() {
        schema_opt = stream.schema().cloned();
    }
    Ok((schema_opt, batches))
}

fn build_sql_scopes_if_needed(
    ticket: &AuthorizedTicket,
    catalog: &DataCatalog,
    authz: &CedarAuthorizer,
) -> Option<HashMap<String, SqlTableScope>> {
    let claims = ticket.claims();
    (claims.dataset == SQL_WORKBENCH_DATASET).then(|| {
        let tables = catalog.sql_logical_tables();
        authz.sql_table_scopes_for_tables(ticket.effective_principal(), &claims.role, &tables)
    })
}

struct SqlExecContext {
    scopes: HashMap<String, SqlTableScope>,
    audit_table: Option<(Arc<Schema>, RecordBatch)>,
}

fn build_sql_exec_context(
    ticket: &AuthorizedTicket,
    catalog: &DataCatalog,
    authz: &CedarAuthorizer,
) -> SqlExecContext {
    let claims = ticket.claims();
    let eff = ticket.effective_principal();
    let tables = catalog.sql_logical_tables();
    let scopes = authz.sql_table_scopes_for_tables(eff, &claims.role, &tables);
    let audit_table = authz
        .can_view_audit(eff, &claims.role)
        .then(|| authz.audit_record_batch().ok())
        .flatten();
    SqlExecContext {
        scopes,
        audit_table,
    }
}

// ---------------------------------------------------------------------------
// Remote Arrow Flight Pushdown Bridge (Split Cleanly by WsQueryMode)
// ---------------------------------------------------------------------------

async fn bridge_flight_to_ws(
    ws: WebSocket,
    channel: Channel,
    ticket: AuthorizedTicket,
    mode: WsQueryMode,
    app: &AppState,
    request_id: Option<&str>,
) -> anyhow::Result<()> {
    let sql_scopes = build_sql_scopes_if_needed(&ticket, &app.catalog, &app.authz);
    match mode {
        WsQueryMode::Paged { live } => {
            bridge_flight_paged(ws, channel, ticket, sql_scopes, &app.authz, live, request_id).await
        }
        WsQueryMode::Aggregate {
            group_by,
            value_col,
            live,
        } => {
            bridge_flight_aggregate(
                ws,
                channel,
                ticket,
                sql_scopes,
                &app.df_engine,
                group_by,
                value_col,
                live,
                request_id,
            )
            .await
        }
        WsQueryMode::Summary {
            price_col,
            value_col,
        } => {
            bridge_flight_summary(
                ws,
                channel,
                ticket,
                sql_scopes,
                &app.df_engine,
                price_col,
                value_col,
                request_id,
            )
            .await
        }
        WsQueryMode::Stream => {
            bridge_flight_stream(ws, channel, ticket, sql_scopes, &app.authz, request_id).await
        }
    }
}

async fn bridge_flight_paged(
    ws: WebSocket,
    channel: Channel,
    ticket: AuthorizedTicket,
    sql_scopes: Option<HashMap<String, SqlTableScope>>,
    authz: &CedarAuthorizer,
    live: bool,
    request_id: Option<&str>,
) -> anyhow::Result<()> {
    let t0 = Instant::now();
    let mut client = traced_flight_client(channel.clone(), request_id);
    let session = ArrowWsSession::new(ws);
    let claims = ticket.claims();

    let meta_bytes =
        ticket.encode_for_flight(Some(FlightRpc::PageMeta), Vec::new(), sql_scopes.clone())?;
    let (schema_opt, batches) = match collect_flight_batches(&mut client, meta_bytes).await {
        Ok(res) => res,
        Err(status) if claims.dataset == SQL_WORKBENCH_DATASET => {
            return session
                .send_control_only(&WsControlEvent::Error {
                    message: status.to_string(),
                })
                .await;
        }
        Err(status) => return Err(status),
    };

    let query_ms = elapsed_ms(t0);
    let Some(raw_schema) = schema_opt else {
        return session
            .send_control_only(&WsControlEvent::Ready {
                total_rows: Some(0),
                query_ms,
                live: Some(false),
                engine: None,
            })
            .await;
    };

    let is_pushdown = raw_schema
        .metadata()
        .get("flight_pushdown")
        .map(String::as_str)
        == Some("page_meta");

    let col_names: Vec<&str> = raw_schema.fields().iter().map(|f| f.name().as_str()).collect();
    let denied_cols = authz.denied_columns(
        ticket.effective_principal(),
        &claims.role,
        &claims.dataset,
        &col_names,
    );
    let cls = authz.project_schema_cls(
        &raw_schema,
        ticket.effective_principal(),
        &claims.role,
        &claims.dataset,
    )?;

    if is_pushdown {
        let total_rows: usize = raw_schema
            .metadata()
            .get("total_rows")
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);

        // Server-side CLS strips denied_cols before gRPC transfer, so projected schema is already clean.
        let wire_cls = ClsProjection::Unrestricted(cls.schema().clone());
        let Some(mut sess) = session.send_schema(wire_cls).await? else {
            return Ok(());
        };

        let mut live_stream = if live {
            let cdc_bytes = ticket.encode_for_flight(
                Some(FlightRpc::LiveCdc),
                denied_cols.clone(),
                sql_scopes.clone(),
            )?;
            let mut live_client = traced_flight_client(channel.clone(), request_id);
            live_client.do_get(Ticket::new(cdc_bytes)).await.ok()
        } else {
            None
        };
        let live_active = live_stream.is_some();

        if sess
            .send_control(&WsControlEvent::Ready {
                total_rows: Some(total_rows),
                query_ms,
                live: Some(live_active),
                engine: None,
            })
            .await?
            == SocketControl::Close
        {
            return Ok(());
        }

        loop {
            if let Some(lstream) = live_stream.as_mut() {
                tokio::select! {
                    ws_msg = sess.recv() => {
                        let Some(Ok(msg)) = ws_msg else { break; };
                        if handle_flight_pushdown_page_msg(
                            &mut sess, &mut client, &ticket, &denied_cols, &sql_scopes, total_rows, msg
                        ).await? == SocketControl::Close {
                            break;
                        }
                    }
                    cdc_res = lstream.try_next() => {
                        match cdc_res {
                            Ok(Some(cdc_batch)) => {
                                if let Some((cdc_op, aligned)) = split_flight_cdc_batch(&cdc_batch, sess.schema())?
                                    && sess.send_batch(cdc_op.into(), &aligned).await? == SocketControl::Close
                                {
                                    break;
                                }
                            }
                            Ok(None) | Err(_) => {
                                live_stream = None;
                            }
                        }
                    }
                }
            } else {
                let Some(Ok(msg)) = sess.recv().await else {
                    break;
                };
                if handle_flight_pushdown_page_msg(
                    &mut sess,
                    &mut client,
                    &ticket,
                    &denied_cols,
                    &sql_scopes,
                    total_rows,
                    msg,
                )
                .await?
                    == SocketControl::Close
                {
                    break;
                }
            }
        }
        return Ok(());
    }

    // Generic third-party Flight server fallback: enforce CLS locally.
    let proj_batches: Vec<RecordBatch> = batches
        .iter()
        .map(|b| cls.project_batch(b))
        .collect::<Result<_, _>>()?;
    let proj_schema = cls.schema().clone();
    let paged = Arc::new(PagedQuery::from_batches(proj_schema.clone(), proj_batches));
    let Some(mut sess) = session
        .send_schema(ClsProjection::Unrestricted(proj_schema))
        .await?
    else {
        return Ok(());
    };
    if sess
        .send_control(&WsControlEvent::Ready {
            total_rows: Some(paged.total_rows()),
            query_ms,
            live: Some(false),
            engine: None,
        })
        .await?
        == SocketControl::Close
    {
        return Ok(());
    }
    while let Some(Ok(msg)) = sess.recv().await {
        if handle_local_page_msg(&mut sess, &paged, msg).await? == SocketControl::Close {
            break;
        }
    }
    Ok(())
}

async fn handle_flight_pushdown_page_msg(
    sess: &mut ArrowWsSession<SchemaSent>,
    client: &mut FlightClient,
    ticket: &AuthorizedTicket,
    denied_cols: &[String],
    sql_scopes: &Option<HashMap<String, SqlTableScope>>,
    total_rows: usize,
    msg: Message,
) -> anyhow::Result<SocketControl> {
    match msg {
        Message::Text(txt) => {
            let Some(req) = PageRequest::parse_json(&txt) else {
                return Ok(SocketControl::Continue);
            };
            if req.len == 0 || req.start >= total_rows {
                return sess.send_page(req.req_id, None).await;
            }
            let page_bytes = ticket.encode_for_flight(
                Some(FlightRpc::Page {
                    offset: req.start,
                    limit: req.len,
                }),
                denied_cols.to_vec(),
                sql_scopes.clone(),
            )?;
            let target_schema = sess.schema().clone();
            let mut pstream = client.do_get(Ticket::new(page_bytes)).await?;
            let mut page_batches: Vec<RecordBatch> = Vec::new();
            while let Some(b) = pstream.try_next().await? {
                if b.num_rows() > 0 {
                    page_batches.push(RecordBatch::try_new(
                        target_schema.clone(),
                        b.columns().to_vec(),
                    )?);
                }
            }
            let combined = match page_batches.as_slice() {
                [] => None,
                [_] => page_batches.into_iter().next(),
                many => Some(arrow_select::concat::concat_batches(&target_schema, many)?),
            };
            sess.send_page(req.req_id, combined.as_ref()).await
        }
        Message::Close(_) => Ok(SocketControl::Close),
        _ => Ok(SocketControl::Continue),
    }
}

#[allow(clippy::too_many_arguments)]
async fn bridge_flight_aggregate(
    ws: WebSocket,
    channel: Channel,
    ticket: AuthorizedTicket,
    sql_scopes: Option<HashMap<String, SqlTableScope>>,
    df_engine: &DataFusionEngine,
    group_by: String,
    value_col: Option<String>,
    live: bool,
    request_id: Option<&str>,
) -> anyhow::Result<()> {
    let t0 = Instant::now();
    let mut client = traced_flight_client(channel.clone(), request_id);
    let claims = ticket.claims();

    let agg_bytes = ticket.encode_for_flight(
        Some(FlightRpc::Aggregate {
            group_by: ColumnSelector::parse(&group_by).unwrap_or(ColumnSelector::Auto),
            value_col: value_col.as_deref().and_then(ColumnSelector::parse),
        }),
        Vec::new(),
        sql_scopes.clone(),
    )?;
    let (schema_opt, batches) = match collect_flight_batches(&mut client, agg_bytes).await {
        Ok(res) => res,
        Err(_) if claims.dataset == SQL_WORKBENCH_DATASET => {
            let agg_schema = crate::datafusion_engine::aggregate_schema();
            return send_aggregate_batch(ws, agg_schema, None, 0, 0.0).await;
        }
        Err(status) => return Err(status),
    };

    let query_ms = elapsed_ms(t0);
    let Some(schema) = schema_opt else {
        let agg_schema = crate::datafusion_engine::aggregate_schema();
        return send_aggregate_batch(ws, agg_schema, None, 0, query_ms).await;
    };

    if schema.metadata().get("flight_pushdown").map(String::as_str) == Some("aggregate") {
        let total_rows: usize = schema
            .metadata()
            .get("total_rows")
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);
        if !live {
            return send_aggregate_batch(ws, schema, batches.first(), total_rows, query_ms).await;
        }

        let mut agg = LiveAggBuckets::from_initial_batch(batches.first(), total_rows);
        let Some(mut sess) = ArrowWsSession::new(ws)
            .send_schema(ClsProjection::Unrestricted(schema.clone()))
            .await?
        else {
            return Ok(());
        };
        if let Some(init_b) = batches.first()
            && sess.send_batch(BatchOp::Add, init_b).await? == SocketControl::Close
        {
            return Ok(());
        }

        let cdc_bytes = ticket.encode_for_flight(Some(FlightRpc::LiveCdc), Vec::new(), sql_scopes)?;
        let mut live_client = traced_flight_client(channel, request_id);
        let mut live_stream = live_client.do_get(Ticket::new(cdc_bytes)).await.ok();
        let live_active = live_stream.is_some();

        if sess
            .send_control(&WsControlEvent::Ready {
                total_rows: Some(agg.total_rows),
                query_ms,
                live: Some(live_active),
                engine: None,
            })
            .await?
            == SocketControl::Close
        {
            return Ok(());
        }

        let mut live_ticks: u64 = 0;
        loop {
            if let Some(lstream) = live_stream.as_mut() {
                tokio::select! {
                    ws_msg = sess.recv() => {
                        if matches!(ws_msg, Some(Ok(Message::Close(_))) | None | Some(Err(_))) {
                            break;
                        }
                    }
                    cdc_res = lstream.try_next() => {
                        match cdc_res {
                            Ok(Some(cdc_batch)) => {
                                if agg.apply_cdc_batch(&cdc_batch, &group_by, value_col.as_deref())
                                    && let Some(updated) = agg.to_record_batch(&schema)?
                                {
                                    if sess.send_batch(BatchOp::Upsert, &updated).await? == SocketControl::Close {
                                        break;
                                    }
                                    live_ticks += 1;
                                    if sess.send_control(&WsControlEvent::Tick {
                                        total_rows: agg.total_rows,
                                        live_ticks,
                                    }).await? == SocketControl::Close {
                                        break;
                                    }
                                }
                            }
                            Ok(None) | Err(_) => live_stream = None,
                        }
                    }
                }
            } else if matches!(
                sess.recv().await,
                Some(Ok(Message::Close(_))) | None | Some(Err(_))
            ) {
                break;
            }
        }
        return Ok(());
    }

    let (agg_schema, batch_opt, total_rows) = df_engine
        .aggregate_batches(schema, batches, &group_by, value_col.as_deref())
        .await?;
    send_aggregate_batch(ws, agg_schema, batch_opt.as_ref(), total_rows, query_ms).await
}

#[allow(clippy::too_many_arguments)]
async fn bridge_flight_summary(
    ws: WebSocket,
    channel: Channel,
    ticket: AuthorizedTicket,
    sql_scopes: Option<HashMap<String, SqlTableScope>>,
    df_engine: &DataFusionEngine,
    price_col: Option<String>,
    value_col: Option<String>,
    request_id: Option<&str>,
) -> anyhow::Result<()> {
    let t0 = Instant::now();
    let mut client = traced_flight_client(channel, request_id);
    let claims = ticket.claims();

    let sum_bytes = ticket.encode_for_flight(
        Some(FlightRpc::Summary {
            price_col: price_col.clone(),
            value_col: value_col.clone(),
        }),
        Vec::new(),
        sql_scopes,
    )?;
    let (schema_opt, batches) = match collect_flight_batches(&mut client, sum_bytes).await {
        Ok(res) => res,
        Err(_) if claims.dataset == SQL_WORKBENCH_DATASET => {
            return ArrowWsSession::new(ws)
                .send_control_only(&WsControlEvent::Ready {
                    total_rows: None,
                    query_ms: 0.0,
                    live: None,
                    engine: Some("Arrow Flight · SQL Error"),
                })
                .await;
        }
        Err(status) => return Err(status),
    };

    let query_ms = elapsed_ms(t0);
    if let Some(schema) = &schema_opt
        && schema.metadata().get("flight_pushdown").map(String::as_str) == Some("summary")
        && let Some(kpi_batch) = batches.first()
    {
        return send_summary_batch(ws, kpi_batch, query_ms, "Arrow Flight Pushdown · DataFusion")
            .await;
    }

    let kpi_batch = match schema_opt {
        Some(schema) => {
            df_engine
                .summarize_batches(schema, batches, price_col.as_deref(), value_col.as_deref())
                .await?
        }
        None => {
            df_engine
                .summarize_batches(Arc::new(Schema::empty()), Vec::new(), None, None)
                .await?
        }
    };
    send_summary_batch(ws, &kpi_batch, query_ms, "Arrow Flight · DataFusion").await
}

async fn bridge_flight_stream(
    ws: WebSocket,
    channel: Channel,
    ticket: AuthorizedTicket,
    sql_scopes: Option<HashMap<String, SqlTableScope>>,
    authz: &CedarAuthorizer,
    request_id: Option<&str>,
) -> anyhow::Result<()> {
    let mut client = traced_flight_client(channel, request_id);
    let claims = ticket.claims();
    let stream_bytes = ticket.encode_for_flight(None, Vec::new(), sql_scopes)?;
    let mut stream = client.do_get(Ticket::new(stream_bytes)).await?;

    let mut waiting = Some(ArrowWsSession::new(ws));
    let mut active: Option<ArrowWsSession<SchemaSent>> = None;

    while let Some(batch) = stream.try_next().await? {
        let sess = match active.as_mut() {
            Some(s) => s,
            None => {
                let cls = authz.project_schema_cls(
                    &batch.schema(),
                    ticket.effective_principal(),
                    &claims.role,
                    &claims.dataset,
                )?;
                let Some(s) = waiting
                    .take()
                    .expect("waiting session present before first batch")
                    .send_schema(cls)
                    .await?
                else {
                    return Ok(());
                };
                active.insert(s)
            }
        };

        let op = match batch.schema().metadata().get("grid_op").map(String::as_str) {
            Some("add") => BatchOp::Add,
            Some("remove") => BatchOp::Remove,
            _ => BatchOp::Upsert,
        };
        if sess.send_batch(op, &batch).await? == SocketControl::Close {
            break;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Local Embedded DataFusion / DataCatalog WebSocket Handlers
// ---------------------------------------------------------------------------

async fn serve_local_ws(
    ws: WebSocket,
    ticket: AuthorizedTicket,
    mode: WsQueryMode,
    app: &AppState,
) -> anyhow::Result<()> {
    match mode {
        WsQueryMode::Paged { live } => serve_catalog_paged(ws, ticket, app, live).await,
        WsQueryMode::Aggregate {
            group_by,
            value_col,
            live,
        } => serve_catalog_aggregate(ws, ticket, app, group_by, value_col, live).await,
        WsQueryMode::Summary {
            price_col,
            value_col,
        } => serve_datafusion_summary(ws, ticket, app, price_col, value_col).await,
        WsQueryMode::Stream => stream_catalog_flight(ws, ticket, &app.authz, &app.catalog).await,
    }
}

async fn send_summary_batch(
    ws: WebSocket,
    kpi_batch: &RecordBatch,
    query_ms: f64,
    engine_label: &str,
) -> anyhow::Result<()> {
    let Some(mut sess) = ArrowWsSession::new(ws)
        .send_schema(ClsProjection::Unrestricted(kpi_batch.schema()))
        .await?
    else {
        return Ok(());
    };
    if sess.send_batch(BatchOp::Add, kpi_batch).await? == SocketControl::Close {
        return Ok(());
    }
    if sess
        .send_control(&WsControlEvent::Ready {
            total_rows: None,
            query_ms,
            live: None,
            engine: Some(engine_label),
        })
        .await?
        == SocketControl::Close
    {
        return Ok(());
    }
    sess.drain_until_close().await;
    Ok(())
}

async fn send_aggregate_batch(
    ws: WebSocket,
    schema: Arc<Schema>,
    batch_opt: Option<&RecordBatch>,
    total_rows: usize,
    query_ms: f64,
) -> anyhow::Result<()> {
    let Some(mut sess) = ArrowWsSession::new(ws)
        .send_schema(ClsProjection::Unrestricted(schema))
        .await?
    else {
        return Ok(());
    };
    if let Some(batch) = batch_opt
        && sess.send_batch(BatchOp::Add, batch).await? == SocketControl::Close
    {
        return Ok(());
    }
    if sess
        .send_control(&WsControlEvent::Ready {
            total_rows: Some(total_rows),
            query_ms,
            live: Some(false),
            engine: None,
        })
        .await?
        == SocketControl::Close
    {
        return Ok(());
    }
    sess.drain_until_close().await;
    Ok(())
}

async fn serve_datafusion_summary(
    ws: WebSocket,
    ticket: AuthorizedTicket,
    app: &AppState,
    price_col: Option<String>,
    value_col: Option<String>,
) -> anyhow::Result<()> {
    let t0 = Instant::now();
    let claims = ticket.claims();
    if claims.dataset == SQL_WORKBENCH_DATASET {
        let sql = extract_sql_from_filter(&claims.filter).unwrap_or_default();
        let sql_ctx = build_sql_exec_context(&ticket, &app.catalog, &app.authz);
        return match tokio::time::timeout(
            app.query_timeout,
            app.df_engine
                .summarize_readonly_sql(&app.catalog, &sql, &sql_ctx.scopes, sql_ctx.audit_table),
        )
        .await
        {
            Ok(Ok(kpi_batch)) => {
                send_summary_batch(ws, &kpi_batch, elapsed_ms(t0), "DataFusion · SQL").await
            }
            Ok(Err(_)) | Err(_) => {
                ArrowWsSession::new(ws)
                    .send_control_only(&WsControlEvent::Ready {
                        total_rows: None,
                        query_ms: 0.0,
                        live: None,
                        engine: Some("DataFusion · SQL Error"),
                    })
                    .await
            }
        };
    }

    let kpi_batch = app
        .df_engine
        .summarize_kpi(
            &app.catalog,
            &claims.dataset,
            &claims.filter,
            price_col.as_deref(),
            value_col.as_deref(),
        )
        .await?;
    let engine_label = if app.catalog.resolve_parquet_path(&claims.dataset)?.is_some() {
        "DataFusion · Parquet"
    } else {
        "DataFusion · Arrow"
    };
    send_summary_batch(ws, &kpi_batch, elapsed_ms(t0), engine_label).await
}

async fn serve_catalog_paged(
    ws: WebSocket,
    ticket: AuthorizedTicket,
    app: &AppState,
    live: bool,
) -> anyhow::Result<()> {
    let t0 = Instant::now();
    let claims = ticket.claims();
    let ds = claims.dataset.clone();
    let flt = claims.filter.clone();
    let session = ArrowWsSession::new(ws);

    let paged: Arc<PagedQuery> = if ds == SQL_WORKBENCH_DATASET {
        let sql = extract_sql_from_filter(&flt).unwrap_or_default();
        let sql_ctx = build_sql_exec_context(&ticket, &app.catalog, &app.authz);
        match tokio::time::timeout(
            app.query_timeout,
            app.df_engine
                .execute_readonly_sql(&app.catalog, &sql, &sql_ctx.scopes, sql_ctx.audit_table),
        )
        .await
        {
            Ok(Ok((schema, batches))) => Arc::new(PagedQuery::from_batches(schema, batches)),
            Ok(Err(err)) => {
                return session
                    .send_control_only(&WsControlEvent::Error {
                        message: format!("{err:#}"),
                    })
                    .await;
            }
            Err(_) => {
                return session
                    .send_control_only(&WsControlEvent::Error {
                        message: format!(
                            "SQL query timed out after {}s",
                            app.query_timeout.as_secs()
                        ),
                    })
                    .await;
            }
        }
    } else if app.paged_engine.is_datafusion() || filter_has_join(&flt) {
        let (schema, batches) = app.df_engine.query_batches(&app.catalog, &ds, &flt).await?;
        Arc::new(PagedQuery::from_batches(schema, batches))
    } else {
        let cat = app.catalog.clone();
        tokio::task::spawn_blocking(move || cat.open_paged_cached(&ds, &flt)).await??
    };
    let query_ms = elapsed_ms(t0);

    let cls = app.authz.project_schema_cls(
        &paged.schema(),
        ticket.effective_principal(),
        &claims.role,
        &claims.dataset,
    )?;
    let total_rows = paged.total_rows();
    let Some(mut sess) = session.send_schema(cls).await? else {
        return Ok(());
    };
    if sess
        .send_control(&WsControlEvent::Ready {
            total_rows: Some(total_rows),
            query_ms,
            live: Some(live),
            engine: None,
        })
        .await?
        == SocketControl::Close
    {
        return Ok(());
    }

    let mut live_rx = if live {
        app.live_feed
            .subscribe(&claims.dataset, app.catalog.clone())
            .ok()
    } else {
        None
    };

    loop {
        if let Some(rx) = live_rx.as_mut() {
            tokio::select! {
                incoming = sess.recv() => {
                    let Some(Ok(msg)) = incoming else { break; };
                    if handle_local_page_msg(&mut sess, &paged, msg).await? == SocketControl::Close {
                        break;
                    }
                }
                delta_res = rx.recv() => {
                    match delta_res {
                        Ok(delta) => {
                            if let Some(up) = app.catalog.filter_single_batch(&delta.upsert, &claims.filter)?
                                && sess.send_batch(BatchOp::Upsert, &up).await? == SocketControl::Close
                            {
                                break;
                            }
                            if let Some(rem) = delta.remove
                                && let Some(f_rem) = app.catalog.filter_single_batch(&rem, &claims.filter)?
                                && sess.send_batch(BatchOp::Remove, &f_rem).await? == SocketControl::Close
                            {
                                break;
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        } else {
            let Some(Ok(msg)) = sess.recv().await else {
                break;
            };
            if handle_local_page_msg(&mut sess, &paged, msg).await? == SocketControl::Close {
                break;
            }
        }
    }
    Ok(())
}

async fn handle_local_page_msg(
    sess: &mut ArrowWsSession<SchemaSent>,
    paged: &PagedQuery,
    msg: Message,
) -> anyhow::Result<SocketControl> {
    match msg {
        Message::Text(txt) => {
            let Some(req) = PageRequest::parse_json(&txt) else {
                return Ok(SocketControl::Continue);
            };
            let batch_opt = paged.slice_page(req.start, req.end())?;
            sess.send_page(req.req_id, batch_opt.as_ref()).await
        }
        Message::Close(_) => Ok(SocketControl::Close),
        _ => Ok(SocketControl::Continue),
    }
}

async fn serve_catalog_aggregate(
    ws: WebSocket,
    ticket: AuthorizedTicket,
    app: &AppState,
    group_by: String,
    value_col: Option<String>,
    live: bool,
) -> anyhow::Result<()> {
    let t0 = Instant::now();
    let claims = ticket.claims();
    let ds = claims.dataset.clone();
    let flt = claims.filter.clone();

    if ds == SQL_WORKBENCH_DATASET {
        let sql = extract_sql_from_filter(&flt).unwrap_or_default();
        let sql_ctx = build_sql_exec_context(&ticket, &app.catalog, &app.authz);
        let agg_schema = crate::datafusion_engine::aggregate_schema();
        return match tokio::time::timeout(
            app.query_timeout,
            app.df_engine
                .execute_readonly_sql(&app.catalog, &sql, &sql_ctx.scopes, sql_ctx.audit_table),
        )
        .await
        {
            Ok(Ok((schema, batches))) => {
                let (a_schema, batch_opt, total_rows) = app
                    .df_engine
                    .aggregate_batches(schema, batches, &group_by, value_col.as_deref())
                    .await?;
                send_aggregate_batch(ws, a_schema, batch_opt.as_ref(), total_rows, elapsed_ms(t0))
                    .await
            }
            Ok(Err(_)) | Err(_) => send_aggregate_batch(ws, agg_schema, None, 0, 0.0).await,
        };
    }

    if filter_has_join(&flt) {
        let (schema, batch_opt, total_rows) = app
            .df_engine
            .aggregate_by(&app.catalog, &ds, &flt, &group_by, value_col.as_deref())
            .await?;
        return send_aggregate_batch(ws, schema, batch_opt.as_ref(), total_rows, elapsed_ms(t0))
            .await;
    }

    let cat = app.catalog.clone();
    let mut agg_state = tokio::task::spawn_blocking(move || {
        cat.open_aggregate_state(&ds, &flt, &group_by, value_col.as_deref())
    })
    .await??;
    let query_ms = elapsed_ms(t0);

    let Some(mut sess) = ArrowWsSession::new(ws)
        .send_schema(ClsProjection::Unrestricted(agg_state.schema()))
        .await?
    else {
        return Ok(());
    };
    if let Some(batch) = agg_state.to_record_batch()?
        && sess.send_batch(BatchOp::Add, &batch).await? == SocketControl::Close
    {
        return Ok(());
    }
    if sess
        .send_control(&WsControlEvent::Ready {
            total_rows: Some(agg_state.total_rows()),
            query_ms,
            live: Some(live),
            engine: None,
        })
        .await?
        == SocketControl::Close
    {
        return Ok(());
    }

    if live
        && let Ok(mut rx) = app
            .live_feed
            .subscribe(&claims.dataset, app.catalog.clone())
    {
        let mut live_ticks: u64 = 0;
        loop {
            tokio::select! {
                incoming = sess.recv() => {
                    if matches!(incoming, Some(Ok(Message::Close(_))) | None) {
                        break;
                    }
                }
                delta_res = rx.recv() => {
                    match delta_res {
                        Ok(delta) => {
                            let mut changed = false;
                            if let Some(up) = app.catalog.filter_single_batch(&delta.upsert, &claims.filter)? {
                                live_ticks += up.num_rows() as u64;
                                agg_state.apply_delta(&up, 1);
                                changed = true;
                            }
                            if let Some(rem) = delta.remove
                                && let Some(f_rem) = app.catalog.filter_single_batch(&rem, &claims.filter)?
                            {
                                agg_state.apply_delta(&f_rem, -1);
                                changed = true;
                            }
                            if changed {
                                if let Some(batch) = agg_state.to_record_batch()?
                                    && sess.send_batch(BatchOp::Upsert, &batch).await? == SocketControl::Close
                                {
                                    break;
                                }
                                if sess.send_control(&WsControlEvent::Tick {
                                    total_rows: agg_state.total_rows(),
                                    live_ticks,
                                }).await? == SocketControl::Close {
                                    break;
                                }
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        }
        return Ok(());
    }

    sess.drain_until_close().await;
    Ok(())
}

async fn stream_catalog_flight(
    ws: WebSocket,
    ticket: AuthorizedTicket,
    authz: &CedarAuthorizer,
    catalog: &DataCatalog,
) -> anyhow::Result<()> {
    let (mut ws_tx, mut ws_rx) = ws.split();
    let claims = ticket.claims();
    let ds = claims.dataset.clone();
    let flt = claims.filter.clone();
    let cat = catalog.clone();
    let mut stream = tokio::task::spawn_blocking(move || cat.open_stream(&ds, &flt)).await??;

    let cls = authz.project_schema_cls(
        &stream.schema(),
        ticket.effective_principal(),
        &claims.role,
        &claims.dataset,
    )?;
    let mut writer = StreamWriter::try_new(Vec::new(), cls.schema())?;
    let schema_bytes = std::mem::take(writer.get_mut());
    if ws_tx
        .send(Message::Binary(WsFrame::Schema(&schema_bytes).encode().into()))
        .await
        .is_err()
    {
        return Ok(());
    }

    loop {
        let (returned_stream, next_batch) = tokio::task::spawn_blocking(move || {
            let res = stream.next_chunk();
            (stream, res)
        })
        .await?;
        stream = returned_stream;

        let Some(batch) = next_batch? else {
            break;
        };

        let proj = cls.project_batch(&batch)?;
        writer.write(&proj)?;
        let batch_bytes = std::mem::take(writer.get_mut());
        let frame = Message::Binary(
            WsFrame::Batch {
                op: BatchOp::Add,
                payload: &batch_bytes,
            }
            .encode()
            .into(),
        );

        let send_fut = ws_tx.send(frame);
        tokio::pin!(send_fut);
        loop {
            tokio::select! {
                biased;
                incoming = ws_rx.next() => {
                    if matches!(incoming, None | Some(Ok(Message::Close(_))) | Some(Err(_))) {
                        return Ok(());
                    }
                }
                send_res = &mut send_fut => {
                    if send_res.is_err() {
                        return Ok(());
                    }
                    break;
                }
            }
        }
    }

    while let Some(Ok(msg)) = ws_rx.next().await {
        if matches!(msg, Message::Close(_)) {
            break;
        }
    }
    Ok(())
}

// Keep unused-import-free access to LiveFeed for module docs/clarity.
const _: Option<LiveFeed> = None;
