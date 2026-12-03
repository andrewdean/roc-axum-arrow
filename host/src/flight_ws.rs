use crate::{
    AppState,
    authz::{AuthzAction, CedarAuthorizer},
    catalog::{DataCatalog, PagedQuery},
    datafusion_engine::{
        DataFusionEngine, SQL_WORKBENCH_DATASET, extract_sql_from_filter, filter_has_join,
    },
    live_feed::LiveFeed,
    tickets::FlightTicketClaims,
};
use arrow_array::{Array, RecordBatch};
use arrow_flight::{FlightClient, Ticket};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::Schema;
use axum::{
    extract::{
        Query, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
};
use futures_util::{SinkExt, StreamExt, TryStreamExt};
use serde::Deserialize;
use std::{sync::Arc, time::Instant};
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

#[derive(Deserialize)]
struct PageRequest {
    #[serde(rename = "reqId")]
    req_id: u32,
    start: usize,
    end: usize,
}

#[repr(u8)]
#[derive(Copy, Clone)]
enum FrameOp {
    Schema = 0x00,
    Add = 0x01,
    Upsert = 0x02,
    Remove = 0x03,
    /// Paged Arrow IPC response: `[0x04 | req_id: u32_le | Arrow IPC RecordBatch bytes]`.
    Page = 0x04,
}

fn frame_with_op(op: FrameOp, payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(1 + payload.len());
    frame.push(op as u8);
    frame.extend_from_slice(payload);
    frame
}

fn frame_page(req_id: u32, payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(FrameOp::Page as u8);
    frame.extend_from_slice(&req_id.to_le_bytes());
    frame.extend_from_slice(payload);
    frame
}

/// WebSocket upgrade endpoint for `/ws/flight?ticket=...&mode=paged|aggregate|summary|stream&live=true|false`.
/// Always verifies Origin and the HMAC-signed ticket *before* calling `ws.on_upgrade(...)`.
pub async fn ws_flight_handler(
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    Query(q): Query<TicketQuery>,
    State(app): State<AppState>,
) -> Result<impl IntoResponse, StatusCode> {
    if !crate::is_allowed_origin(&headers) {
        return Err(StatusCode::FORBIDDEN);
    }

    let (mut claims, mut raw_ticket_bytes) = app
        .signer
        .verify(&q.ticket)
        .map_err(|_| StatusCode::UNAUTHORIZED)?;

    let live = q.live.unwrap_or(false);
    let cedar_action = if claims.dataset == SQL_WORKBENCH_DATASET {
        AuthzAction::SqlQuery
    } else if live {
        AuthzAction::LiveTape
    } else {
        AuthzAction::Query
    };

    // Authoritative AWS Cedar RBAC + partial-eval RLS enforcement pre-upgrade (with JSONL audit).
    let hardened_filter = app
        .authz
        .enforce_filter_json_for_principal(
            &claims.principal,
            &claims.role,
            cedar_action,
            &claims.dataset,
            &claims.filter,
        )
        .map_err(|_| StatusCode::FORBIDDEN)?;
    if hardened_filter != claims.filter {
        claims.filter = hardened_filter;
        if let Ok(re_encoded) = serde_json::to_vec(&claims) {
            raw_ticket_bytes = re_encoded;
        }
    }

    let flt_lower = claims.filter.to_ascii_lowercase();
    let uses_host_virtual_table = claims.dataset == SQL_WORKBENCH_DATASET
        && (flt_lower.contains("audit_events") || flt_lower.contains("information_schema"));
    let flight_channel = if uses_host_virtual_table {
        None
    } else {
        app.flight_channel.clone()
    };
    let catalog = app.catalog.clone();
    let df_engine = app.df_engine.clone();
    let authz = app.authz.clone();
    let use_df_paged = app.use_datafusion_paged;
    let query_timeout = app.query_timeout;
    let live_feed = app.live_feed.clone();
    let mode = q.mode;
    let group_by = q.group_by;
    let value_col = q.value_col;
    let price_col = q.price_col;
    let http_metrics = app.security.http_metrics.clone();

    Ok(ws.on_upgrade(move |socket| async move {
        let _ws_guard = http_metrics.track_ws();
        let res = match flight_channel {
            Some(ch) => {
                bridge_flight_to_ws(
                    socket,
                    ch,
                    raw_ticket_bytes,
                    claims,
                    authz,
                    catalog,
                    df_engine,
                    mode.as_deref(),
                    group_by,
                    price_col,
                    value_col,
                    live,
                )
                .await
            }
            None => match mode.as_deref() {
                Some("paged") => {
                    serve_catalog_paged(
                        socket,
                        claims,
                        authz,
                        catalog,
                        df_engine,
                        use_df_paged,
                        query_timeout,
                        live_feed,
                        live,
                    )
                    .await
                }
                Some("aggregate") => {
                    serve_catalog_aggregate(
                        socket,
                        claims,
                        authz,
                        catalog,
                        df_engine,
                        query_timeout,
                        live_feed,
                        group_by.unwrap_or_default(),
                        value_col,
                        live,
                    )
                    .await
                }
                Some("summary") => {
                    serve_datafusion_summary(
                        socket,
                        claims,
                        authz,
                        catalog,
                        df_engine,
                        query_timeout,
                        price_col,
                        value_col,
                    )
                    .await
                }
                _ => stream_catalog_flight(socket, claims, authz, catalog).await,
            },
        };
        if let Err(err) = res {
            eprintln!("flight->ws bridge ended: {err:#}");
        }
    }))
}

fn inject_flight_rpc(ticket_bytes: &[u8], rpc: serde_json::Value) -> Vec<u8> {
    let Ok(mut val) = serde_json::from_slice::<serde_json::Value>(ticket_bytes) else {
        return ticket_bytes.to_vec();
    };
    if let Some(obj) = val.as_object_mut() {
        obj.insert("rpc".to_owned(), rpc);
        if let Ok(encoded) = serde_json::to_vec(&val) {
            return encoded;
        }
    }
    ticket_bytes.to_vec()
}

/// Strips the synthetic trailing `__cdc_op` column from an Arrow Flight `live_cdc` batch
/// and returns `(FrameOp::Upsert | FrameOp::Remove, aligned_batch)`.
fn split_flight_cdc_batch(
    batch: &RecordBatch,
    target_schema: &Arc<Schema>,
) -> anyhow::Result<Option<(FrameOp, RecordBatch)>> {
    if batch.num_rows() == 0 {
        return Ok(None);
    }
    let ncols = batch.num_columns();
    if ncols < target_schema.fields().len() + 1 {
        return Ok(None);
    }
    let op_str = batch
        .column(ncols - 1)
        .as_any()
        .downcast_ref::<arrow_array::StringArray>()
        .and_then(|a| (!a.is_null(0)).then(|| a.value(0)))
        .unwrap_or("upsert");
    let frame_op = if op_str == "remove" {
        FrameOp::Remove
    } else {
        FrameOp::Upsert
    };
    let data_cols = batch.columns()[..target_schema.fields().len()].to_vec();
    let aligned = RecordBatch::try_new(target_schema.clone(), data_cols)?;
    Ok(Some((frame_op, aligned)))
}

fn read_agg_key(col: &dyn arrow_array::Array, row: usize) -> String {
    if col.is_null(row) {
        return "(null)".to_owned();
    }
    if let Some(a) = col.as_any().downcast_ref::<arrow_array::StringArray>() {
        a.value(row).to_owned()
    } else if let Some(a) = col.as_any().downcast_ref::<arrow_array::Int64Array>() {
        a.value(row).to_string()
    } else if let Some(a) = col.as_any().downcast_ref::<arrow_array::BooleanArray>() {
        a.value(row).to_string()
    } else {
        "(other)".to_owned()
    }
}

fn read_agg_num(col: &dyn arrow_array::Array, row: usize) -> f64 {
    if col.is_null(row) {
        return 0.0;
    }
    if let Some(a) = col.as_any().downcast_ref::<arrow_array::Float64Array>() {
        let v = a.value(row);
        if v.is_finite() { v } else { 0.0 }
    } else if let Some(a) = col.as_any().downcast_ref::<arrow_array::Int64Array>() {
        a.value(row) as f64
    } else if let Some(a) = col.as_any().downcast_ref::<arrow_array::Float32Array>() {
        let v = a.value(row) as f64;
        if v.is_finite() { v } else { 0.0 }
    } else if let Some(a) = col.as_any().downcast_ref::<arrow_array::Int32Array>() {
        a.value(row) as f64
    } else {
        0.0
    }
}

fn build_live_agg_batch(
    agg_schema: &Arc<Schema>,
    buckets: &std::collections::HashMap<String, (i64, f64)>,
) -> anyhow::Result<Option<RecordBatch>> {
    let mut entries: Vec<(String, i64, f64)> = buckets
        .iter()
        .filter(|(_, (c, _))| *c > 0)
        .map(|(k, &(c, t))| (k.clone(), c, t))
        .collect();
    if entries.is_empty() {
        return Ok(None);
    }
    entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    if entries.len() > 20 {
        let tail = entries.split_off(19);
        let tc: i64 = tail.iter().map(|e| e.1).sum();
        let ts: f64 = tail.iter().map(|e| e.2).sum();
        entries.push(("Other".to_owned(), tc, ts));
    }
    let groups = arrow_array::StringArray::from_iter_values(entries.iter().map(|e| e.0.as_str()));
    let counts = arrow_array::Int64Array::from_iter_values(entries.iter().map(|e| e.1));
    let totals = arrow_array::Float64Array::from_iter_values(entries.iter().map(|e| e.2));
    Ok(Some(RecordBatch::try_new(
        agg_schema.clone(),
        vec![Arc::new(groups), Arc::new(counts), Arc::new(totals)],
    )?))
}

async fn handle_flight_pushdown_page_msg(
    ws: &mut WebSocket,
    client: &mut FlightClient,
    ticket_bytes: &[u8],
    schema: &Arc<Schema>,
    total_rows: usize,
    writer: &mut StreamWriter<Vec<u8>>,
    msg: Message,
) -> anyhow::Result<bool> {
    match msg {
        Message::Text(txt) => {
            let Ok(req) = serde_json::from_str::<PageRequest>(&txt) else {
                return Ok(false);
            };
            let limit = req.end.saturating_sub(req.start).min(MAX_PAGE_ROWS);
            if limit == 0 || req.start >= total_rows {
                let frame = frame_page(req.req_id, &[]);
                return Ok(ws.send(Message::Binary(frame.into())).await.is_err());
            }
            let page_ticket = inject_flight_rpc(
                ticket_bytes,
                serde_json::json!({
                    "op": "page",
                    "offset": req.start,
                    "limit": limit,
                }),
            );
            let mut pstream = client.do_get(Ticket::new(page_ticket)).await?;
            let mut page_batches: Vec<RecordBatch> = Vec::new();
            while let Some(b) = pstream.try_next().await? {
                if b.num_rows() > 0 {
                    let aligned = RecordBatch::try_new(schema.clone(), b.columns().to_vec())?;
                    page_batches.push(aligned);
                }
            }
            let frame = if page_batches.is_empty() {
                frame_page(req.req_id, &[])
            } else {
                let combined = if page_batches.len() == 1 {
                    page_batches.remove(0)
                } else {
                    arrow_select::concat::concat_batches(schema, &page_batches)?
                };
                writer.write(&combined)?;
                let batch_bytes = std::mem::take(writer.get_mut());
                frame_page(req.req_id, &batch_bytes)
            };
            Ok(ws.send(Message::Binary(frame.into())).await.is_err())
        }
        Message::Close(_) => Ok(true),
        _ => Ok(false),
    }
}

fn inject_flight_denied_columns(ticket_bytes: &[u8], denied: &[String]) -> Vec<u8> {
    if denied.is_empty() {
        return ticket_bytes.to_vec();
    }
    let Ok(mut val) = serde_json::from_slice::<serde_json::Value>(ticket_bytes) else {
        return ticket_bytes.to_vec();
    };
    if let Some(obj) = val.as_object_mut() {
        obj.insert("denied_columns".to_owned(), serde_json::json!(denied));
        if let Ok(encoded) = serde_json::to_vec(&val) {
            return encoded;
        }
    }
    ticket_bytes.to_vec()
}

pub(crate) fn inject_flight_sql_scopes(
    ticket_bytes: &[u8],
    scopes: &std::collections::HashMap<String, crate::authz::SqlTableScope>,
) -> Vec<u8> {
    let Ok(mut val) = serde_json::from_slice::<serde_json::Value>(ticket_bytes) else {
        return ticket_bytes.to_vec();
    };
    if let Some(obj) = val.as_object_mut() {
        obj.insert("sql_scopes".to_owned(), serde_json::json!(scopes));
        if let Ok(encoded) = serde_json::to_vec(&val) {
            return encoded;
        }
    }
    ticket_bytes.to_vec()
}

/// Bridges an external Arrow Flight gRPC server (`FLIGHT_ADDR`) to the browser WebSocket,
/// supporting pushdown RPC across all four modes (`paged`, `aggregate`, `summary`, `stream`),
/// Cedar Column-Level Security (CLS) projection, scoped SQL Workbench views, and live CDC streaming (`live=true`).
#[allow(clippy::too_many_arguments)]
pub async fn bridge_flight_to_ws(
    mut ws: WebSocket,
    channel: Channel,
    mut ticket_bytes: Vec<u8>,
    claims: FlightTicketClaims,
    authz: CedarAuthorizer,
    catalog: DataCatalog,
    df_engine: DataFusionEngine,
    mode: Option<&str>,
    group_by: Option<String>,
    price_col: Option<String>,
    value_col: Option<String>,
    live: bool,
) -> anyhow::Result<()> {
    let t0 = Instant::now();
    if claims.dataset == SQL_WORKBENCH_DATASET {
        let tables = catalog.sql_logical_tables();
        let scopes = authz.sql_table_scopes_for_tables(&claims.principal, &claims.role, &tables);
        ticket_bytes = inject_flight_sql_scopes(&ticket_bytes, &scopes);
    }
    let mut client = FlightClient::new(channel.clone());

    match mode {
        Some("paged") => {
            let meta_ticket =
                inject_flight_rpc(&ticket_bytes, serde_json::json!({ "op": "page_meta" }));
            let mut stream = match client.do_get(Ticket::new(meta_ticket)).await {
                Ok(s) => s,
                Err(status) if claims.dataset == SQL_WORKBENCH_DATASET => {
                    let err_json = serde_json::json!({
                        "type": "error",
                        "message": status.to_string(),
                    })
                    .to_string();
                    let _ = ws.send(Message::Text(err_json.into())).await;
                    return Ok(());
                }
                Err(status) => return Err(status.into()),
            };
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
            let query_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
            let Some(raw_schema) = schema_opt else {
                let ready_json = format!(
                    r#"{{"type":"ready","totalRows":0,"queryMs":{query_ms:.2},"live":false}}"#
                );
                let _ = ws.send(Message::Text(ready_json.into())).await;
                return Ok(());
            };

            let is_pushdown = raw_schema
                .metadata()
                .get("flight_pushdown")
                .map(String::as_str)
                == Some("page_meta");

            // Authoritative Cedar Column-Level Security (CLS): compute denied columns from raw
            // schema so flight-server strips them before gRPC transfer AND host enforces locally.
            let col_names: Vec<&str> = raw_schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect();
            let denied_cols = authz.denied_columns(
                &claims.principal,
                &claims.role,
                &claims.dataset,
                &col_names,
            );
            let (schema, cls_keep) = authz.project_schema_cls(
                &raw_schema,
                &claims.principal,
                &claims.role,
                &claims.dataset,
            );
            let cls_ticket_bytes = inject_flight_denied_columns(&ticket_bytes, &denied_cols);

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

            if is_pushdown {
                let total_rows: usize = raw_schema
                    .metadata()
                    .get("total_rows")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);

                let mut live_stream = if live {
                    let cdc_ticket = inject_flight_rpc(
                        &cls_ticket_bytes,
                        serde_json::json!({ "op": "live_cdc" }),
                    );
                    let mut live_client = FlightClient::new(channel.clone());
                    live_client.do_get(Ticket::new(cdc_ticket)).await.ok()
                } else {
                    None
                };
                let live_active = live_stream.is_some();

                let ready_json = format!(
                    r#"{{"type":"ready","totalRows":{total_rows},"queryMs":{query_ms:.2},"live":{live_active}}}"#
                );
                if ws.send(Message::Text(ready_json.into())).await.is_err() {
                    return Ok(());
                }
                loop {
                    if let Some(lstream) = live_stream.as_mut() {
                        tokio::select! {
                            ws_msg = ws.recv() => {
                                let Some(Ok(msg)) = ws_msg else { break; };
                                if handle_flight_pushdown_page_msg(
                                    &mut ws, &mut client, &cls_ticket_bytes, &schema, total_rows, &mut writer, msg
                                ).await? {
                                    break;
                                }
                            }
                            cdc_res = lstream.try_next() => {
                                match cdc_res {
                                    Ok(Some(cdc_batch)) => {
                                        if let Some((op, aligned)) = split_flight_cdc_batch(&cdc_batch, &schema)? {
                                            writer.write(&aligned)?;
                                            let bytes = std::mem::take(writer.get_mut());
                                            if ws.send(Message::Binary(frame_with_op(op, &bytes).into())).await.is_err() {
                                                break;
                                            }
                                        }
                                    }
                                    Ok(None) | Err(_) => {
                                        live_stream = None;
                                    }
                                }
                            }
                        }
                    } else {
                        let Some(Ok(msg)) = ws.recv().await else {
                            break;
                        };
                        if handle_flight_pushdown_page_msg(
                            &mut ws,
                            &mut client,
                            &cls_ticket_bytes,
                            &schema,
                            total_rows,
                            &mut writer,
                            msg,
                        )
                        .await?
                        {
                            break;
                        }
                    }
                }
                return Ok(());
            }

            // Generic third-party Flight server fallback: project batches via Cedar CLS first.
            let proj_batches: Vec<RecordBatch> = batches
                .iter()
                .map(|b| CedarAuthorizer::project_batch_cls(b, cls_keep.as_deref()))
                .collect::<anyhow::Result<_>>()?;
            let paged = Arc::new(PagedQuery::from_batches(schema.clone(), proj_batches));
            let ready_json = format!(
                r#"{{"type":"ready","totalRows":{},"queryMs":{query_ms:.2},"live":false}}"#,
                paged.total_rows()
            );
            if ws.send(Message::Text(ready_json.into())).await.is_err() {
                return Ok(());
            }
            while let Some(Ok(msg)) = ws.recv().await {
                if handle_page_ws_msg(&mut ws, &paged, None, &mut writer, msg).await? {
                    break;
                }
            }
            Ok(())
        }
        Some("aggregate") => {
            let gb = group_by.unwrap_or_default();
            let agg_ticket = inject_flight_rpc(
                &ticket_bytes,
                serde_json::json!({
                    "op": "aggregate",
                    "group_by": gb,
                    "value_col": value_col,
                }),
            );
            let mut stream = match client.do_get(Ticket::new(agg_ticket)).await {
                Ok(s) => s,
                Err(_) if claims.dataset == SQL_WORKBENCH_DATASET => {
                    let agg_schema = crate::datafusion_engine::aggregate_schema();
                    return send_aggregate_batch(&mut ws, &agg_schema, None, 0, 0.0).await;
                }
                Err(status) => return Err(status.into()),
            };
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
            let query_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
            let Some(schema) = schema_opt else {
                let agg_schema = crate::datafusion_engine::aggregate_schema();
                return send_aggregate_batch(&mut ws, &agg_schema, None, 0, query_ms).await;
            };
            if schema
                .metadata()
                .get("flight_pushdown")
                .map(String::as_str)
                == Some("aggregate")
            {
                let mut total_rows: usize = schema
                    .metadata()
                    .get("total_rows")
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
                if !live {
                    return send_aggregate_batch(
                        &mut ws,
                        &schema,
                        batches.first(),
                        total_rows,
                        query_ms,
                    )
                    .await;
                }

                // Live CDC aggregate over Arrow Flight gRPC: seed buckets from initial pushdown
                // batch and apply incremental `live_cdc` Upsert/Remove deltas live!
                let mut buckets: std::collections::HashMap<String, (i64, f64)> =
                    std::collections::HashMap::new();
                if let Some(init_batch) = batches.first() {
                    let g_col = init_batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow_array::StringArray>();
                    let c_col = init_batch
                        .column(1)
                        .as_any()
                        .downcast_ref::<arrow_array::Int64Array>();
                    let t_col = init_batch
                        .column(2)
                        .as_any()
                        .downcast_ref::<arrow_array::Float64Array>();
                    if let (Some(g), Some(c), Some(t)) = (g_col, c_col, t_col) {
                        for r in 0..init_batch.num_rows() {
                            buckets.insert(g.value(r).to_owned(), (c.value(r), t.value(r)));
                        }
                    }
                }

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
                if let Some(init_b) = batches.first() {
                    writer.write(init_b)?;
                    let b_bytes = std::mem::take(writer.get_mut());
                    if ws
                        .send(Message::Binary(frame_with_op(FrameOp::Add, &b_bytes).into()))
                        .await
                        .is_err()
                    {
                        return Ok(());
                    }
                }

                let cdc_ticket =
                    inject_flight_rpc(&ticket_bytes, serde_json::json!({ "op": "live_cdc" }));
                let mut live_client = FlightClient::new(channel.clone());
                let mut live_stream = live_client.do_get(Ticket::new(cdc_ticket)).await.ok();
                let live_active = live_stream.is_some();
                let ready_json = format!(
                    r#"{{"type":"ready","totalRows":{total_rows},"queryMs":{query_ms:.2},"live":{live_active}}}"#
                );
                if ws.send(Message::Text(ready_json.into())).await.is_err() {
                    return Ok(());
                }

                let val_col_name = value_col.as_deref().unwrap_or("");
                let mut live_ticks: u64 = 0;
                loop {
                    if let Some(lstream) = live_stream.as_mut() {
                        tokio::select! {
                            ws_msg = ws.recv() => {
                                match ws_msg {
                                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                                    _ => {}
                                }
                            }
                            cdc_res = lstream.try_next() => {
                                match cdc_res {
                                    Ok(Some(cdc_batch)) if cdc_batch.num_rows() > 0 => {
                                        let ncols = cdc_batch.num_columns();
                                        let op_str = cdc_batch
                                            .column(ncols - 1)
                                            .as_any()
                                            .downcast_ref::<arrow_array::StringArray>()
                                            .and_then(|a| (!a.is_null(0)).then(|| a.value(0)))
                                            .unwrap_or("upsert");
                                        let sign: i64 = if op_str == "remove" { -1 } else { 1 };
                                        let cdc_s = cdc_batch.schema();
                                        if let Ok(g_idx) = cdc_s.index_of(&gb) {
                                            let v_idx = (!val_col_name.is_empty())
                                                .then(|| cdc_s.index_of(val_col_name).ok())
                                                .flatten();
                                            let g_arr = cdc_batch.column(g_idx);
                                            let v_arr = v_idx.map(|i| cdc_batch.column(i));
                                            for r in 0..cdc_batch.num_rows() {
                                                let k = read_agg_key(g_arr.as_ref(), r);
                                                let dv = v_arr
                                                    .map(|a| read_agg_num(a.as_ref(), r))
                                                    .unwrap_or(1.0);
                                                let entry = buckets.entry(k).or_insert((0, 0.0));
                                                entry.0 = (entry.0 + sign).max(0);
                                                entry.1 = (entry.1 + (sign as f64) * dv).max(0.0);
                                            }
                                            if sign > 0 {
                                                total_rows += cdc_batch.num_rows();
                                            } else {
                                                total_rows = total_rows.saturating_sub(cdc_batch.num_rows());
                                            }
                                            if let Some(updated_b) = build_live_agg_batch(&schema, &buckets)? {
                                                writer.write(&updated_b)?;
                                                let bytes = std::mem::take(writer.get_mut());
                                                if ws.send(Message::Binary(frame_with_op(FrameOp::Upsert, &bytes).into())).await.is_err() {
                                                    break;
                                                }
                                                live_ticks += 1;
                                                let tick_json = format!(r#"{{"type":"tick","totalRows":{total_rows},"ticks":{live_ticks}}}"#);
                                                if ws.send(Message::Text(tick_json.into())).await.is_err() {
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                    Ok(Some(_)) => {}
                                    Ok(None) | Err(_) => {
                                        live_stream = None;
                                    }
                                }
                            }
                        }
                    } else {
                        match ws.recv().await {
                            Some(Ok(Message::Close(_))) | None | Some(Err(_)) => break,
                            _ => {}
                        }
                    }
                }
                return Ok(());
            }
            let (agg_schema, batch_opt, total_rows) = df_engine
                .aggregate_batches(schema, batches, &gb, value_col.as_deref())
                .await?;
            send_aggregate_batch(&mut ws, &agg_schema, batch_opt.as_ref(), total_rows, query_ms)
                .await
        }
        Some("summary") => {
            let sum_ticket = inject_flight_rpc(
                &ticket_bytes,
                serde_json::json!({
                    "op": "summary",
                    "price_col": price_col,
                    "value_col": value_col,
                }),
            );
            let mut stream = match client.do_get(Ticket::new(sum_ticket)).await {
                Ok(s) => s,
                Err(_) if claims.dataset == SQL_WORKBENCH_DATASET => {
                    let ready_json = serde_json::json!({
                        "type": "ready",
                        "queryMs": 0.0,
                        "engine": "Arrow Flight · SQL Error",
                    })
                    .to_string();
                    let _ = ws.send(Message::Text(ready_json.into())).await;
                    return Ok(());
                }
                Err(status) => return Err(status.into()),
            };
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
            let query_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
            if let Some(schema) = &schema_opt
                && schema
                    .metadata()
                    .get("flight_pushdown")
                    .map(String::as_str)
                    == Some("summary")
                && let Some(kpi_batch) = batches.first()
            {
                return send_summary_batch(
                    &mut ws,
                    kpi_batch,
                    query_ms,
                    "Arrow Flight Pushdown · DataFusion",
                )
                .await;
            }
            let kpi_batch = match schema_opt {
                Some(schema) => {
                    df_engine
                        .summarize_batches(
                            schema,
                            batches,
                            price_col.as_deref(),
                            value_col.as_deref(),
                        )
                        .await?
                }
                None => {
                    let empty = Arc::new(Schema::empty());
                    df_engine
                        .summarize_batches(empty, Vec::new(), None, None)
                        .await?
                }
            };
            send_summary_batch(&mut ws, &kpi_batch, query_ms, "Arrow Flight · DataFusion").await
        }
        _ => {
            let mut stream = client.do_get(Ticket::new(ticket_bytes)).await?;
            let mut writer: Option<StreamWriter<Vec<u8>>> = None;
            let mut cls_keep: Option<Vec<usize>> = None;
            while let Some(batch) = stream.try_next().await? {
                let w = match writer.as_mut() {
                    Some(existing) => existing,
                    None => {
                        let (proj_schema, keep) = authz.project_schema_cls(
                            &batch.schema(),
                            &claims.principal,
                            &claims.role,
                            &claims.dataset,
                        );
                        cls_keep = keep;
                        let mut sw = StreamWriter::try_new(Vec::new(), &proj_schema)?;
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

                let proj_batch = CedarAuthorizer::project_batch_cls(&batch, cls_keep.as_deref())?;
                w.write(&proj_batch)?;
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
    }
}

/// Computes KPI / VWAP / Notional summary metrics using Apache DataFusion (`mode=summary`)
/// and streams the 1-row Arrow IPC `RecordBatch` to `<arrow-kpi>`.
#[allow(clippy::too_many_arguments)]
pub async fn serve_datafusion_summary(
    mut ws: WebSocket,
    claims: FlightTicketClaims,
    authz: CedarAuthorizer,
    catalog: DataCatalog,
    df_engine: DataFusionEngine,
    query_timeout: std::time::Duration,
    price_col: Option<String>,
    value_col: Option<String>,
) -> anyhow::Result<()> {
    let t0 = Instant::now();
    if claims.dataset == SQL_WORKBENCH_DATASET {
        let sql = extract_sql_from_filter(&claims.filter).unwrap_or_default();
        let tables = catalog.sql_logical_tables();
        let scopes = authz.sql_table_scopes_for_tables(&claims.principal, &claims.role, &tables);
        let audit_tbl = if authz.can_view_audit(&claims.principal, &claims.role) {
            authz.audit_record_batch().ok()
        } else {
            None
        };
        match tokio::time::timeout(
            query_timeout,
            df_engine.summarize_readonly_sql(&catalog, &sql, &scopes, audit_tbl),
        )
        .await
        {
            Ok(Ok(kpi_batch)) => {
                let query_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
                return send_summary_batch(&mut ws, &kpi_batch, query_ms, "DataFusion · SQL").await;
            }
            Ok(Err(_)) | Err(_) => {
                let ready_json = serde_json::json!({
                    "type": "ready",
                    "queryMs": 0.0,
                    "engine": "DataFusion · SQL Error",
                })
                .to_string();
                let _ = ws.send(Message::Text(ready_json.into())).await;
                return Ok(());
            }
        }
    }

    let kpi_batch = df_engine
        .summarize_kpi(
            &catalog,
            &claims.dataset,
            &claims.filter,
            price_col.as_deref(),
            value_col.as_deref(),
        )
        .await?;
    let query_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
    let engine_label = if catalog.resolve_parquet_path(&claims.dataset)?.is_some() {
        "DataFusion · Parquet"
    } else {
        "DataFusion · Arrow"
    };
    send_summary_batch(&mut ws, &kpi_batch, query_ms, engine_label).await
}

async fn send_summary_batch(
    ws: &mut WebSocket,
    kpi_batch: &RecordBatch,
    query_ms: f64,
    engine_label: &str,
) -> anyhow::Result<()> {
    let schema = kpi_batch.schema();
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

    writer.write(kpi_batch)?;
    let batch_bytes = std::mem::take(writer.get_mut());
    if ws
        .send(Message::Binary(
            frame_with_op(FrameOp::Add, &batch_bytes).into(),
        ))
        .await
        .is_err()
    {
        return Ok(());
    }

    let ready_json = serde_json::json!({
        "type": "ready",
        "queryMs": query_ms,
        "engine": engine_label,
    })
    .to_string();
    let _ = ws.send(Message::Text(ready_json.into())).await;

    while let Some(Ok(msg)) = ws.recv().await {
        if matches!(msg, Message::Close(_)) {
            break;
        }
    }
    Ok(())
}

/// Serves viewport-paged Arrow IPC blocks over an authenticated WebSocket (`mode=paged`).
/// Uses the shared ticket-keyed `QueryCache` (or Apache DataFusion when `QUERY_ENGINE=datafusion`).
/// When `live == true`, simultaneously pushes filtered `[0x02 Upsert]` and `[0x03 Remove]`
/// CDC Arrow IPC frames via `tokio::select!`.
#[allow(clippy::too_many_arguments)]
pub async fn serve_catalog_paged(
    mut ws: WebSocket,
    claims: FlightTicketClaims,
    authz: CedarAuthorizer,
    catalog: DataCatalog,
    df_engine: DataFusionEngine,
    use_datafusion_paged: bool,
    query_timeout: std::time::Duration,
    live_feed: LiveFeed,
    live: bool,
) -> anyhow::Result<()> {
    let t0 = Instant::now();
    let ds = claims.dataset.clone();
    let flt = claims.filter.clone();

    let paged: Arc<PagedQuery> = if ds == SQL_WORKBENCH_DATASET {
        let sql = extract_sql_from_filter(&flt).unwrap_or_default();
        let tables = catalog.sql_logical_tables();
        let scopes = authz.sql_table_scopes_for_tables(&claims.principal, &claims.role, &tables);
        let audit_tbl = if authz.can_view_audit(&claims.principal, &claims.role) {
            authz.audit_record_batch().ok()
        } else {
            None
        };
        match tokio::time::timeout(
            query_timeout,
            df_engine.execute_readonly_sql(&catalog, &sql, &scopes, audit_tbl),
        )
        .await
        {
            Ok(Ok((schema, batches))) => Arc::new(PagedQuery::from_batches(schema, batches)),
            Ok(Err(err)) => {
                let err_json = serde_json::json!({
                    "type": "error",
                    "message": format!("{err:#}"),
                })
                .to_string();
                let _ = ws.send(Message::Text(err_json.into())).await;
                return Ok(());
            }
            Err(_) => {
                let err_json = serde_json::json!({
                    "type": "error",
                    "message": format!("SQL query timed out after {}s", query_timeout.as_secs()),
                })
                .to_string();
                let _ = ws.send(Message::Text(err_json.into())).await;
                return Ok(());
            }
        }
    } else if use_datafusion_paged || filter_has_join(&flt) {
        let (schema, batches) = df_engine.query_batches(&catalog, &ds, &flt).await?;
        Arc::new(PagedQuery::from_batches(schema, batches))
    } else {
        let cat_for_open = catalog.clone();
        tokio::task::spawn_blocking(move || cat_for_open.open_paged_cached(&ds, &flt)).await??
    };
    let query_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;

    let raw_schema = paged.schema();
    let (schema, cls_keep) = authz.project_schema_cls(
        &raw_schema,
        &claims.principal,
        &claims.role,
        &claims.dataset,
    );
    let total_rows = paged.total_rows();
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

    let ready_json = format!(
        r#"{{"type":"ready","totalRows":{total_rows},"queryMs":{query_ms:.2},"live":{live}}}"#
    );
    if ws.send(Message::Text(ready_json.into())).await.is_err() {
        return Ok(());
    }

    let mut live_rx = if live {
        live_feed.subscribe(&claims.dataset, catalog.clone()).ok()
    } else {
        None
    };

    loop {
        if let Some(rx) = live_rx.as_mut() {
            tokio::select! {
                incoming = ws.recv() => {
                    let Some(Ok(msg)) = incoming else { break; };
                    if handle_page_ws_msg(&mut ws, &paged, cls_keep.as_deref(), &mut writer, msg).await? {
                        break;
                    }
                }
                delta_res = rx.recv() => {
                    match delta_res {
                        Ok(delta) => {
                            if let Some(filtered_upsert) = catalog.filter_single_batch(&delta.upsert, &claims.filter)? {
                                let proj = CedarAuthorizer::project_batch_cls(&filtered_upsert, cls_keep.as_deref())?;
                                writer.write(&proj)?;
                                let bytes = std::mem::take(writer.get_mut());
                                if ws.send(Message::Binary(frame_with_op(FrameOp::Upsert, &bytes).into())).await.is_err() {
                                    break;
                                }
                            }
                            if let Some(rem) = delta.remove
                                && let Some(filtered_rem) = catalog.filter_single_batch(&rem, &claims.filter)?
                            {
                                let proj = CedarAuthorizer::project_batch_cls(&filtered_rem, cls_keep.as_deref())?;
                                writer.write(&proj)?;
                                let bytes = std::mem::take(writer.get_mut());
                                if ws.send(Message::Binary(frame_with_op(FrameOp::Remove, &bytes).into())).await.is_err() {
                                    break;
                                }
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
            }
        } else {
            let Some(Ok(msg)) = ws.recv().await else {
                break;
            };
            if handle_page_ws_msg(&mut ws, &paged, cls_keep.as_deref(), &mut writer, msg).await? {
                break;
            }
        }
    }

    Ok(())
}

/// Returns `Ok(true)` if the socket should close.
async fn handle_page_ws_msg(
    ws: &mut WebSocket,
    paged: &PagedQuery,
    cls_keep: Option<&[usize]>,
    writer: &mut StreamWriter<Vec<u8>>,
    msg: Message,
) -> anyhow::Result<bool> {
    match msg {
        Message::Text(txt) => {
            let Ok(req) = serde_json::from_str::<PageRequest>(&txt) else {
                return Ok(false);
            };
            let capped_end = req.end.min(req.start.saturating_add(MAX_PAGE_ROWS));
            let batch_opt = paged.slice_page(req.start, capped_end)?;
            let frame = match batch_opt {
                Some(batch) => {
                    let proj = CedarAuthorizer::project_batch_cls(&batch, cls_keep)?;
                    writer.write(&proj)?;
                    let batch_bytes = std::mem::take(writer.get_mut());
                    frame_page(req.req_id, &batch_bytes)
                }
                None => frame_page(req.req_id, &[]),
            };
            if ws.send(Message::Binary(frame.into())).await.is_err() {
                return Ok(true);
            }
            Ok(false)
        }
        Message::Close(_) => Ok(true),
        _ => Ok(false),
    }
}

async fn send_aggregate_batch(
    ws: &mut WebSocket,
    schema: &Arc<Schema>,
    batch_opt: Option<&RecordBatch>,
    total_rows: usize,
    query_ms: f64,
) -> anyhow::Result<()> {
    let mut writer = StreamWriter::try_new(Vec::new(), schema)?;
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
    if let Some(batch) = batch_opt {
        writer.write(batch)?;
        let batch_bytes = std::mem::take(writer.get_mut());
        if ws
            .send(Message::Binary(
                frame_with_op(FrameOp::Add, &batch_bytes).into(),
            ))
            .await
            .is_err()
        {
            return Ok(());
        }
    }
    let ready_json = format!(
        r#"{{"type":"ready","totalRows":{total_rows},"queryMs":{query_ms:.2},"live":false}}"#
    );
    let _ = ws.send(Message::Text(ready_json.into())).await;
    while let Some(Ok(msg)) = ws.recv().await {
        if matches!(msg, Message::Close(_)) {
            break;
        }
    }
    Ok(())
}

/// Computes a generic group-by aggregation over the exact filtered slice authorized by the
/// HMAC ticket (`mode=aggregate&group_by=...&value_col=...`) and streams the summary as a
/// standard Arrow IPC `RecordBatch` (`group: Utf8`, `count: Int64`, `total: Float64`).
/// Routes multi-table joined queries through DataFusion automatically.
/// When `live == true`, stays open and pushes incremental `[0x02 Upsert]` aggregate updates
/// whenever filtered live ticks arrive!
#[allow(clippy::too_many_arguments)]
pub async fn serve_catalog_aggregate(
    mut ws: WebSocket,
    claims: FlightTicketClaims,
    authz: CedarAuthorizer,
    catalog: DataCatalog,
    df_engine: DataFusionEngine,
    query_timeout: std::time::Duration,
    live_feed: LiveFeed,
    group_by: String,
    value_col: Option<String>,
    live: bool,
) -> anyhow::Result<()> {
    let t0 = Instant::now();
    let ds = claims.dataset.clone();
    let flt = claims.filter.clone();

    if ds == SQL_WORKBENCH_DATASET {
        let sql = extract_sql_from_filter(&flt).unwrap_or_default();
        let tables = catalog.sql_logical_tables();
        let scopes = authz.sql_table_scopes_for_tables(&claims.principal, &claims.role, &tables);
        let audit_tbl = if authz.can_view_audit(&claims.principal, &claims.role) {
            authz.audit_record_batch().ok()
        } else {
            None
        };
        let agg_schema = crate::datafusion_engine::aggregate_schema();
        match tokio::time::timeout(
            query_timeout,
            df_engine.execute_readonly_sql(&catalog, &sql, &scopes, audit_tbl),
        )
        .await
        {
            Ok(Ok((schema, batches))) => {
                let (a_schema, batch_opt, total_rows) = df_engine
                    .aggregate_batches(schema, batches, &group_by, value_col.as_deref())
                    .await?;
                let query_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
                return send_aggregate_batch(
                    &mut ws,
                    &a_schema,
                    batch_opt.as_ref(),
                    total_rows,
                    query_ms,
                )
                .await;
            }
            Ok(Err(_)) | Err(_) => {
                return send_aggregate_batch(&mut ws, &agg_schema, None, 0, 0.0).await;
            }
        }
    }

    if filter_has_join(&flt) {
        let (schema, batch_opt, total_rows) = df_engine
            .aggregate_by(&catalog, &ds, &flt, &group_by, value_col.as_deref())
            .await?;
        let query_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
        return send_aggregate_batch(&mut ws, &schema, batch_opt.as_ref(), total_rows, query_ms)
            .await;
    }

    let cat_for_agg = catalog.clone();
    let mut agg_state = tokio::task::spawn_blocking(move || {
        cat_for_agg.open_aggregate_state(&ds, &flt, &group_by, value_col.as_deref())
    })
    .await??;
    let query_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;

    let schema = agg_state.schema();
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

    if let Some(batch) = agg_state.to_record_batch()? {
        writer.write(&batch)?;
        let batch_bytes = std::mem::take(writer.get_mut());
        if ws
            .send(Message::Binary(
                frame_with_op(FrameOp::Add, &batch_bytes).into(),
            ))
            .await
            .is_err()
        {
            return Ok(());
        }
    }

    let total_rows = agg_state.total_rows();
    let ready_json = format!(
        r#"{{"type":"ready","totalRows":{total_rows},"queryMs":{query_ms:.2},"live":{live}}}"#
    );
    if ws.send(Message::Text(ready_json.into())).await.is_err() {
        return Ok(());
    }

    if live
        && let Ok(mut rx) = live_feed.subscribe(&claims.dataset, catalog.clone())
    {
        let mut live_delta_count: u64 = 0;
        loop {
            tokio::select! {
                incoming = ws.recv() => {
                    match incoming {
                        Some(Ok(Message::Close(_))) | None => break,
                        _ => {}
                    }
                }
                delta_res = rx.recv() => {
                    match delta_res {
                        Ok(delta) => {
                            let mut changed = false;
                            if let Some(up) = catalog.filter_single_batch(&delta.upsert, &claims.filter)? {
                                live_delta_count += up.num_rows() as u64;
                                agg_state.apply_delta(&up, 1);
                                changed = true;
                            }
                            if let Some(rem) = delta.remove
                                && let Some(f_rem) = catalog.filter_single_batch(&rem, &claims.filter)?
                            {
                                agg_state.apply_delta(&f_rem, -1);
                                changed = true;
                            }
                            if changed {
                                if let Some(batch) = agg_state.to_record_batch()? {
                                    writer.write(&batch)?;
                                    let bytes = std::mem::take(writer.get_mut());
                                    if ws.send(Message::Binary(frame_with_op(FrameOp::Upsert, &bytes).into())).await.is_err() {
                                        break;
                                    }
                                }
                                let tick_json = format!(
                                    r#"{{"type":"tick","totalRows":{},"liveTicks":{live_delta_count}}}"#,
                                    agg_state.total_rows()
                                );
                                if ws.send(Message::Text(tick_json.into())).await.is_err() {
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

    while let Some(Ok(msg)) = ws.recv().await {
        if matches!(msg, Message::Close(_)) {
            break;
        }
    }

    Ok(())
}

/// Streams any dataset from `DataCatalog` lazily in Arrow IPC `RecordBatch` chunks
/// (`mode=stream`, default) with natural WebSocket backpressure and early-close cancellation.
pub async fn stream_catalog_flight(
    ws: WebSocket,
    claims: FlightTicketClaims,
    authz: CedarAuthorizer,
    catalog: DataCatalog,
) -> anyhow::Result<()> {
    let (mut ws_tx, mut ws_rx) = ws.split();
    let ds = claims.dataset.clone();
    let flt = claims.filter.clone();
    let mut stream = tokio::task::spawn_blocking(move || catalog.open_stream(&ds, &flt)).await??;

    let raw_schema = stream.schema();
    let (schema, cls_keep) = authz.project_schema_cls(
        &raw_schema,
        &claims.principal,
        &claims.role,
        &claims.dataset,
    );
    let mut writer = StreamWriter::try_new(Vec::new(), &schema)?;
    let schema_bytes = std::mem::take(writer.get_mut());
    if ws_tx
        .send(Message::Binary(
            frame_with_op(FrameOp::Schema, &schema_bytes).into(),
        ))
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

        let proj = CedarAuthorizer::project_batch_cls(&batch, cls_keep.as_deref())?;
        writer.write(&proj)?;
        let batch_bytes = std::mem::take(writer.get_mut());
        let frame = Message::Binary(frame_with_op(FrameOp::Add, &batch_bytes).into());

        // Check for early client close concurrently while sending chunks.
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
