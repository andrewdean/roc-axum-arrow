use crate::{
    AppState,
    catalog::DataCatalog,
    tickets::FlightTicketClaims,
};
use arrow_flight::{FlightClient, Ticket};
use arrow_ipc::writer::StreamWriter;
use axum::{
    extract::{
        Query, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::StatusCode,
    response::IntoResponse,
};
use futures_util::TryStreamExt;
use serde::Deserialize;
use std::time::Instant;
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

/// WebSocket upgrade endpoint for `/ws/flight?ticket=...&mode=paged|stream`.
/// Always verifies the HMAC-signed ticket *before* calling `ws.on_upgrade(...)`.
pub async fn ws_flight_handler(
    ws: WebSocketUpgrade,
    Query(q): Query<TicketQuery>,
    State(app): State<AppState>,
) -> Result<impl IntoResponse, StatusCode> {
    let (claims, raw_ticket_bytes) = app
        .signer
        .verify(&q.ticket)
        .map_err(|_| StatusCode::UNAUTHORIZED)?;

    let flight_channel = app.flight_channel.clone();
    let catalog = app.catalog.clone();
    let mode = q.mode;
    let group_by = q.group_by;
    let value_col = q.value_col;

    Ok(ws.on_upgrade(move |socket| async move {
        let res = match flight_channel {
            Some(ch) => bridge_flight_to_ws(socket, ch, raw_ticket_bytes).await,
            None => match mode.as_deref() {
                Some("paged") => serve_catalog_paged(socket, claims, catalog).await,
                Some("aggregate") => {
                    serve_catalog_aggregate(
                        socket,
                        claims,
                        catalog,
                        group_by.unwrap_or_default(),
                        value_col,
                    )
                    .await
                }
                _ => stream_catalog_flight(socket, claims, catalog).await,
            },
        };
        if let Err(err) = res {
            eprintln!("flight->ws bridge ended: {err:#}");
        }
    }))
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

/// Serves viewport-paged Arrow IPC blocks over an authenticated WebSocket (`mode=paged`).
/// Protocol:
///   Server -> Client: `[0x00 | Arrow Schema IPC]`
///   Server -> Client: `{"type":"ready","totalRows":N,"queryMs":...}`
///   Client -> Server: `{"reqId":1,"start":0,"end":500}`
///   Server -> Client: `[0x04 | reqId:u32le | Arrow RecordBatch IPC]`
pub async fn serve_catalog_paged(
    mut ws: WebSocket,
    claims: FlightTicketClaims,
    catalog: DataCatalog,
) -> anyhow::Result<()> {
    let t0 = Instant::now();
    let paged = tokio::task::spawn_blocking(move || {
        catalog.open_paged(&claims.dataset, &claims.filter)
    })
    .await??;
    let query_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;

    let schema = paged.schema();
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
        r#"{{"type":"ready","totalRows":{total_rows},"queryMs":{query_ms:.2}}}"#
    );
    if ws.send(Message::Text(ready_json.into())).await.is_err() {
        return Ok(());
    }

    while let Some(Ok(msg)) = ws.recv().await {
        match msg {
            Message::Text(txt) => {
                let Ok(req) = serde_json::from_str::<PageRequest>(&txt) else {
                    continue;
                };
                let capped_end = req.end.min(req.start.saturating_add(MAX_PAGE_ROWS));
                let batch_opt = paged.slice_page(req.start, capped_end)?;
                let frame = match batch_opt {
                    Some(batch) => {
                        writer.write(&batch)?;
                        let batch_bytes = std::mem::take(writer.get_mut());
                        frame_page(req.req_id, &batch_bytes)
                    }
                    None => frame_page(req.req_id, &[]),
                };
                if ws.send(Message::Binary(frame.into())).await.is_err() {
                    break;
                }
            }
            Message::Close(_) => break,
            _ => {}
        }
    }

    Ok(())
}

/// Computes a generic group-by aggregation over the exact filtered slice authorized by the
/// HMAC ticket (`mode=aggregate&group_by=...&value_col=...`) and streams the summary as a
/// standard Arrow IPC `RecordBatch` (`group: Utf8`, `count: Int64`, `total: Float64`).
pub async fn serve_catalog_aggregate(
    mut ws: WebSocket,
    claims: FlightTicketClaims,
    catalog: DataCatalog,
    group_by: String,
    value_col: Option<String>,
) -> anyhow::Result<()> {
    let t0 = Instant::now();
    let (schema, batch_opt, total_rows) = tokio::task::spawn_blocking(move || {
        catalog.aggregate_by(
            &claims.dataset,
            &claims.filter,
            &group_by,
            value_col.as_deref(),
        )
    })
    .await??;
    let query_ms = (t0.elapsed().as_secs_f64() * 1000.0 * 100.0).round() / 100.0;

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

    if let Some(batch) = batch_opt {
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

    let ready_json = format!(
        r#"{{"type":"ready","totalRows":{total_rows},"queryMs":{query_ms:.2}}}"#
    );
    let _ = ws.send(Message::Text(ready_json.into())).await;

    while let Some(Ok(msg)) = ws.recv().await {
        if matches!(msg, Message::Close(_)) {
            break;
        }
    }

    Ok(())
}

/// Streams any CSV dataset from `DataCatalog` lazily in Arrow IPC `RecordBatch` chunks
/// (`mode=stream`, default) with natural WebSocket backpressure.
pub async fn stream_catalog_flight(
    mut ws: WebSocket,
    claims: FlightTicketClaims,
    catalog: DataCatalog,
) -> anyhow::Result<()> {
    let mut stream = tokio::task::spawn_blocking(move || {
        catalog.open_stream(&claims.dataset, &claims.filter)
    })
    .await??;

    let schema = stream.schema();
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

    while let Some(Ok(msg)) = ws.recv().await {
        if matches!(msg, Message::Close(_)) {
            break;
        }
    }

    Ok(())
}
