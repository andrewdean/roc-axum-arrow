use crate::{
    AppState,
    equity_csv::EquityDataset,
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
use tonic::transport::Channel;

#[derive(Deserialize)]
pub struct TicketQuery {
    pub ticket: String,
}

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

/// WebSocket upgrade endpoint for `/ws/flight?ticket=...`.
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
    let equity_data = app.equity_data.clone();

    Ok(ws.on_upgrade(move |socket| async move {
        let res = match flight_channel {
            Some(ch) => bridge_flight_to_ws(socket, ch, raw_ticket_bytes).await,
            None => stream_equity_csv_flight(socket, claims, equity_data).await,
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

/// Streams `equity-000.csv` rows as chunked Arrow IPC `RecordBatch`es when `FLIGHT_ADDR`
/// is not configured, using the exact same schema-once IPC + 1-byte opcode wire protocol.
pub async fn stream_equity_csv_flight(
    mut ws: WebSocket,
    claims: FlightTicketClaims,
    equity_data: EquityDataset,
) -> anyhow::Result<()> {
    let schema = equity_data.arrow_schema();
    let batches = equity_data.query_batches(&claims.dataset, &claims.filter, 64)?;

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

    for batch in &batches {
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

    // Keep socket open cleanly until the client closes or reconnects with a new ticket.
    while let Some(Ok(msg)) = ws.recv().await {
        if matches!(msg, Message::Close(_)) {
            break;
        }
    }

    Ok(())
}
