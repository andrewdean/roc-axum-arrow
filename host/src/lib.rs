#![cfg_attr(test, allow(dead_code))]

mod equity_csv;
mod ffi;
mod flight_ws;
mod tickets;

use crate::{
    equity_csv::EquityDataset,
    ffi::{HostCmd, HostEvent},
    tickets::TicketSigner,
};
use axum::{
    Router,
    extract::{Path, State},
    http::StatusCode,
    response::sse::{Event as SseEvent, KeepAlive, Sse},
    routing::{any, get},
};
use datastar::{axum::ReadSignals, prelude::PatchElements};
use futures_util::Stream;
use std::{collections::HashMap, convert::Infallible, sync::Arc};
use tokio::sync::{RwLock, broadcast};
use tokio_stream::{StreamExt, wrappers::BroadcastStream};
use tonic::transport::Channel;
use tower_http::services::ServeDir;

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) sse_channels: Arc<RwLock<HashMap<String, broadcast::Sender<SseEvent>>>>,
    pub(crate) tea_states: Arc<RwLock<HashMap<String, String>>>,
    pub(crate) signer: TicketSigner,
    pub(crate) flight_channel: Option<Channel>,
    pub(crate) equity_data: EquityDataset,
}

#[cfg(not(test))]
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
    let csv_path = std::env::var("EQUITY_CSV_PATH").unwrap_or_else(|_| "equity-000.csv".into());
    let bind_addr = std::env::var("BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:3000".into());

    let equity_data = EquityDataset::load_from_path(&csv_path)?;
    println!("Loaded {} equity rows from {csv_path}", equity_data.len());

    let flight_channel = match std::env::var("FLIGHT_ADDR") {
        Ok(addr) if !addr.trim().is_empty() => {
            println!("Connecting to Arrow Flight server at {addr}");
            Some(Channel::from_shared(addr)?.connect().await?)
        }
        _ => {
            println!("FLIGHT_ADDR not set; streaming Arrow IPC directly from {csv_path}");
            None
        }
    };

    let state = AppState {
        sse_channels: Arc::new(RwLock::new(HashMap::new())),
        tea_states: Arc::new(RwLock::new(HashMap::new())),
        signer: TicketSigner::new(secret),
        flight_channel,
        equity_data,
    };

    let app = Router::new()
        .route("/session/{id}/stream", get(sse_stream))
        .route("/session/{id}/action/{*path}", any(handle_action))
        .route("/ws/flight", get(flight_ws::ws_flight_handler))
        .fallback_service(ServeDir::new("static"))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&bind_addr).await?;
    println!("Listening on http://{bind_addr}");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn sse_stream(
    State(app): State<AppState>,
    Path(session_id): Path<String>,
) -> Sse<impl Stream<Item = Result<SseEvent, Infallible>>> {
    let rx = {
        let mut map = app.sse_channels.write().await;
        map.entry(session_id.clone())
            .or_insert_with(|| broadcast::channel(64).0)
            .subscribe()
    };

    // Trigger initial Roc `/init` step right after subscribing so the client immediately
    // receives the toolbar, inspector, and a freshly minted HMAC FlightTicket.
    let app_clone = app.clone();
    let sid_clone = session_id.clone();
    tokio::spawn(async move {
        let _ = run_http_action(&app_clone, &sid_clone, "/init", "{}").await;
    });

    let stream = BroadcastStream::new(rx).filter_map(|res| res.ok().map(Ok));
    Sse::new(stream).keep_alive(KeepAlive::default())
}

async fn handle_action(
    State(app): State<AppState>,
    Path((session_id, path)): Path<(String, String)>,
    ReadSignals(signals): ReadSignals<serde_json::Value>,
) -> StatusCode {
    let signals_json = signals.to_string();
    let path_owned = format!("/{path}");
    match run_http_action(&app, &session_id, &path_owned, &signals_json).await {
        Ok(()) => StatusCode::NO_CONTENT,
        Err(err) => {
            eprintln!("action {path_owned} error: {err:#}");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
}

async fn run_http_action(
    app: &AppState,
    session_id: &str,
    path: &str,
    signals_json: &str,
) -> anyhow::Result<()> {
    let current = app
        .tea_states
        .read()
        .await
        .get(session_id)
        .cloned()
        .unwrap_or_default();

    let path_owned = path.to_owned();
    let signals_owned = signals_json.to_owned();

    let step = tokio::task::spawn_blocking(move || {
        ffi::step_tea(
            &current,
            HostEvent::HttpAction {
                path: &path_owned,
                signals_json: &signals_owned,
            },
        )
    })
    .await??;

    app.tea_states
        .write()
        .await
        .insert(session_id.to_owned(), step.next_state_b64.clone());

    execute_cmds(app, session_id, step.next_state_b64, step.cmds).await;
    Ok(())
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
