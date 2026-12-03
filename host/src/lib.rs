#![cfg_attr(test, allow(dead_code))]

mod audit;
mod authn;
mod authz;
mod catalog;
mod datafusion_engine;
mod ffi;
mod flight_ws;
mod live_feed;
mod replay;
mod security;
mod tickets;
mod wire;

use crate::{
    audit::AuditLogger,
    authn::{AuthenticatedPrincipal, JwtAuthenticator, OidcClient, clear_auth_cookie_header},
    authz::{AuditMode, AuthzAction, CedarAuthorizer},
    catalog::DataCatalog,
    datafusion_engine::DataFusionEngine,
    ffi::{HostCmd, HostEvent, HostSub, OwnedRocModel},
    live_feed::LiveFeed,
    replay::ReplayLog,
    security::{SecurityConfig, client_key_from_headers, security_headers_middleware, too_many_requests_response},
    tickets::{SessionId, TicketRequest, TicketSigner},
};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path, Query, RawQuery, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{
        Html as AxumHtml, IntoResponse, Redirect,
        sse::{Event as SseEvent, KeepAlive, Sse},
    },
    routing::{any, get, post},
};
use datastar::{
    axum::ReadSignals,
    prelude::{ExecuteScript, PatchElements},
};
use futures_util::Stream;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::{
    collections::HashMap,
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::{Mutex, RwLock, broadcast};
use tokio_stream::{StreamExt, wrappers::BroadcastStream};
use tonic::transport::Channel;
use tower_http::{compression::CompressionLayer, services::ServeDir};

type HmacSha256 = Hmac<Sha256>;

const SSE_CHANNEL_CAPACITY: usize = 16;
const DEFAULT_SESSION_IDLE_TTL_SECS: u64 = 300;
const TICKET_PLACEHOLDER: &str = "__FLIGHT_TICKET__";
const CAN_EXPORT_PLACEHOLDER: &str = "__CAN_EXPORT__";
const CLS_HIDDEN_PLACEHOLDER: &str = "__CLS_HIDDEN__";
const LIVE_TAPE_DATASET: &str = "trades-10m.csv";
static SESSION_SEQ: AtomicU64 = AtomicU64::new(1);

pub(crate) struct ActiveIslandSub {
    fingerprint: String,
    #[cfg(test)]
    ticket: String,
}

pub(crate) struct SessionTeaState {
    model: Option<OwnedRocModel>,
    principal: String,
    role: String,
    role_locked: bool,
    active_subs: HashMap<String, ActiveIslandSub>,
    last_active: Instant,
}

pub(crate) struct SessionHandle {
    sse_tx: broadcast::Sender<SseEvent>,
    tea: Mutex<SessionTeaState>,
}

impl SessionHandle {
    fn new() -> Self {
        let (sse_tx, _) = broadcast::channel(SSE_CHANNEL_CAPACITY);
        Self {
            sse_tx,
            tea: Mutex::new(SessionTeaState {
                model: None,
                principal: "admin".to_owned(),
                role: "admin".to_owned(),
                role_locked: false,
                active_subs: HashMap::new(),
                last_active: Instant::now(),
            }),
        }
    }
}

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) sessions: Arc<RwLock<HashMap<String, Arc<SessionHandle>>>>,
    pub(crate) signer: TicketSigner,
    pub(crate) authn: JwtAuthenticator,
    pub(crate) oidc: Option<OidcClient>,
    pub(crate) is_prod: bool,
    pub(crate) security: SecurityConfig,
    pub(crate) query_timeout: Duration,
    pub(crate) authz: CedarAuthorizer,
    pub(crate) session_secret: Arc<Vec<u8>>,
    pub(crate) flight_channel: Option<Channel>,
    pub(crate) catalog: DataCatalog,
    pub(crate) df_engine: DataFusionEngine,
    pub(crate) use_datafusion_paged: bool,
    pub(crate) live_feed: LiveFeed,
    pub(crate) replay: Option<Arc<ReplayLog>>,
    pub(crate) started_at: Instant,
}

impl AppState {
    fn mint_session_id(&self) -> String {
        let seq = SESSION_SEQ.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let pid = std::process::id();
        let mut mac =
            HmacSha256::new_from_slice(&self.session_secret).expect("HMAC key length valid");
        mac.update(&seq.to_le_bytes());
        mac.update(&nanos.to_le_bytes());
        mac.update(&pid.to_le_bytes());
        let tag = mac.finalize().into_bytes();
        // 16 bytes -> 32 lowercase hex chars, safe for URL path & JS single-quoted literals.
        let mut out = String::with_capacity(34);
        out.push_str("s_");
        for b in &tag[..16] {
            use std::fmt::Write as _;
            let _ = write!(&mut out, "{b:02x}");
        }
        out
    }

    async fn get_or_create_session(&self, session_id: &str) -> Arc<SessionHandle> {
        if let Some(existing) = self.sessions.read().await.get(session_id) {
            return existing.clone();
        }
        let mut map = self.sessions.write().await;
        map.entry(session_id.to_owned())
            .or_insert_with(|| Arc::new(SessionHandle::new()))
            .clone()
    }

    async fn evict_idle_sessions(&self, idle_ttl: Duration) -> usize {
        // Snapshot candidates without holding the map write lock across try_lock checks.
        let candidates: Vec<(String, Arc<SessionHandle>)> = {
            let map = self.sessions.read().await;
            map.iter()
                .filter(|(_, h)| h.sse_tx.receiver_count() == 0)
                .map(|(k, h)| (k.clone(), h.clone()))
                .collect()
        };

        let mut to_remove = Vec::new();
        for (id, handle) in candidates {
            if let Ok(guard) = handle.tea.try_lock()
                && guard.last_active.elapsed() >= idle_ttl
                && handle.sse_tx.receiver_count() == 0
            {
                to_remove.push(id);
            }
        }

        if to_remove.is_empty() {
            return 0;
        }

        let mut map = self.sessions.write().await;
        let mut removed = 0;
        for id in to_remove {
            let should_remove = map.get(&id).is_some_and(|h| {
                h.sse_tx.receiver_count() == 0
                    && h.tea
                        .try_lock()
                        .is_ok_and(|g| g.last_active.elapsed() >= idle_ttl)
            });
            if should_remove && map.remove(&id).is_some() {
                removed += 1;
            }
        }
        removed
    }
}

fn is_valid_session_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Same-origin CSRF / CSWSH guard for `POST /session/*` and `/ws/flight`.
/// Allows non-browser requests without an `Origin` header; when `Origin` is present,
/// verifies it matches either `ALLOWED_ORIGIN` or the request's `Host` header.
pub(crate) fn is_allowed_origin(headers: &HeaderMap) -> bool {
    let Some(origin_raw) = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()) else {
        return true;
    };
    if let Ok(allowed) = std::env::var("ALLOWED_ORIGIN")
        && !allowed.trim().is_empty()
    {
        return allowed
            .split(',')
            .any(|a| a.trim().eq_ignore_ascii_case(origin_raw.trim()));
    }
    let Some(host_raw) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let origin_host = origin_raw
        .strip_prefix("http://")
        .or_else(|| origin_raw.strip_prefix("https://"))
        .unwrap_or("")
        .split('/')
        .next()
        .unwrap_or("");
    !origin_host.is_empty() && origin_host.eq_ignore_ascii_case(host_raw.trim())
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
    let is_prod = std::env::var("APP_ENV")
        .map(|v| v.eq_ignore_ascii_case("production"))
        .unwrap_or(false);
    let secret = match std::env::var("TICKET_SECRET") {
        Ok(s) if !s.trim().is_empty() => s,
        _ if is_prod => anyhow::bail!("TICKET_SECRET must be set when APP_ENV=production"),
        _ => "dev-only-secret".into(),
    };
    if is_prod && secret == "dev-only-secret" {
        anyhow::bail!("refusing to run in production with default dev-only-secret");
    }
    let data_dir = std::env::var("DATA_DIR").unwrap_or_else(|_| ".".into());
    let bind_addr = std::env::var("BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:3000".into());
    let idle_ttl_secs: u64 = std::env::var("SESSION_IDLE_TTL_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_SESSION_IDLE_TTL_SECS);
    let idle_ttl = Duration::from_secs(idle_ttl_secs.max(1));

    let catalog = DataCatalog::new(&data_dir);
    let df_engine = DataFusionEngine::new(&data_dir);
    let use_datafusion_paged = std::env::var("QUERY_ENGINE")
        .map(|v| v.eq_ignore_ascii_case("datafusion"))
        .unwrap_or(false);

    let query_timeout_secs: u64 = std::env::var("QUERY_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(30);
    let query_timeout = Duration::from_secs(query_timeout_secs.max(1));

    let flight_channel = match std::env::var("FLIGHT_ADDR") {
        Ok(addr) if !addr.trim().is_empty() => {
            let trimmed = addr.trim();
            let ch = connect_flight_channel(trimmed, query_timeout)?;
            Some(ch)
        }
        _ => {
            println!(
                "FLIGHT_ADDR not set; streaming generic Arrow IPC from DATA_DIR={}",
                catalog.data_dir().display()
            );
            None
        }
    };

    let replay = std::env::var("DEV_REPLAY_FILE")
        .ok()
        .filter(|p| !p.trim().is_empty())
        .map(|path| {
            println!("[dev-replay] recording & replaying sessions via {path}");
            Arc::new(ReplayLog::open(path))
        });

    let audit_path = std::env::var("AUDIT_LOG_FILE").ok();
    let audit = AuditLogger::open(audit_path.as_deref())?;
    if let Some(p) = audit.path_label() {
        println!("[audit] writing structured Cedar JSONL audit trail to {p}");
    }

    let cedar_path = std::env::var("CEDAR_POLICY_FILE").ok();
    let authz = CedarAuthorizer::load_with_audit(cedar_path.as_deref(), audit)?;
    println!(
        "[cedar] loaded {} policies from {} (partial-eval RLS enabled)",
        authz.policy_count(),
        authz.source_label()
    );

    let session_secret = Arc::new(secret.clone().into_bytes());
    let authn = JwtAuthenticator::from_env()?;
    let oidc = OidcClient::from_env(session_secret.clone(), is_prod)?;
    println!(
        "[authn] mode={} oidc_pkce={}",
        authn.mode_label(),
        oidc.is_some()
    );

    let security = SecurityConfig::from_env(is_prod);

    let state = AppState {
        sessions: Arc::new(RwLock::new(HashMap::new())),
        signer: TicketSigner::new(secret),
        authn,
        oidc,
        is_prod,
        security: security.clone(),
        query_timeout,
        authz,
        session_secret,
        flight_channel,
        catalog,
        df_engine,
        use_datafusion_paged,
        live_feed: LiveFeed::new(),
        replay,
        started_at: Instant::now(),
    };

    // Background sweeper to evict disconnected, idle sessions and reclaim SSE ring buffers
    // + drop opaque Roc Box(Model) allocations via `roc_drop_model`.
    let sweeper_state = state.clone();
    let sweep_interval = Duration::from_secs((idle_ttl_secs / 2).clamp(1, 30));
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(sweep_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            let _ = sweeper_state.evict_idle_sessions(idle_ttl).await;
        }
    });

    // Live Cedar policy hot-reload watcher: checks `.cedar` mtime/length every 500 ms and
    // pushes updated capabilities + fresh tickets to all open SSE tabs with zero restart.
    // Tracks `reload_count()` so even reloads triggered on a request thread still fan out SSE updates.
    let cedar_watch_state = state.clone();
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(500));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut last_seen_reload = cedar_watch_state.authz.reload_count();
        loop {
            ticker.tick().await;
            let _ = cedar_watch_state.authz.reload_if_changed();
            let curr_reload = cedar_watch_state.authz.reload_count();
            if curr_reload != last_seen_reload {
                last_seen_reload = curr_reload;
                let active_ids: Vec<String> = cedar_watch_state
                    .sessions
                    .read()
                    .await
                    .keys()
                    .cloned()
                    .collect();
                for sid in active_ids {
                    let _ = run_http_action_with_boot(
                        &cedar_watch_state,
                        &sid,
                        "/sync-caps",
                        "{}",
                        "",
                        None,
                    )
                    .await;
                }
            }
        }
    });

    let shutdown_state = state.clone();
    let app = Router::new()
        .route("/", get(serve_index))
        .route("/index.html", get(serve_index))
        .route("/docs", get(serve_docs))
        .route("/docs.html", get(serve_docs))
        .route("/login", get(oidc_login))
        .route("/auth/callback", get(oidc_callback))
        .route("/logout", get(oidc_logout))
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/openapi.json", get(openapi_spec))
        .route("/metrics", get(metrics))
        .route("/metrics/prometheus", get(metrics_prometheus))
        .route("/audit/recent", get(audit_recent))
        .route("/api/version", get(api_version))
        .route("/api/datasets", get(api_datasets))
        .route("/api/schema", get(api_schema))
        .route("/api/query", post(api_query))
        .route("/api/cedar/policies", get(api_cedar_policies))
        .route("/api/cedar/matrix", get(api_cedar_matrix))
        .route("/api/cedar/check", post(api_cedar_check))
        .route("/api/cedar/validate", post(api_cedar_validate))
        .route("/api/cedar/reload", post(api_cedar_reload))
        .route("/export", get(export_filtered))
        .route("/session/{id}/stream", get(sse_stream))
        .route("/session/{id}/action/{*path}", any(handle_action))
        .route("/ws/flight", get(flight_ws::ws_flight_handler))
        .fallback_service(ServeDir::new("static"))
        .layer(DefaultBodyLimit::max(512 * 1024))
        .layer(CompressionLayer::new())
        .layer(axum::middleware::from_fn_with_state(
            security,
            security_headers_middleware,
        ))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&bind_addr).await?;
    println!("Listening on http://{bind_addr}");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    // Explicitly drain all remaining sessions so every opaque Roc `Box(Model)` invokes
    // `roc_drop_model` cleanly before process exit.
    let dropped = {
        let mut map = shutdown_state.sessions.write().await;
        let n = map.len();
        map.clear();
        n
    };
    println!("[shutdown] drained server cleanly ({dropped} Roc TEA sessions released)");
    Ok(())
}

fn connect_flight_channel(addr: &str, query_timeout: Duration) -> anyhow::Result<Channel> {
    use anyhow::Context as _;
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};

    let mut ep = Endpoint::from_shared(addr.to_owned())?
        .connect_timeout(Duration::from_secs(5))
        .timeout(query_timeout)
        .tcp_keepalive(Some(Duration::from_secs(30)))
        .http2_keep_alive_interval(Duration::from_secs(30))
        .keep_alive_while_idle(true);
    let ca_path = std::env::var("FLIGHT_TLS_CA_CERT")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let domain_override = std::env::var("FLIGHT_TLS_DOMAIN")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let client_cert = std::env::var("FLIGHT_TLS_CLIENT_CERT")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let client_key = std::env::var("FLIGHT_TLS_CLIENT_KEY")
        .ok()
        .filter(|s| !s.trim().is_empty());

    let wants_tls = addr.starts_with("https://")
        || ca_path.is_some()
        || client_cert.is_some()
        || client_key.is_some();

    if wants_tls {
        let mut tls = ClientTlsConfig::new();
        if let Some(ca) = &ca_path {
            let pem = std::fs::read(ca)
                .with_context(|| format!("failed to read FLIGHT_TLS_CA_CERT={ca}"))?;
            tls = tls.ca_certificate(Certificate::from_pem(pem));
        } else {
            tls = tls.with_webpki_roots();
        }
        if let Some(domain) = &domain_override {
            tls = tls.domain_name(domain.clone());
        }
        let mtls = match (&client_cert, &client_key) {
            (Some(cert_p), Some(key_p)) => {
                let cert_pem = std::fs::read(cert_p)
                    .with_context(|| format!("failed to read FLIGHT_TLS_CLIENT_CERT={cert_p}"))?;
                let key_pem = std::fs::read(key_p)
                    .with_context(|| format!("failed to read FLIGHT_TLS_CLIENT_KEY={key_p}"))?;
                tls = tls.identity(Identity::from_pem(cert_pem, key_pem));
                true
            }
            (None, None) => false,
            _ => anyhow::bail!(
                "both FLIGHT_TLS_CLIENT_CERT and FLIGHT_TLS_CLIENT_KEY must be set for mTLS"
            ),
        };
        ep = ep.tls_config(tls)?;
        println!(
            "Connecting to Arrow Flight server at {addr} ({}, auto-reconnect enabled)",
            if mtls { "mTLS" } else { "TLS" }
        );
    } else {
        println!("Connecting to Arrow Flight server at {addr} (auto-reconnect enabled)");
    }
    Ok(ep.connect_lazy())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => println!("[shutdown] received SIGINT, draining connections..."),
        () = terminate => println!("[shutdown] received SIGTERM, draining connections..."),
    }
}

/// Serves `static/index.html` with a freshly minted per-tab session ID injected into
/// `__SESSION_ID__` so every open browser tab gets an isolated TEA session.
/// When OIDC PKCE login is configured and the request is unauthenticated, redirects to `/login`.
async fn serve_index(
    State(app): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> impl IntoResponse {
    if app.oidc.is_some() && app.authn.authenticate(&headers, "").await.is_err() {
        let next = match raw_query {
            Some(q) if !q.is_empty() => format!("/?{q}"),
            _ => "/".to_owned(),
        };
        let target = format!("/login?next={}", authn::percent_encode_component(&next));
        return Redirect::temporary(&target).into_response();
    }
    let template = match tokio::fs::read_to_string("static/index.html").await {
        Ok(html) => html,
        Err(err) => {
            eprintln!("failed to read static/index.html: {err}");
            return (StatusCode::INTERNAL_SERVER_ERROR, "Missing static/index.html").into_response();
        }
    };
    let session_id = app.mint_session_id();
    let rendered = template.replace("__SESSION_ID__", &session_id);
    AxumHtml(rendered).into_response()
}

#[derive(serde::Deserialize)]
struct LoginQuery {
    #[serde(default)]
    next: Option<String>,
}

async fn serve_docs() -> Result<AxumHtml<String>, StatusCode> {
    let html = tokio::fs::read_to_string("static/docs.html")
        .await
        .map_err(|_| StatusCode::NOT_FOUND)?;
    Ok(AxumHtml(html))
}

async fn oidc_login(
    State(app): State<AppState>,
    Query(q): Query<LoginQuery>,
) -> Result<impl IntoResponse, StatusCode> {
    let oidc = app.oidc.as_ref().ok_or(StatusCode::NOT_FOUND)?;
    let (auth_url, tx_cookie) = oidc
        .start_login(q.next.as_deref())
        .await
        .map_err(|err| {
            eprintln!("[oidc] login start failed: {err:#}");
            StatusCode::BAD_GATEWAY
        })?;
    let mut headers = HeaderMap::new();
    if let Ok(val) = HeaderValue::from_str(&tx_cookie) {
        headers.append(header::SET_COOKIE, val);
    }
    Ok((headers, Redirect::temporary(&auth_url)))
}

#[derive(serde::Deserialize)]
struct CallbackQuery {
    #[serde(default)]
    code: String,
    #[serde(default)]
    state: String,
}

async fn oidc_callback(
    State(app): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<CallbackQuery>,
) -> Result<impl IntoResponse, StatusCode> {
    let oidc = app.oidc.as_ref().ok_or(StatusCode::NOT_FOUND)?;
    let (return_to, auth_cookie, clear_tx, principal) = oidc
        .finish_callback(&headers, &q.code, &q.state, &app.authn)
        .await?;
    println!(
        "[oidc] signed in principal={} role={}",
        principal.subject, principal.role
    );
    let mut out_headers = HeaderMap::new();
    if let Ok(val) = HeaderValue::from_str(&auth_cookie) {
        out_headers.append(header::SET_COOKIE, val);
    }
    if let Ok(val) = HeaderValue::from_str(&clear_tx) {
        out_headers.append(header::SET_COOKIE, val);
    }
    Ok((out_headers, Redirect::temporary(&return_to)))
}

async fn oidc_logout(State(app): State<AppState>) -> impl IntoResponse {
    let mut out_headers = HeaderMap::new();
    let target = if let Some(oidc) = &app.oidc {
        let (target, clear_auth, clear_tx) = oidc.logout_redirect().await;
        if let Ok(val) = HeaderValue::from_str(&clear_auth) {
            out_headers.append(header::SET_COOKIE, val);
        }
        if let Ok(val) = HeaderValue::from_str(&clear_tx) {
            out_headers.append(header::SET_COOKIE, val);
        }
        target
    } else {
        let clear_auth = clear_auth_cookie_header(app.authn.cookie_name(), app.is_prod);
        if let Ok(val) = HeaderValue::from_str(&clear_auth) {
            out_headers.append(header::SET_COOKIE, val);
        }
        "/".to_owned()
    };
    (out_headers, Redirect::temporary(&target))
}

async fn sse_stream(
    State(app): State<AppState>,
    headers: HeaderMap,
    Path(session_id): Path<String>,
    RawQuery(raw_query): RawQuery,
) -> Result<Sse<impl Stream<Item = Result<SseEvent, Infallible>>>, StatusCode> {
    if !is_valid_session_id(&session_id) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let query_clone = raw_query.unwrap_or_default();
    let principal = app.authn.authenticate(&headers, &query_clone).await?;

    let session = app.get_or_create_session(&session_id).await;
    let rx = session.sse_tx.subscribe();

    let app_clone = app.clone();
    let sid_clone = session_id.clone();
    tokio::spawn(async move {
        let _ = run_http_action_with_boot(
            &app_clone,
            &sid_clone,
            "/init",
            "{}",
            &query_clone,
            Some(principal),
        )
        .await;
    });

    let stream = BroadcastStream::new(rx).filter_map(|res| res.ok().map(Ok));
    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

fn build_openapi_spec() -> serde_json::Value {
    serde_json::json!({
        "openapi": "3.1.0",
        "info": {
            "title": "roc-axum-arrow API",
            "version": "2.8.0",
            "description": "Schema-agnostic financial data explorer combining Roc 0.1.0 TEA, Axum 0.8, Apache Arrow IPC/Flight, DataFusion 46, and AWS Cedar 4.15 (RBAC + RLS + CLS)."
        },
        "paths": {
            "/docs": { "get": { "summary": "Air-gapped interactive OpenAPI 3.1 reference and live SQL console", "responses": { "200": { "description": "Interactive HTML documentation" } } } },
            "/healthz": { "get": { "summary": "Kubernetes liveness probe", "responses": { "200": { "description": "Process alive" } } } },
            "/readyz": { "get": { "summary": "Kubernetes readiness probe (Cedar + Arrow Flight gRPC connectivity)", "responses": { "200": { "description": "Ready" }, "503": { "description": "Upstream Arrow Flight unreachable" } } } },
            "/api/version": { "get": { "summary": "Runtime build version, uptime, and engine metadata", "responses": { "200": { "description": "Version metadata JSON" } } } },
            "/metrics": { "get": { "summary": "JSON runtime/Cedar/cache/latency metrics (or Prometheus text when Accept: text/plain)", "responses": { "200": { "description": "Metrics snapshot" } } } },
            "/metrics/prometheus": { "get": { "summary": "Prometheus 0.0.4 exposition metrics (including query latency histogram)", "responses": { "200": { "description": "Prometheus metrics text" } } } },
            "/api/datasets": { "get": { "summary": "Cedar-authorized dynamic DATA_DIR dataset catalog discovery (Parquet/CSV format, byte size, SQL alias, RLS/CLS metadata)", "responses": { "200": { "description": "Authorized dataset list" }, "401": { "description": "Unauthenticated" } } } },
            "/api/schema": { "get": { "summary": "Cedar-scoped SQL table & column schema introspection (Action::SqlQuery)", "responses": { "200": { "description": "Authorized tables & columns" }, "401": { "description": "Unauthenticated" }, "403": { "description": "Denied by Cedar" } } } },
            "/api/query": { "post": { "summary": "Stateless authenticated Read-Only DataFusion/Flight SQL API (JSON, NDJSON, CSV, Parquet, or zero-copy Arrow IPC stream) with per-table Cedar RLS + CLS views", "parameters": [{ "name": "format", "in": "query", "schema": { "type": "string", "enum": ["json", "ndjson", "csv", "parquet", "arrow"], "default": "json" } }, { "name": "limit", "in": "query", "schema": { "type": "integer", "default": 1000, "maximum": 50000 } }, { "name": "explain", "in": "query", "schema": { "type": "boolean", "default": false } }], "responses": { "200": { "description": "Query result rows or Arrow IPC stream" }, "400": { "description": "Invalid/write SQL" }, "401": { "description": "Unauthenticated" }, "403": { "description": "Denied by Cedar" }, "408": { "description": "Query timeout" }, "429": { "description": "Rate limit exceeded" } } } },
            "/api/cedar/policies": { "get": { "summary": "Admin-only inspection of the active AWS Cedar policy set source (Action::ViewAudit)", "responses": { "200": { "description": "Active policy metadata and source text" }, "403": { "description": "Denied by Cedar" } } } },
            "/api/cedar/matrix": { "get": { "summary": "Admin-only live RBAC x RLS x CLS compliance matrix across all discovered DATA_DIR datasets (Action::ViewAudit)", "responses": { "200": { "description": "Full role x dataset governance matrix" }, "403": { "description": "Denied by Cedar" } } } },
            "/api/cedar/check": { "post": { "summary": "Admin-only AWS Cedar policy dry-run simulator (Action::ViewAudit)", "responses": { "200": { "description": "Decision, RLS predicates, CLS denied columns, and capabilities" }, "403": { "description": "Denied by Cedar" } } } },
            "/api/cedar/validate": { "post": { "summary": "Admin-only AWS Cedar policy syntax validator & role permissions preview matrix (Action::ViewAudit)", "responses": { "200": { "description": "Candidate policy valid + preview matrix" }, "400": { "description": "Syntax error in candidate Cedar policy" }, "403": { "description": "Denied by Cedar" } } } },
            "/api/cedar/reload": { "post": { "summary": "Admin-only immediate AWS Cedar policy file reload & SSE capability fanout (Action::ViewAudit)", "responses": { "200": { "description": "Reload outcome and active policy count" }, "403": { "description": "Denied by Cedar" } } } },
            "/audit/recent": { "get": { "summary": "Recent Cedar authorization decisions from live ring buffer (Action::ViewAudit)", "parameters": [{ "name": "limit", "in": "query", "schema": { "type": "integer", "default": 100, "maximum": 1000 } }], "responses": { "200": { "description": "Audit events JSON" }, "403": { "description": "Denied by Cedar" } } } },
            "/export": { "get": { "summary": "Ticket-authenticated + Cedar-authorized CSV, Zstd Parquet, or Arrow IPC stream export", "parameters": [{ "name": "ticket", "in": "query", "required": true, "schema": { "type": "string" } }, { "name": "format", "in": "query", "schema": { "type": "string", "enum": ["csv", "parquet", "arrow"] } }], "responses": { "200": { "description": "Exported CSV/Parquet/Arrow IPC bytes" }, "401": { "description": "Invalid/expired HMAC ticket" }, "403": { "description": "Denied by Cedar" }, "408": { "description": "Query timeout" }, "429": { "description": "Rate limit exceeded" } } } },
            "/ws/flight": { "get": { "summary": "Pre-upgrade HMAC + Cedar authenticated Binary Arrow IPC WebSocket (mode=paged|aggregate|summary|stream)", "parameters": [{ "name": "ticket", "in": "query", "required": true, "schema": { "type": "string" } }, { "name": "mode", "in": "query", "schema": { "type": "string", "enum": ["paged", "aggregate", "summary", "stream"] } }, { "name": "live", "in": "query", "schema": { "type": "boolean" } }], "responses": { "101": { "description": "WebSocket upgraded" }, "401": { "description": "Invalid/expired ticket" }, "403": { "description": "Origin or Cedar policy denied" } } } },
            "/login": { "get": { "summary": "Initiates OIDC Authorization Code + PKCE (S256) login redirect", "responses": { "307": { "description": "Redirect to IdP" }, "404": { "description": "OIDC not configured" } } } },
            "/auth/callback": { "get": { "summary": "Completes OIDC PKCE callback and sets HttpOnly auth_token cookie", "responses": { "307": { "description": "Signed in redirect" }, "401": { "description": "State/PKCE/JWT verification failed" } } } },
            "/logout": { "get": { "summary": "Clears auth cookies and redirects to IdP end_session_endpoint or /", "responses": { "307": { "description": "Signed out redirect" } } } },
            "/session/{id}/stream": { "get": { "summary": "Per-tab Datastar SSE stream", "responses": { "200": { "description": "text/event-stream" } } } },
            "/session/{id}/action/{path}": { "post": { "summary": "Dispatches a pure-Roc TEA action for an isolated browser tab session", "responses": { "204": { "description": "Action applied; SSE patches fanned out" } } } }
        }
    })
}

const OPENAPI_ETAG: &str = "\"openapi-2.8.0\"";

async fn openapi_spec(headers: HeaderMap) -> impl IntoResponse {
    if headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.trim() == OPENAPI_ETAG)
    {
        return (
            StatusCode::NOT_MODIFIED,
            [(header::ETAG, OPENAPI_ETAG)],
        )
            .into_response();
    }
    (
        [
            (header::ETAG, OPENAPI_ETAG),
            (header::CACHE_CONTROL, "public, max-age=300"),
        ],
        Json(build_openapi_spec()),
    )
        .into_response()
}

async fn healthz() -> impl IntoResponse {
    Json(serde_json::json!({ "status": "ok" }))
}

/// Runtime build version, uptime, and engine metadata (`GET /api/version`).
async fn api_version(State(app): State<AppState>) -> impl IntoResponse {
    Json(serde_json::json!({
        "name": "roc-axum-arrow",
        "version": "2.8.0",
        "uptime_secs": app.started_at.elapsed().as_secs(),
        "flight_enabled": app.flight_channel.is_some(),
        "authn_mode": app.authn.mode_label(),
        "authz_engine": "cedar-4.15",
        "cedar_policies": app.authz.policy_count(),
        "query_engine": if app.use_datafusion_paged { "datafusion" } else { "hybrid_datafusion_fast" },
    }))
}

/// Kubernetes readiness probe (`GET /readyz`):
/// Verifies Cedar policies are loaded and, when `FLIGHT_ADDR` is configured, confirms live
/// connectivity to the Arrow Flight gRPC server (returning `503 Service Unavailable` if unreachable).
async fn readyz(State(app): State<AppState>) -> impl IntoResponse {
    let policies = app.authz.policy_count();
    if policies == 0 {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "status": "not_ready",
                "reason": "no_cedar_policies",
            })),
        );
    }
    if let Some(ch) = app.flight_channel.clone() {
        let probe = tokio::time::timeout(Duration::from_secs(2), async move {
            let mut client = arrow_flight::FlightClient::new(ch);
            let mut stream = client.list_flights(Vec::<u8>::new()).await?;
            futures_util::TryStreamExt::try_next(&mut stream).await?;
            Ok::<(), anyhow::Error>(())
        })
        .await;
        return match probe {
            Ok(Ok(())) => (
                StatusCode::OK,
                Json(serde_json::json!({
                    "status": "ready",
                    "flight": "connected",
                    "cedar_policies": policies,
                })),
            ),
            _ => (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({
                    "status": "not_ready",
                    "flight": "unreachable",
                    "cedar_policies": policies,
                })),
            ),
        };
    }
    (
        StatusCode::OK,
        Json(serde_json::json!({
            "status": "ready",
            "flight": "embedded",
            "cedar_policies": policies,
        })),
    )
}

async fn render_prometheus_text(app: &AppState) -> String {
    let _ = app.authz.reload_if_changed();
    let active_sessions = app.sessions.read().await.len();
    let cached_datasets = app.catalog.cached_dataset_count();
    let (query_cache_entries, query_cache_hits, query_cache_misses) =
        app.catalog.query_cache_stats();
    let live_subscribers = app.live_feed.active_subscriber_count();
    let audit = app.authz.audit_stats();
    let flight_enabled = usize::from(app.flight_channel.is_some());
    let lat = app.security.query_latency.snapshot();
    let http_m = app.security.http_metrics.snapshot();

    let mut out = format!(
        concat!(
            "# HELP roc_arrow_active_sessions Active isolated TEA browser sessions.\n",
            "# TYPE roc_arrow_active_sessions gauge\n",
            "roc_arrow_active_sessions {active_sessions}\n",
            "# HELP roc_arrow_cached_datasets Datasets cached in DataCatalog.\n",
            "# TYPE roc_arrow_cached_datasets gauge\n",
            "roc_arrow_cached_datasets {cached_datasets}\n",
            "# HELP roc_arrow_query_cache_entries Current entries in bounded QueryCache.\n",
            "# TYPE roc_arrow_query_cache_entries gauge\n",
            "roc_arrow_query_cache_entries {query_cache_entries}\n",
            "# HELP roc_arrow_query_cache_hits_total Total QueryCache hits.\n",
            "# TYPE roc_arrow_query_cache_hits_total counter\n",
            "roc_arrow_query_cache_hits_total {query_cache_hits}\n",
            "# HELP roc_arrow_query_cache_misses_total Total QueryCache misses.\n",
            "# TYPE roc_arrow_query_cache_misses_total counter\n",
            "roc_arrow_query_cache_misses_total {query_cache_misses}\n",
            "# HELP roc_arrow_live_subscribers Active live CDC subscribers.\n",
            "# TYPE roc_arrow_live_subscribers gauge\n",
            "roc_arrow_live_subscribers {live_subscribers}\n",
            "# HELP roc_arrow_cedar_policies Active AWS Cedar authorization policies.\n",
            "# TYPE roc_arrow_cedar_policies gauge\n",
            "roc_arrow_cedar_policies {cedar_policies}\n",
            "# HELP roc_arrow_cedar_reloads_total Successful Cedar live policy hot-reloads.\n",
            "# TYPE roc_arrow_cedar_reloads_total counter\n",
            "roc_arrow_cedar_reloads_total {cedar_reloads}\n",
            "# HELP roc_arrow_audit_decisions_total Cedar authorization decisions by outcome.\n",
            "# TYPE roc_arrow_audit_decisions_total counter\n",
            "roc_arrow_audit_decisions_total{{decision=\"allow\"}} {allow}\n",
            "roc_arrow_audit_decisions_total{{decision=\"allow_rls\"}} {allow_rls}\n",
            "roc_arrow_audit_decisions_total{{decision=\"deny\"}} {deny}\n",
            "# HELP roc_arrow_flight_enabled Whether external Arrow Flight gRPC (FLIGHT_ADDR) is active.\n",
            "# TYPE roc_arrow_flight_enabled gauge\n",
            "roc_arrow_flight_enabled {flight_enabled}\n",
            "# HELP roc_arrow_rate_limited_total Total HTTP requests rejected with 429 Too Many Requests.\n",
            "# TYPE roc_arrow_rate_limited_total counter\n",
            "roc_arrow_rate_limited_total {rate_limited}\n",
            "# HELP roc_arrow_active_ws_connections Active authenticated /ws/flight WebSocket connections.\n",
            "# TYPE roc_arrow_active_ws_connections gauge\n",
            "roc_arrow_active_ws_connections {active_ws}\n",
            "# HELP roc_arrow_http_requests_total Total HTTP responses by status class.\n",
            "# TYPE roc_arrow_http_requests_total counter\n",
            "roc_arrow_http_requests_total{{status_class=\"2xx\"}} {http_2xx}\n",
            "roc_arrow_http_requests_total{{status_class=\"3xx\"}} {http_3xx}\n",
            "roc_arrow_http_requests_total{{status_class=\"4xx\"}} {http_4xx}\n",
            "roc_arrow_http_requests_total{{status_class=\"5xx\"}} {http_5xx}\n",
            "# HELP roc_arrow_query_duration_ms End-to-end REST SQL and export execution latency in milliseconds.\n",
            "# TYPE roc_arrow_query_duration_ms histogram\n",
        ),
        active_sessions = active_sessions,
        cached_datasets = cached_datasets,
        query_cache_entries = query_cache_entries,
        query_cache_hits = query_cache_hits,
        query_cache_misses = query_cache_misses,
        live_subscribers = live_subscribers,
        cedar_policies = app.authz.policy_count(),
        cedar_reloads = app.authz.reload_count(),
        allow = audit.allow_total,
        allow_rls = audit.allow_rls_total,
        deny = audit.deny_total,
        flight_enabled = flight_enabled,
        rate_limited = app.security.total_rate_limited(),
        active_ws = http_m.active_ws,
        http_2xx = http_m.status_2xx,
        http_3xx = http_m.status_3xx,
        http_4xx = http_m.status_4xx,
        http_5xx = http_m.status_5xx,
    );
    use std::fmt::Write as _;
    for (bound, c) in lat.bounds_ms.iter().zip(lat.cumulative_counts.iter()) {
        let _ = writeln!(
            &mut out,
            "roc_arrow_query_duration_ms_bucket{{le=\"{bound}\"}} {c}"
        );
    }
    let inf_count = lat.cumulative_counts.last().copied().unwrap_or(0);
    let _ = writeln!(
        &mut out,
        "roc_arrow_query_duration_ms_bucket{{le=\"+Inf\"}} {inf_count}"
    );
    let _ = writeln!(&mut out, "roc_arrow_query_duration_ms_sum {:.3}", lat.sum_ms);
    let _ = writeln!(&mut out, "roc_arrow_query_duration_ms_count {}", lat.count);
    out
}

async fn metrics_prometheus(State(app): State<AppState>) -> impl IntoResponse {
    let body = render_prometheus_text(&app).await;
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
}

async fn metrics(State(app): State<AppState>, headers: HeaderMap) -> impl IntoResponse {
    let wants_prom = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|a| a.contains("text/plain") || a.contains("openmetrics"));
    if wants_prom {
        let body = render_prometheus_text(&app).await;
        return (
            [(
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            )],
            body,
        )
            .into_response();
    }

    let _ = app.authz.reload_if_changed();
    let active_sessions = app.sessions.read().await.len();
    let cached_datasets = app.catalog.cached_dataset_count();
    let (query_cache_entries, query_cache_hits, query_cache_misses) =
        app.catalog.query_cache_stats();
    let live_subscribers = app.live_feed.active_subscriber_count();
    let audit_stats = app.authz.audit_stats();

    Json(serde_json::json!({
        "active_sessions": active_sessions,
        "cached_datasets": cached_datasets,
        "query_cache_entries": query_cache_entries,
        "query_cache_hits": query_cache_hits,
        "query_cache_misses": query_cache_misses,
        "live_subscribers": live_subscribers,
        "query_engine": if app.use_datafusion_paged { "datafusion" } else { "hybrid_datafusion_fast" },
        "authn_mode": app.authn.mode_label(),
        "oidc_pkce_enabled": app.oidc.is_some(),
        "authz_engine": "cedar-4.15",
        "cedar_policies": app.authz.policy_count(),
        "cedar_source": app.authz.source_label(),
        "cedar_reloads": app.authz.reload_count(),
        "audit_allow_total": audit_stats.allow_total,
        "audit_allow_rls_total": audit_stats.allow_rls_total,
        "audit_deny_total": audit_stats.deny_total,
        "audit_log_file": app.authz.audit_log_path(),
        "rate_limited_total": app.security.total_rate_limited(),
        "query_timeout_secs": app.query_timeout.as_secs(),
        "query_latency_ms": app.security.query_latency.snapshot(),
        "http_metrics": app.security.http_metrics.snapshot(),
    }))
    .into_response()
}

#[derive(serde::Deserialize)]
struct AuditRecentQuery {
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    format: Option<String>,
}

/// Cedar-authorized (`Action::"ViewAudit"`) recent audit log endpoint (`GET /audit/recent?limit=100&format=json|jsonl`).
async fn audit_recent(
    State(app): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
    Query(q): Query<AuditRecentQuery>,
) -> Result<axum::response::Response, StatusCode> {
    let query_str = raw_query.unwrap_or_default();
    let principal = app.authn.authenticate(&headers, &query_str).await?;
    let decision = app.authz.authorize_principal(
        &principal.subject,
        &principal.role,
        AuthzAction::ViewAudit,
        "__audit__",
        AuditMode::Record,
    );
    if !decision.is_allowed() {
        return Err(StatusCode::FORBIDDEN);
    }
    let limit = q.limit.unwrap_or(100);
    let events = app.authz.recent_audit_events(limit);
    let wants_jsonl = q
        .format
        .as_deref()
        .is_some_and(|f| matches!(f.to_ascii_lowercase().as_str(), "jsonl" | "ndjson"));
    if wants_jsonl {
        let mut out = String::new();
        for ev in events {
            if let Ok(line) = serde_json::to_string(&ev) {
                out.push_str(&line);
                out.push('\n');
            }
        }
        return Ok((
            [(header::CONTENT_TYPE, "application/x-ndjson; charset=utf-8")],
            out,
        )
            .into_response());
    }
    Ok(Json(serde_json::json!({
        "stats": app.authz.audit_stats(),
        "events": events,
    }))
    .into_response())
}

/// Cedar-authorized dynamic dataset catalog discovery (`GET /api/datasets`).
/// Lists only `DATA_DIR` datasets the authenticated principal is permitted to `Query`,
/// along with storage format (Parquet/CSV), byte size, SQL alias, RLS predicates, and CLS hidden columns.
async fn api_datasets(
    State(app): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> Result<impl IntoResponse, StatusCode> {
    let query_str = raw_query.unwrap_or_default();
    let principal = app.authn.authenticate(&headers, &query_str).await?;
    let discovered = app
        .catalog
        .list_datasets()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let mut visible = Vec::with_capacity(discovered.len());
    for d in discovered {
        let decision = app.authz.authorize_principal(
            &principal.subject,
            &principal.role,
            AuthzAction::Query,
            &d.dataset,
            AuditMode::Skip,
        );
        let rls_predicates = match decision {
            crate::authz::AuthzDecision::Deny => continue,
            crate::authz::AuthzDecision::AllowUnrestricted => Vec::new(),
            crate::authz::AuthzDecision::AllowWithRls(preds) => preds,
        };
        let caps = app.authz.capabilities_for_principal(
            &principal.subject,
            &principal.role,
            &d.dataset,
        );
        let denied_columns = app
            .authz
            .denied_columns_partial(&principal.subject, &principal.role, &d.dataset)
            .unwrap_or_default();
        visible.push(serde_json::json!({
            "dataset": d.dataset,
            "alias": d.alias,
            "format": d.format,
            "size_bytes": d.size_bytes,
            "can_export": caps.can_export,
            "can_live_tape": caps.can_live_tape,
            "rls_predicates": rls_predicates,
            "denied_columns": denied_columns,
        }));
    }

    Ok(Json(serde_json::json!({
        "principal": principal.subject,
        "role": principal.role,
        "datasets": visible,
    })))
}

/// Cedar-scoped schema introspection endpoint (`GET /api/schema`).
/// Requires `Action::"SqlQuery"` (`403 Forbidden` for unauthorized roles) and returns only the
/// tables and columns visible to the authenticated principal after Cedar RLS + CLS enforcement.
async fn api_schema(
    State(app): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> Result<impl IntoResponse, StatusCode> {
    let query_str = raw_query.unwrap_or_default();
    let principal = app.authn.authenticate(&headers, &query_str).await?;
    let decision = app.authz.authorize_principal(
        &principal.subject,
        &principal.role,
        AuthzAction::SqlQuery,
        datafusion_engine::SQL_WORKBENCH_DATASET,
        AuditMode::Record,
    );
    if !decision.is_allowed() {
        return Err(StatusCode::FORBIDDEN);
    }
    let tables = app.catalog.sql_logical_tables();
    let scopes = app
        .authz
        .sql_table_scopes_for_tables(&principal.subject, &principal.role, &tables);
    let audit_tbl = if app.authz.can_view_audit(&principal.subject, &principal.role) {
        app.authz.audit_record_batch().ok()
    } else {
        None
    };
    let tables = app
        .df_engine
        .introspect_scoped_schema(&app.catalog, &scopes, audit_tbl)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(Json(serde_json::json!({
        "principal": principal.subject,
        "role": principal.role,
        "tables": tables,
    })))
}

#[derive(serde::Deserialize)]
struct ApiQueryParams {
    #[serde(default)]
    format: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    explain: Option<bool>,
}

#[derive(serde::Deserialize)]
struct ApiQueryBody {
    sql: String,
}

fn resolve_query_format(param: Option<&str>, headers: &HeaderMap) -> &'static str {
    if let Some(raw) = param.map(str::trim).filter(|s| !s.is_empty()) {
        return match raw.to_ascii_lowercase().as_str() {
            "csv" => "csv",
            "parquet" => "parquet",
            "arrow" | "ipc" => "arrow",
            "ndjson" | "jsonl" => "ndjson",
            _ => "json",
        };
    }
    if let Some(accept) = headers.get(header::ACCEPT).and_then(|v| v.to_str().ok()) {
        let a = accept.to_ascii_lowercase();
        if a.contains("application/vnd.apache.arrow.stream") {
            return "arrow";
        }
        if a.contains("application/vnd.apache.parquet") {
            return "parquet";
        }
        if a.contains("text/csv") {
            return "csv";
        }
        if a.contains("application/x-ndjson") || a.contains("application/jsonl") {
            return "ndjson";
        }
    }
    "json"
}

fn attach_query_meta_headers(
    resp: &mut axum::response::Response,
    elapsed_ms: f64,
    row_count: usize,
    role: &str,
) {
    let h = resp.headers_mut();
    if let Ok(v) = HeaderValue::from_str(&format!("{elapsed_ms:.2}")) {
        h.insert(
            axum::http::HeaderName::from_static("x-query-elapsed-ms"),
            v,
        );
    }
    if let Ok(v) = HeaderValue::from_str(&row_count.to_string()) {
        h.insert(axum::http::HeaderName::from_static("x-row-count"), v);
    }
    if let Ok(v) = HeaderValue::from_str(role) {
        h.insert(axum::http::HeaderName::from_static("x-authz-role"), v);
    }
}

/// Stateless authenticated Read-Only DataFusion / Arrow Flight SQL API (`POST /api/query`).
/// Enforces Origin CSRF guard, rate limiting, JWT/Header AuthN, AWS Cedar `Action::"SqlQuery"`,
/// per-table Cedar RLS+CLS `ViewTable` scoping, read-only SQL validation, and `QUERY_TIMEOUT_SECS`.
/// Supports `format=json` (default), `ndjson`, `csv`, and `parquet`.
async fn api_query(
    State(app): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
    Query(q): Query<ApiQueryParams>,
    Json(body): Json<ApiQueryBody>,
) -> Result<axum::response::Response, StatusCode> {
    if !is_allowed_origin(&headers) {
        return Err(StatusCode::FORBIDDEN);
    }
    let client_key = client_key_from_headers(&headers);
    if let Err(retry_after) = app.security.export_limiter.check(&client_key) {
        return Ok(too_many_requests_response(retry_after));
    }

    let query_str = raw_query.unwrap_or_default();
    let principal = app.authn.authenticate(&headers, &query_str).await?;
    let decision = app.authz.authorize_principal(
        &principal.subject,
        &principal.role,
        AuthzAction::SqlQuery,
        datafusion_engine::SQL_WORKBENCH_DATASET,
        AuditMode::Record,
    );
    if !decision.is_allowed() {
        return Err(StatusCode::FORBIDDEN);
    }

    let raw_sql = if q.explain.unwrap_or(false) {
        let trimmed = body.sql.trim();
        if trimmed.to_ascii_lowercase().starts_with("explain ") {
            trimmed.to_owned()
        } else {
            format!("EXPLAIN {trimmed}")
        }
    } else {
        body.sql.clone()
    };

    let cleaned_sql = match datafusion_engine::validate_readonly_sql(&raw_sql) {
        Ok(s) => s,
        Err(err) => {
            return Ok((
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": format!("{err:#}") })),
            )
                .into_response());
        }
    };

    let t0 = Instant::now();
    let tables = app.catalog.sql_logical_tables();
    let scopes = app
        .authz
        .sql_table_scopes_for_tables(&principal.subject, &principal.role, &tables);
    let sql_lower = cleaned_sql.to_ascii_lowercase();
    let uses_host_virtual =
        sql_lower.contains("audit_events") || sql_lower.contains("information_schema");
    let max_rows = q.limit.unwrap_or(1_000).clamp(1, 50_000);

    let (schema, batches) = if let Some(ch) = (!uses_host_virtual)
        .then(|| app.flight_channel.clone())
        .flatten()
    {
        let filter_json = serde_json::json!({ "sql": cleaned_sql }).to_string();
        let ticket_payload = serde_json::json!({
            "session_id": "api_query",
            "principal": principal.subject,
            "role": principal.role,
            "dataset": datafusion_engine::SQL_WORKBENCH_DATASET,
            "filter": filter_json,
            "exp_unix": 0u64,
            "sql_scopes": scopes,
        });
        let ticket_bytes =
            serde_json::to_vec(&ticket_payload).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        let res = tokio::time::timeout(app.query_timeout, async move {
            let mut client = arrow_flight::FlightClient::new(ch);
            let mut stream = client
                .do_get(arrow_flight::Ticket::new(ticket_bytes))
                .await?;
            let mut schema_opt = None;
            let mut batches = Vec::new();
            while let Some(b) = futures_util::TryStreamExt::try_next(&mut stream).await? {
                if schema_opt.is_none() {
                    schema_opt = Some(b.schema());
                }
                if b.num_rows() > 0 {
                    batches.push(b);
                }
            }
            if schema_opt.is_none() {
                schema_opt = stream.schema().cloned();
            }
            Ok::<_, anyhow::Error>((schema_opt, batches))
        })
        .await
        .map_err(|_| StatusCode::REQUEST_TIMEOUT)?;
        match res {
            Ok((Some(schema), batches)) => (schema, batches),
            Ok((None, _)) => return Err(StatusCode::NO_CONTENT),
            Err(err) => {
                return Ok((
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({ "error": format!("{err:#}") })),
                )
                    .into_response());
            }
        }
    } else {
        let audit_tbl = if app.authz.can_view_audit(&principal.subject, &principal.role) {
            app.authz.audit_record_batch().ok()
        } else {
            None
        };
        let res = tokio::time::timeout(
            app.query_timeout,
            app.df_engine
                .execute_readonly_sql(&app.catalog, &cleaned_sql, &scopes, audit_tbl),
        )
        .await
        .map_err(|_| StatusCode::REQUEST_TIMEOUT)?;
        match res {
            Ok(pair) => pair,
            Err(err) => {
                return Ok((
                    StatusCode::BAD_REQUEST,
                    Json(serde_json::json!({ "error": format!("{err:#}") })),
                )
                    .into_response());
            }
        }
    };

    let elapsed = t0.elapsed();
    app.security.query_latency.observe(elapsed);
    let elapsed_ms = (elapsed.as_secs_f64() * 1000.0 * 100.0).round() / 100.0;
    let total_batch_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    let format = resolve_query_format(q.format.as_deref(), &headers);

    let (mut resp, reported_rows) = match format {
        "csv" => {
            let data = DataCatalog::export_batches_to_csv(&batches)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            (
                ([(header::CONTENT_TYPE, "text/csv; charset=utf-8")], data).into_response(),
                total_batch_rows,
            )
        }
        "parquet" => {
            let data = DataCatalog::export_batches_to_parquet(schema, &batches)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            (
                (
                    [(header::CONTENT_TYPE, "application/vnd.apache.parquet")],
                    data,
                )
                    .into_response(),
                total_batch_rows,
            )
        }
        "arrow" | "ipc" => {
            let data = DataCatalog::export_batches_to_arrow_ipc(schema, &batches)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            (
                (
                    [(header::CONTENT_TYPE, "application/vnd.apache.arrow.stream")],
                    data,
                )
                    .into_response(),
                total_batch_rows,
            )
        }
        "ndjson" => {
            let rows = DataCatalog::export_batches_to_json_rows(&schema, &batches, max_rows);
            let row_count = rows.len();
            let mut out = String::new();
            for row in rows {
                if let Ok(line) = serde_json::to_string(&row) {
                    out.push_str(&line);
                    out.push('\n');
                }
            }
            (
                (
                    [(header::CONTENT_TYPE, "application/x-ndjson; charset=utf-8")],
                    out,
                )
                    .into_response(),
                row_count,
            )
        }
        _ => {
            let cols: Vec<serde_json::Value> = schema
                .fields()
                .iter()
                .map(|f| {
                    serde_json::json!({
                        "name": f.name(),
                        "data_type": format!("{}", f.data_type()),
                    })
                })
                .collect();
            let rows = DataCatalog::export_batches_to_json_rows(&schema, &batches, max_rows);
            let row_count = rows.len();
            (
                Json(serde_json::json!({
                    "principal": principal.subject,
                    "role": principal.role,
                    "row_count": row_count,
                    "elapsed_ms": elapsed_ms,
                    "columns": cols,
                    "rows": rows,
                }))
                .into_response(),
                row_count,
            )
        }
    };
    attach_query_meta_headers(&mut resp, elapsed_ms, reported_rows, &principal.role);
    Ok(resp)
}

#[derive(serde::Deserialize)]
struct CedarCheckRequest {
    #[serde(default)]
    principal: String,
    role: String,
    action: String,
    dataset: String,
}

/// Admin-only AWS Cedar policy dry-run simulator (`POST /api/cedar/check`).
/// Gated by `Action::"ViewAudit"` (`403 Forbidden` for non-admin roles).
async fn api_cedar_check(
    State(app): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
    Json(req): Json<CedarCheckRequest>,
) -> Result<impl IntoResponse, StatusCode> {
    if !is_allowed_origin(&headers) {
        return Err(StatusCode::FORBIDDEN);
    }
    let query_str = raw_query.unwrap_or_default();
    let caller = app.authn.authenticate(&headers, &query_str).await?;
    let gate = app.authz.authorize_principal(
        &caller.subject,
        &caller.role,
        AuthzAction::ViewAudit,
        "__audit__",
        AuditMode::Record,
    );
    if !gate.is_allowed() {
        return Err(StatusCode::FORBIDDEN);
    }

    let action: AuthzAction = req.action.parse().map_err(|_| StatusCode::BAD_REQUEST)?;

    let eff_principal = if req.principal.trim().is_empty() {
        req.role.as_str()
    } else {
        req.principal.trim()
    };
    let decision = app.authz.authorize_principal(
        eff_principal,
        &req.role,
        action,
        &req.dataset,
        AuditMode::Skip,
    );
    let (decision_label, rls_predicates) = match decision {
        crate::authz::AuthzDecision::AllowUnrestricted => ("allow", Vec::new()),
        crate::authz::AuthzDecision::AllowWithRls(preds) => ("allow_rls", preds),
        crate::authz::AuthzDecision::Deny => ("deny", Vec::new()),
    };
    let denied_columns = app
        .authz
        .denied_columns_partial(eff_principal, &req.role, &req.dataset)
        .unwrap_or_default();
    let caps = app
        .authz
        .capabilities_for_principal(eff_principal, &req.role, &req.dataset);

    Ok(Json(serde_json::json!({
        "principal": eff_principal,
        "role": CedarAuthorizer::normalize_role(&req.role),
        "action": req.action,
        "dataset": req.dataset,
        "decision": decision_label,
        "rls_predicates": rls_predicates,
        "denied_columns": denied_columns,
        "capabilities": {
            "can_query": caps.can_query,
            "can_export": caps.can_export,
            "can_live_tape": caps.can_live_tape,
            "can_sql_query": caps.can_sql_query,
        }
    })))
}

#[derive(serde::Deserialize)]
struct CedarValidateRequest {
    policy: String,
}

/// Admin-only AWS Cedar policy syntax validator & permissions preview matrix (`POST /api/cedar/validate`).
/// Compiles candidate `.cedar` text strictly in-memory without mutating the active PDP or audit logs.
async fn api_cedar_validate(
    State(app): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
    Json(req): Json<CedarValidateRequest>,
) -> Result<axum::response::Response, StatusCode> {
    if !is_allowed_origin(&headers) {
        return Err(StatusCode::FORBIDDEN);
    }
    let query_str = raw_query.unwrap_or_default();
    let caller = app.authn.authenticate(&headers, &query_str).await?;
    let gate = app.authz.authorize_principal(
        &caller.subject,
        &caller.role,
        AuthzAction::ViewAudit,
        "__audit__",
        AuditMode::Record,
    );
    if !gate.is_allowed() {
        return Err(StatusCode::FORBIDDEN);
    }

    if req.policy.len() > 256 * 1024 {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "valid": false,
                "error": "candidate policy exceeds 256 KiB limit",
            })),
        )
            .into_response());
    }

    let candidate = match CedarAuthorizer::from_policy_str(&req.policy) {
        Ok(authz) => authz,
        Err(err) => {
            return Ok((
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({
                    "valid": false,
                    "error": format!("{err:#}"),
                })),
            )
                .into_response());
        }
    };

    let datasets: Vec<String> = [
        "equity-000.csv",
        "account-000.csv",
        "trades-10m.csv",
        "venues-000.csv",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let preview = build_cedar_matrix(&candidate, &datasets);

    Ok(Json(serde_json::json!({
        "valid": true,
        "policy_count": candidate.policy_count(),
        "preview": preview,
    }))
    .into_response())
}

fn build_cedar_matrix(authz: &CedarAuthorizer, datasets: &[String]) -> Vec<serde_json::Value> {
    let roles = ["admin", "emea_desk", "iex_trader"];
    let mut matrix = Vec::with_capacity(roles.len() * datasets.len());
    for role in roles {
        for ds in datasets {
            let caps = authz.capabilities_for_principal(role, role, ds);
            let denied_cols = authz
                .denied_columns_partial(role, role, ds)
                .unwrap_or_default();
            let rls_predicates = match authz.authorize_principal(
                role,
                role,
                AuthzAction::Query,
                ds,
                AuditMode::Skip,
            ) {
                crate::authz::AuthzDecision::AllowWithRls(preds) => preds,
                _ => Vec::new(),
            };
            matrix.push(serde_json::json!({
                "role": role,
                "dataset": ds,
                "can_query": caps.can_query,
                "can_export": caps.can_export,
                "can_live_tape": caps.can_live_tape,
                "can_sql_query": caps.can_sql_query,
                "rls_predicate_count": rls_predicates.len(),
                "rls_predicates": rls_predicates,
                "denied_columns": denied_cols,
            }));
        }
    }
    matrix
}

/// Admin-only live RBAC × RLS × CLS governance matrix across all discovered `DATA_DIR` datasets
/// (`GET /api/cedar/matrix`, gated by `Action::"ViewAudit"`).
async fn api_cedar_matrix(
    State(app): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> Result<impl IntoResponse, StatusCode> {
    let query_str = raw_query.unwrap_or_default();
    let caller = app.authn.authenticate(&headers, &query_str).await?;
    let gate = app.authz.authorize_principal(
        &caller.subject,
        &caller.role,
        AuthzAction::ViewAudit,
        "__audit__",
        AuditMode::Record,
    );
    if !gate.is_allowed() {
        return Err(StatusCode::FORBIDDEN);
    }
    let datasets: Vec<String> = app
        .catalog
        .sql_logical_tables()
        .into_iter()
        .map(|(_, ds)| ds)
        .collect();
    let matrix = build_cedar_matrix(&app.authz, &datasets);
    Ok(Json(serde_json::json!({
        "source": app.authz.source_label(),
        "policy_count": app.authz.policy_count(),
        "reload_count": app.authz.reload_count(),
        "roles": ["admin", "emea_desk", "iex_trader"],
        "datasets": datasets,
        "matrix": matrix,
    })))
}

/// Admin-only read-only inspection of the active AWS Cedar policy set (`GET /api/cedar/policies`).
async fn api_cedar_policies(
    State(app): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> Result<impl IntoResponse, StatusCode> {
    let query_str = raw_query.unwrap_or_default();
    let caller = app.authn.authenticate(&headers, &query_str).await?;
    let gate = app.authz.authorize_principal(
        &caller.subject,
        &caller.role,
        AuthzAction::ViewAudit,
        "__audit__",
        AuditMode::Record,
    );
    if !gate.is_allowed() {
        return Err(StatusCode::FORBIDDEN);
    }
    Ok(Json(serde_json::json!({
        "source": app.authz.source_label(),
        "policy_count": app.authz.policy_count(),
        "reload_count": app.authz.reload_count(),
        "policy_text": app.authz.policy_source_text(),
    })))
}

/// Admin-only immediate AWS Cedar policy hot-reload trigger (`POST /api/cedar/reload`).
/// Immediately checks the backing `.cedar` file and pushes `/sync-caps` to all active SSE sessions.
async fn api_cedar_reload(
    State(app): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> Result<impl IntoResponse, StatusCode> {
    if !is_allowed_origin(&headers) {
        return Err(StatusCode::FORBIDDEN);
    }
    let query_str = raw_query.unwrap_or_default();
    let caller = app.authn.authenticate(&headers, &query_str).await?;
    let gate = app.authz.authorize_principal(
        &caller.subject,
        &caller.role,
        AuthzAction::ViewAudit,
        "__audit__",
        AuditMode::Record,
    );
    if !gate.is_allowed() {
        return Err(StatusCode::FORBIDDEN);
    }
    let reloaded = app.authz.reload_if_changed();
    let mut notified_sessions = 0usize;
    if reloaded {
        let active_ids: Vec<String> = app.sessions.read().await.keys().cloned().collect();
        for sid in active_ids {
            if run_http_action_with_boot(&app, &sid, "/sync-caps", "{}", "", None)
                .await
                .is_ok()
            {
                notified_sessions += 1;
            }
        }
    }
    Ok(Json(serde_json::json!({
        "reloaded": reloaded,
        "source": app.authz.source_label(),
        "policy_count": app.authz.policy_count(),
        "reload_count": app.authz.reload_count(),
        "notified_sessions": notified_sessions,
    })))
}

#[derive(serde::Deserialize)]
struct ExportQuery {
    ticket: String,
    #[serde(default)]
    format: Option<String>,
}

/// Ticket-authenticated + Cedar-authorized filtered export (`GET /export?ticket=...&format=csv|parquet`).
/// Verifies HMAC-SHA256 signature & TTL AND evaluates AWS Cedar `Action::"Export"`
/// (with partial-eval RLS predicate pushdown) before reading or exporting any rows.
async fn export_filtered(
    State(app): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<ExportQuery>,
) -> Result<axum::response::Response, StatusCode> {
    let t0 = Instant::now();
    let client_key = client_key_from_headers(&headers);
    if let Err(retry_after) = app.security.export_limiter.check(&client_key) {
        return Ok(too_many_requests_response(retry_after));
    }

    let verified = app
        .signer
        .verify(&q.ticket)
        .map_err(|_| StatusCode::UNAUTHORIZED)?;

    // Authoritative AWS Cedar Export RBAC + RLS check (and SqlQuery for SQL Workbench exports).
    if verified.claims().dataset == datafusion_engine::SQL_WORKBENCH_DATASET {
        app.authz
            .authorize_filter(
                verified.effective_principal(),
                &verified.claims().role,
                AuthzAction::SqlQuery,
                &verified.claims().dataset,
                &verified.claims().filter,
            )
            .map_err(|_| StatusCode::FORBIDDEN)?;
    }
    let authorized = verified
        .authorize(&app.authz, AuthzAction::Export)
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let claims = authorized.claims();

    let format = q
        .format
        .as_deref()
        .unwrap_or("csv")
        .to_ascii_lowercase();
    let catalog = app.catalog.clone();
    let dataset = claims.dataset.clone();
    let filter = claims.filter.clone();
    let stem = dataset
        .strip_suffix(".csv")
        .or_else(|| dataset.strip_suffix(".parquet"))
        .unwrap_or("export")
        .to_owned();

    let flt_lower = filter.to_ascii_lowercase();
    let uses_host_virtual_table = dataset == datafusion_engine::SQL_WORKBENCH_DATASET
        && (flt_lower.contains("audit_events") || flt_lower.contains("information_schema"));
    let (raw_schema, raw_batches) =
        if let Some(ch) = (!uses_host_virtual_table)
            .then(|| app.flight_channel.clone())
            .flatten()
        {
            let sql_scopes = (dataset == datafusion_engine::SQL_WORKBENCH_DATASET).then(|| {
                let tables = app.catalog.sql_logical_tables();
                app.authz.sql_table_scopes_for_tables(
                    authorized.effective_principal(),
                    &claims.role,
                    &tables,
                )
            });
            let flight_ticket_bytes = authorized
                .encode_for_flight(None, Vec::new(), sql_scopes)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
            let mut client = arrow_flight::FlightClient::new(ch);
            let (schema_opt, batches) =
                flight_ws::collect_flight_batches(&mut client, flight_ticket_bytes)
                    .await
                    .map_err(|_| StatusCode::BAD_GATEWAY)?;
            let schema = schema_opt.ok_or(StatusCode::NO_CONTENT)?;
            (schema, batches)
        } else if dataset == datafusion_engine::SQL_WORKBENCH_DATASET {
            let sql = datafusion_engine::extract_sql_from_filter(&filter)
                .ok_or(StatusCode::BAD_REQUEST)?;
            let tables = app.catalog.sql_logical_tables();
            let scopes = app.authz.sql_table_scopes_for_tables(
                authorized.effective_principal(),
                &claims.role,
                &tables,
            );
            let audit_tbl = app
                .authz
                .can_view_audit(authorized.effective_principal(), &claims.role)
                .then(|| app.authz.audit_record_batch().ok())
                .flatten();
            tokio::time::timeout(
                app.query_timeout,
                app.df_engine
                    .execute_readonly_sql(&catalog, &sql, &scopes, audit_tbl),
            )
            .await
            .map_err(|_| StatusCode::REQUEST_TIMEOUT)?
            .map_err(|_| StatusCode::BAD_REQUEST)?
        } else {
            app.df_engine
                .query_batches(&catalog, &dataset, &filter)
                .await
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
        };

    // Enforce AWS Cedar Column-Level Security (CLS) fail-closed before serializing bytes!
    let cls = app
        .authz
        .project_schema_cls(
            &raw_schema,
            authorized.effective_principal(),
            &claims.role,
            &claims.dataset,
        )
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let schema = cls.schema().clone();
    const MAX_EXPORT_ROWS: usize = 500_000;
    let mut exported_rows = 0usize;
    let batches: Vec<arrow_array::RecordBatch> = raw_batches
        .iter()
        .scan(MAX_EXPORT_ROWS, |rem, b| {
            if *rem == 0 {
                return None;
            }
            let take = b.num_rows().min(*rem);
            *rem -= take;
            exported_rows += take;
            Some(if take < b.num_rows() {
                b.slice(0, take)
            } else {
                b.clone()
            })
        })
        .map(|sliced| cls.project_batch(&sliced))
        .collect::<Result<_, _>>()
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let (bytes, content_type, filename) = if format == "parquet" {
        let data = DataCatalog::export_batches_to_parquet(schema, &batches)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        (
            data,
            "application/vnd.apache.parquet",
            format!("{stem}-filtered.parquet"),
        )
    } else if format == "arrow" || format == "ipc" {
        let data = DataCatalog::export_batches_to_arrow_ipc(schema, &batches)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        (
            data,
            "application/vnd.apache.arrow.stream",
            format!("{stem}-filtered.arrow"),
        )
    } else {
        let data = DataCatalog::export_batches_to_csv(&batches)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
        (
            data,
            "text/csv; charset=utf-8",
            format!("{stem}-filtered.csv"),
        )
    };

    let elapsed = t0.elapsed();
    app.security.query_latency.observe(elapsed);
    let elapsed_ms = (elapsed.as_secs_f64() * 1000.0 * 100.0).round() / 100.0;

    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, content_type.parse().unwrap());
    headers.insert(
        header::CONTENT_DISPOSITION,
        format!("attachment; filename=\"{filename}\"").parse().unwrap(),
    );
    let mut resp = (headers, bytes).into_response();
    attach_query_meta_headers(&mut resp, elapsed_ms, exported_rows, &claims.role);
    Ok(resp)
}

async fn handle_action(
    State(app): State<AppState>,
    headers: HeaderMap,
    Path((session_id, path)): Path<(String, String)>,
    ReadSignals(signals): ReadSignals<serde_json::Value>,
) -> StatusCode {
    if !is_allowed_origin(&headers) {
        return StatusCode::FORBIDDEN;
    }
    if !is_valid_session_id(&session_id) {
        return StatusCode::BAD_REQUEST;
    }
    let path_owned = format!("/{path}");
    let auth_principal = if app.authn.is_jwt_enabled() {
        match app.authn.authenticate(&headers, "").await {
            Ok(p) => Some(p),
            Err(status) => return status,
        }
    } else if headers.get("x-auth-role").is_some() {
        app.authn.authenticate(&headers, "").await.ok()
    } else {
        None
    };

    // Block client-side role spoofing when authenticated via JWT or locked header role.
    if path_owned == "/set-role" {
        if auth_principal.as_ref().is_some_and(|p| p.role_locked) {
            return StatusCode::FORBIDDEN;
        }
        if let Some(existing) = app.sessions.read().await.get(&session_id).cloned()
            && existing.tea.lock().await.role_locked
        {
            return StatusCode::FORBIDDEN;
        }
    }

    let signals_json = signals.to_string();
    match run_http_action_with_boot(
        &app,
        &session_id,
        &path_owned,
        &signals_json,
        "",
        auth_principal,
    )
    .await
    {
        Ok(()) => StatusCode::NO_CONTENT,
        Err(err) => {
            eprintln!("action {path_owned} error: {err:#}");
            StatusCode::INTERNAL_SERVER_ERROR
        }
    }
}

/// Runs a single TEA transition + follow-up commands + declarative subscription diffing
/// while holding the per-session mutex.
/// Different sessions run completely in parallel; same-session requests serialize cleanly
/// with zero lost updates. The Roc `Model` stays opaque in RAM (`OwnedRocModel`) with zero
/// per-request JSON serialization.
async fn run_http_action_with_boot(
    app: &AppState,
    session_id: &str,
    path: &str,
    signals_json: &str,
    boot_query: &str,
    auth_principal: Option<AuthenticatedPrincipal>,
) -> anyhow::Result<()> {
    let session = app.get_or_create_session(session_id).await;
    let mut tea = session.tea.lock().await;
    tea.last_active = Instant::now();

    // Keep host-tracked Cedar principal + role synchronized with JWT/header auth & `/set-role`.
    if let Some(p) = auth_principal
        && (tea.model.is_none() || p.role_locked)
    {
        tea.principal = p.subject;
        tea.role = p.role;
        tea.role_locked = p.role_locked;
    } else if tea.model.is_none() {
        let boot_role = resolve_boot_role("", boot_query);
        let norm = CedarAuthorizer::normalize_role(&boot_role);
        tea.principal = norm.clone();
        tea.role = norm;
        tea.role_locked = false;
    }

    if path == "/set-role"
        && !tea.role_locked
        && let Ok(v) = serde_json::from_str::<serde_json::Value>(signals_json)
        && let Some(r) = v.get("role").and_then(|x| x.as_str())
    {
        let norm = CedarAuthorizer::normalize_role(r);
        tea.role = norm.clone();
        tea.principal = norm;
    }

    let force_resync = path == "/init" || path == "/refresh-tickets" || path == "/sync-caps";
    let live_caps = app
        .authz
        .capabilities_for_principal(&tea.principal, &tea.role, LIVE_TAPE_DATASET);
    let can_live_tape_str = if live_caps.can_live_tape { "true" } else { "false" };
    let can_sql_query_str = if live_caps.can_sql_query { "true" } else { "false" };

    // Enrich `/set-role` and `/sync-caps` signals with live Cedar capabilities so
    // Roc renders disabled Live Tape / SQL Workbench controls directly from `.cedar` policies.
    let effective_signals = if path == "/set-role" || path == "/sync-caps" {
        let s1 = inject_json_str_field(signals_json, "canLiveTape", can_live_tape_str);
        inject_json_str_field(&s1, "canSqlQuery", can_sql_query_str)
    } else {
        signals_json.to_owned()
    };

    let (cmds, subs) = if let Some(current_model) = tea.model.take() {
        let path_owned = path.to_owned();
        let signals_owned = effective_signals.clone();
        let out = tokio::task::spawn_blocking(move || {
            ffi::update_tea(
                current_model,
                HostEvent::HttpAction {
                    path: &path_owned,
                    signals_json: &signals_owned,
                },
            )
        })
        .await??;
        if let Some(replay) = &app.replay
            && path != "/sync-caps"
        {
            replay.record_action(session_id, path, signals_json);
        }
        tea.model = Some(out.model);
        (out.cmds, out.subs)
    } else {
        // Brand-new session (or reconnecting tab after a dev server restart).
        let recorded = if path == "/init" {
            app.replay.as_ref().and_then(|r| r.snapshot(session_id))
        } else {
            None
        };

        if let Some(rec) = recorded {
            let sid_owned = session_id.to_owned();
            let replay_count = rec.actions.len();
            let can_live_owned = can_live_tape_str.to_owned();
            let out = tokio::task::spawn_blocking(move || -> anyhow::Result<ffi::TeaStepOutput> {
                let flags = serde_json::json!({
                    "session_id": sid_owned,
                    "query": rec.boot_query,
                    "can_live_tape": can_live_owned,
                })
                .to_string();
                let mut step = ffi::init_tea(&flags)?;
                for act in &rec.actions {
                    step = ffi::update_tea(
                        step.model,
                        HostEvent::HttpAction {
                            path: &act.path,
                            signals_json: &act.signals_json,
                        },
                    )?;
                }
                ffi::update_tea(
                    step.model,
                    HostEvent::HttpAction {
                        path: "/init",
                        signals_json: "{}",
                    },
                )
            })
            .await??;
            println!("[dev-replay] restored session {session_id} ({replay_count} actions)");
            tea.model = Some(out.model);
            (out.cmds, out.subs)
        } else {
            let flags_owned = serde_json::json!({
                "session_id": session_id,
                "query": boot_query,
                "role": tea.role,
                "principal": tea.principal,
                "role_locked": if tea.role_locked { "true" } else { "false" },
                "can_live_tape": can_live_tape_str,
                "can_sql_query": can_sql_query_str,
            })
            .to_string();
            let init_out =
                tokio::task::spawn_blocking(move || ffi::init_tea(&flags_owned)).await??;
            if let Some(replay) = &app.replay {
                replay.record_boot(session_id, boot_query);
            }

            if path == "/init" {
                tea.model = Some(init_out.model);
                (init_out.cmds, init_out.subs)
            } else {
                let path_owned = path.to_owned();
                let signals_owned = effective_signals;
                let out = tokio::task::spawn_blocking(move || {
                    ffi::update_tea(
                        init_out.model,
                        HostEvent::HttpAction {
                            path: &path_owned,
                            signals_json: &signals_owned,
                        },
                    )
                })
                .await??;
                if let Some(replay) = &app.replay
                    && path != "/sync-caps"
                {
                    replay.record_action(session_id, path, signals_json);
                }
                tea.model = Some(out.model);
                (out.cmds, out.subs)
            }
        }
    };

    execute_cmds(app, session_id, &session, &mut tea, cmds).await;
    reconcile_subscriptions(app, session_id, &session, &mut tea, subs, force_resync);
    tea.last_active = Instant::now();
    Ok(())
}

/// Diffs the declarative `List(Sub)` returned by Roc against the session's active
/// subscriptions (inspired by Joy's `subscriptions` diffing):
/// - Unchanged `(dataset, filter, render_key)` -> no-op (no ticket minted, no SSE patch, no WS reconnect).
/// - Changed or added -> mints a ticket (reusing one ticket per unique `(dataset, filter)` in this step)
///   and patches only that island's DOM element.
/// - Omitted -> prunes the stale subscription from `active_subs`.
fn reconcile_subscriptions(
    app: &AppState,
    session_id: &str,
    session: &SessionHandle,
    tea: &mut SessionTeaState,
    subs: Vec<HostSub>,
    force_resync: bool,
) -> usize {
    use std::collections::HashSet;

    let mut seen_ids = HashSet::with_capacity(subs.len());
    let mut step_tickets: HashMap<(String, String), String> = HashMap::new();
    let mut dataset_cls_hidden: HashMap<String, String> = HashMap::new();
    let mut patched = 0usize;

    // Pre-extract schema-agnostic candidate column lists from `col-config="..."` on grid islands
    // so Cedar CLS hidden-column lists stay 100% policy-driven with zero hardcoded schemas.
    for sub in &subs {
        let HostSub::Island {
            dataset,
            html_template,
            ..
        } = sub;
        if let Some(cols) = extract_col_config_keys(html_template) {
            let col_refs: Vec<&str> = cols.iter().map(String::as_str).collect();
            let denied = app.authz.denied_columns(
                &tea.principal,
                &tea.role,
                dataset,
                &col_refs,
            );
            dataset_cls_hidden.insert(dataset.clone(), denied.join(", "));
        }
    }

    for sub in subs {
        let HostSub::Island {
            id,
            selector,
            dataset,
            filter,
            render_key,
            html_template,
        } = sub;

        let sub_action = if dataset == datafusion_engine::SQL_WORKBENCH_DATASET {
            AuthzAction::SqlQuery
        } else {
            AuthzAction::Query
        };
        let Ok(hardened_filter) = app.authz.authorize_filter(
            &tea.principal,
            &tea.role,
            sub_action,
            &dataset,
            &filter,
        ) else {
            // Denied by Cedar policy: omit ticket so island cannot access unauthorized dataset.
            continue;
        };

        let caps = app
            .authz
            .capabilities_for_principal(&tea.principal, &tea.role, &dataset);
        let can_export_str = if caps.can_export { "true" } else { "false" };
        let cls_hidden_str = dataset_cls_hidden
            .get(&dataset)
            .map(String::as_str)
            .unwrap_or("");

        seen_ids.insert(id.clone());
        let fingerprint = format!(
            "{}\0{}\0{dataset}\0{}\0{render_key}\0{}\0{}\0{cls_hidden_str}",
            tea.principal,
            tea.role,
            hardened_filter.as_str(),
            caps.can_export,
            caps.can_live_tape
        );

        let unchanged = tea
            .active_subs
            .get(&id)
            .is_some_and(|prev| prev.fingerprint == fingerprint);

        if unchanged && !force_resync {
            continue;
        }

        let ticket_key = (dataset.clone(), hardened_filter.as_str().to_owned());
        let ticket = if let Some(cached) = step_tickets.get(&ticket_key) {
            cached.clone()
        } else {
            let Ok(sid) = SessionId::parse(session_id) else {
                continue;
            };
            let Ok(minted) = app.signer.mint(TicketRequest {
                session_id: &sid,
                principal: &tea.principal,
                role: &tea.role,
                dataset: &dataset,
                filter: hardened_filter,
                ttl: std::time::Duration::from_secs(300),
            }) else {
                continue;
            };
            let minted_str = minted.into_string();
            step_tickets.insert(ticket_key, minted_str.clone());
            minted_str
        };

        let mut html = html_template
            .replace(TICKET_PLACEHOLDER, &ticket)
            .replace(CAN_EXPORT_PLACEHOLDER, can_export_str)
            .replace(CLS_HIDDEN_PLACEHOLDER, cls_hidden_str);
        if !caps.can_live_tape {
            html = html.replace(r#"live="true""#, r#"live="false""#);
        }
        publish_patch(session, selector, html);
        patched += 1;

        tea.active_subs.insert(
            id,
            ActiveIslandSub {
                fingerprint,
                #[cfg(test)]
                ticket,
            },
        );
    }

    tea.active_subs.retain(|id, _| seen_ids.contains(id));
    patched
}

async fn execute_cmds(
    app: &AppState,
    session_id: &str,
    session: &SessionHandle,
    tea: &mut SessionTeaState,
    cmds: Vec<HostCmd>,
) {
    for cmd in cmds {
        match cmd {
            HostCmd::MintFlightTicket { dataset, filter } => {
                let Ok(sid) = SessionId::parse(session_id) else {
                    continue;
                };
                let Ok(authorized_filter) = app.authz.authorize_filter(
                    &tea.principal,
                    &tea.role,
                    AuthzAction::Query,
                    &dataset,
                    &filter,
                ) else {
                    continue;
                };
                let Ok(signed) = app.signer.mint(TicketRequest {
                    session_id: &sid,
                    principal: &tea.principal,
                    role: &tea.role,
                    dataset: &dataset,
                    filter: authorized_filter,
                    ttl: std::time::Duration::from_secs(300),
                }) else {
                    continue;
                };

                let Some(prev_model) = tea.model.take() else {
                    continue;
                };
                if let Ok(Ok(out)) = tokio::task::spawn_blocking(move || {
                    ffi::update_tea(
                        prev_model,
                        HostEvent::TicketMinted {
                            ticket: signed.as_str(),
                        },
                    )
                })
                .await
                {
                    tea.model = Some(out.model);

                    for next_cmd in out.cmds {
                        match next_cmd {
                            HostCmd::PatchElements { selector, html } => {
                                publish_patch(session, selector, html);
                            }
                            HostCmd::ReplaceUrl { url } => {
                                publish_replace_url(session, &url);
                            }
                            HostCmd::MintFlightTicket { .. } => {}
                        }
                    }
                }
            }
            HostCmd::PatchElements { selector, html } => {
                publish_patch(session, selector, html);
            }
            HostCmd::ReplaceUrl { url } => {
                publish_replace_url(session, &url);
            }
        }
    }
}

/// Extracts top-level JSON keys from an HTML-escaped `col-config="..."` attribute
/// (preserving display order) so Cedar CLS evaluates exact view columns generically.
fn extract_col_config_keys(html_template: &str) -> Option<Vec<String>> {
    let marker = "col-config=\"";
    let start = html_template.find(marker)? + marker.len();
    let rest = &html_template[start..];
    let end = rest.find('"')?;
    let escaped = &rest[..end];
    let unescaped = escaped
        .replace("&quot;", "\"")
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&#39;", "'");
    let obj = serde_json::from_str::<serde_json::Value>(&unescaped).ok()?;
    let map = obj.as_object()?;
    let mut keys: Vec<String> = map.keys().cloned().collect();
    keys.sort();
    Some(keys)
}

fn inject_json_str_field(raw_json: &str, key: &str, val: &str) -> String {
    let mut obj = serde_json::from_str::<serde_json::Value>(raw_json)
        .ok()
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    obj.insert(
        key.to_owned(),
        serde_json::Value::String(val.to_owned()),
    );
    serde_json::Value::Object(obj).to_string()
}

fn resolve_boot_role(header_role: &str, boot_query: &str) -> String {
    if !header_role.trim().is_empty() {
        return header_role.trim().to_owned();
    }
    let stripped = boot_query.strip_prefix('?').unwrap_or(boot_query);
    for pair in stripped.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && k == "role"
            && !v.trim().is_empty()
        {
            return v.trim().to_owned();
        }
    }
    "admin".to_owned()
}

fn publish_patch(session: &SessionHandle, selector: String, html: String) {
    let ev = PatchElements::new(html)
        .selector(selector)
        .write_as_axum_sse_event();
    let _ = session.sse_tx.send(ev);
}

fn publish_replace_url(session: &SessionHandle, url: &str) {
    // Only allow relative same-origin paths (no protocol-relative `//evil.com`).
    if !url.starts_with('/') || url.starts_with("//") {
        return;
    }
    let Ok(url_json) = serde_json::to_string(url) else {
        return;
    };
    let script = format!("window.history.replaceState(null, '', {url_json});");
    let ev = ExecuteScript::new(script)
        .auto_remove(true)
        .write_as_axum_sse_event();
    let _ = session.sse_tx.send(ev);
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_state() -> AppState {
        AppState {
            sessions: Arc::new(RwLock::new(HashMap::new())),
            signer: TicketSigner::new("test-secret"),
            authn: JwtAuthenticator::disabled(),
            oidc: None,
            is_prod: false,
            security: SecurityConfig::test_default(),
            query_timeout: Duration::from_secs(30),
            authz: CedarAuthorizer::load(None).expect("embedded cedar policies"),
            session_secret: Arc::new(b"test-secret".to_vec()),
            flight_channel: None,
            catalog: DataCatalog::new("."),
            df_engine: DataFusionEngine::new("."),
            use_datafusion_paged: false,
            live_feed: LiveFeed::new(),
            replay: None,
            started_at: Instant::now(),
        }
    }

    #[test]
    fn origin_guard_enforces_same_origin() {
        let mut h = HeaderMap::new();
        assert!(is_allowed_origin(&h)); // non-browser curl/load-test client

        h.insert(header::HOST, "127.0.0.1:3000".parse().unwrap());
        h.insert(header::ORIGIN, "http://127.0.0.1:3000".parse().unwrap());
        assert!(is_allowed_origin(&h));

        h.insert(header::ORIGIN, "https://evil.example".parse().unwrap());
        assert!(!is_allowed_origin(&h));
    }

    #[test]
    fn minted_session_ids_are_unique_and_valid() {
        let state = test_state();
        let a = state.mint_session_id();
        let b = state.mint_session_id();
        assert_ne!(a, b);
        assert!(is_valid_session_id(&a));
        assert!(is_valid_session_id(&b));
        assert!(!is_valid_session_id(""));
        assert!(!is_valid_session_id("bad'quote"));
        assert!(!is_valid_session_id("../etc"));
    }

    #[tokio::test]
    async fn subscription_diffing_skips_unchanged_and_reuses_shared_tickets() {
        let state = test_state();
        let session = SessionHandle::new();
        let mut rx = session.sse_tx.subscribe();
        let mut tea = session.tea.lock().await;

        let mk_sub = |id: &str, filter: &str| HostSub::Island {
            id: id.into(),
            selector: format!("#{id}"),
            dataset: "trades-10m.csv".into(),
            filter: filter.into(),
            render_key: "v1".into(),
            html_template: format!("<island id=\"{id}\" ticket=\"__FLIGHT_TICKET__\"></island>"),
        };

        // Initial mount: both islands share identical filter -> both patched with the SAME ticket.
        let p1 = reconcile_subscriptions(
            &state,
            "s1",
            &session,
            &mut tea,
            vec![mk_sub("live-grid", "f1"), mk_sub("live-chart", "f1")],
            false,
        );
        assert_eq!(p1, 2);
        assert_eq!(
            tea.active_subs["live-grid"].ticket,
            tea.active_subs["live-chart"].ticket
        );
        assert!(rx.try_recv().is_ok());
        assert!(rx.try_recv().is_ok());

        // Sort-only change on unlimited dataset: grid filter changes, chart filter stays "f1".
        // Only #live-grid should be patched; #live-chart must be a complete no-op.
        let p2 = reconcile_subscriptions(
            &state,
            "s1",
            &session,
            &mut tea,
            vec![mk_sub("live-grid", "f1-sorted"), mk_sub("live-chart", "f1")],
            false,
        );
        assert_eq!(p2, 1);
        assert!(rx.try_recv().is_ok());
        assert!(rx.try_recv().is_err());

        // Force resync (SSE reconnect): both active islands re-patched.
        let p3 = reconcile_subscriptions(
            &state,
            "s1",
            &session,
            &mut tea,
            vec![mk_sub("live-grid", "f1-sorted"), mk_sub("live-chart", "f1")],
            true,
        );
        assert_eq!(p3, 2);

        // Omitting #live-chart automatically removes it from active_subs.
        let p4 = reconcile_subscriptions(
            &state,
            "s1",
            &session,
            &mut tea,
            vec![mk_sub("live-grid", "f1-sorted")],
            false,
        );
        assert_eq!(p4, 0);
        assert!(tea.active_subs.contains_key("live-grid"));
        assert!(!tea.active_subs.contains_key("live-chart"));
    }

    #[tokio::test]
    async fn evicts_disconnected_idle_sessions_only() {
        let state = test_state();

        let idle_disconnected = state.get_or_create_session("idle-disc").await;
        let idle_connected = state.get_or_create_session("idle-conn").await;
        let _rx = idle_connected.sse_tx.subscribe();
        let active_disconnected = state.get_or_create_session("active-disc").await;

        let stale = Instant::now() - Duration::from_secs(60);
        idle_disconnected.tea.lock().await.last_active = stale;
        idle_connected.tea.lock().await.last_active = stale;
        active_disconnected.tea.lock().await.last_active = Instant::now();

        let evicted = state.evict_idle_sessions(Duration::from_secs(10)).await;
        assert_eq!(evicted, 1);

        let map = state.sessions.read().await;
        assert!(!map.contains_key("idle-disc"));
        assert!(map.contains_key("idle-conn"));
        assert!(map.contains_key("active-disc"));
    }

    #[tokio::test]
    async fn prometheus_metrics_exposes_standard_text_format() {
        let app = test_state();
        let text = render_prometheus_text(&app).await;
        assert!(text.contains("# TYPE roc_arrow_active_sessions gauge"));
        assert!(text.contains("# TYPE roc_arrow_cedar_policies gauge"));
        assert!(text.contains("roc_arrow_audit_decisions_total{decision=\"deny\"}"));
        assert!(text.contains("roc_arrow_flight_enabled 0"));
        assert!(text.contains("roc_arrow_rate_limited_total 0"));
        assert!(text.contains("roc_arrow_active_ws_connections 0"));
        assert!(text.contains("roc_arrow_http_requests_total{status_class=\"2xx\"} 0"));
        assert!(text.contains("# TYPE roc_arrow_query_duration_ms histogram"));
        assert!(text.contains("roc_arrow_query_duration_ms_bucket{le=\"+Inf\"} 0"));

        let spec = build_openapi_spec();
        assert_eq!(spec["openapi"], "3.1.0");
        assert_eq!(spec["info"]["version"], "2.8.0");
        assert!(spec["paths"]["/docs"].is_object());
        assert!(spec["paths"]["/readyz"].is_object());
        assert!(spec["paths"]["/api/version"].is_object());
        assert!(spec["paths"]["/api/datasets"].is_object());
        assert!(spec["paths"]["/api/schema"].is_object());
        assert!(spec["paths"]["/api/query"].is_object());
        assert!(spec["paths"]["/api/cedar/policies"].is_object());
        assert!(spec["paths"]["/api/cedar/matrix"].is_object());
        assert!(spec["paths"]["/api/cedar/validate"].is_object());
        assert!(spec["paths"]["/api/cedar/reload"].is_object());
        assert!(spec["paths"]["/audit/recent"].is_object());
        assert!(spec["paths"]["/ws/flight"].is_object());
    }

    #[test]
    fn query_format_negotiates_param_and_accept_header() {
        let mut h = HeaderMap::new();
        assert_eq!(resolve_query_format(None, &h), "json");
        assert_eq!(resolve_query_format(Some("parquet"), &h), "parquet");

        h.insert(
            header::ACCEPT,
            HeaderValue::from_static("application/vnd.apache.arrow.stream"),
        );
        assert_eq!(resolve_query_format(None, &h), "arrow");
        // Explicit query param takes precedence over Accept header.
        assert_eq!(resolve_query_format(Some("csv"), &h), "csv");

        h.insert(header::ACCEPT, HeaderValue::from_static("application/x-ndjson"));
        assert_eq!(resolve_query_format(None, &h), "ndjson");
    }
}
