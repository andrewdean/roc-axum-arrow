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
    audit::{AuditLogger, AuditStats},
    authn::{
        AuthError, AuthenticatedPrincipal, CookieSecurity, JwtAuthenticator, OidcClient,
        clear_auth_cookie_header,
    },
    authz::{AuditMode, AuthzAction, AuthzDecision, CedarAuthorizer, PolicyApplyError},
    catalog::{DataCatalog, UploadError},
    datafusion_engine::DataFusionEngine,
    ffi::{HostCmd, HostEvent, HostSub, OwnedRocModel},
    live_feed::LiveFeed,
    replay::ReplayLog,
    security::{
        ClientKey, DeployEnv, HttpMetricsSnapshot, LatencySnapshot, RateLimitOutcome,
        SecurityConfig, security_headers_middleware, too_many_requests_response,
    },
    tickets::{HmacSecret, SessionId, TicketRequest, TicketSigner},
};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, FromRequestParts, Path, Query, RawQuery, State},
    http::{HeaderMap, HeaderValue, StatusCode, header, request::Parts},
    response::{
        Html as AxumHtml, IntoResponse, Redirect, Response,
        sse::{Event as SseEvent, KeepAlive, Sse},
    },
    routing::{any, get, post},
};
use datastar::{
    axum::ReadSignals,
    prelude::{ExecuteScript, PatchElements},
};
use futures_util::Stream;
use serde::Serialize;
use std::{
    collections::{HashMap, HashSet},
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use thiserror::Error;
use tokio::sync::{Mutex, RwLock, broadcast};
use tokio_stream::{StreamExt, wrappers::BroadcastStream};
use tonic::transport::Channel;
use tower_http::{compression::CompressionLayer, services::ServeDir};

const SSE_CHANNEL_CAPACITY: usize = 16;
const DEFAULT_SESSION_IDLE_TTL_SECS: u64 = 300;
const TICKET_PLACEHOLDER: &str = "__FLIGHT_TICKET__";
const CAN_EXPORT_PLACEHOLDER: &str = "__CAN_EXPORT__";
const CLS_HIDDEN_PLACEHOLDER: &str = "__CLS_HIDDEN__";
const LIVE_TAPE_DATASET: &str = "trades-10m.csv";
const OPENAPI_ETAG: &str = "\"openapi-2.12.0\"";
const CEDAR_PREVIEW_ROLES: [&str; 3] = ["admin", "emea_desk", "iex_trader"];
static SESSION_SEQ: AtomicU64 = AtomicU64::new(1);

// ---------------------------------------------------------------------------
// Unified HTTP API Error & Composable Axum Extractors
// ---------------------------------------------------------------------------

#[derive(Debug, Error)]
enum ApiError {
    #[error("unauthorized")]
    Unauthorized,
    #[error("forbidden")]
    Forbidden,
    #[error("not found")]
    NotFound,
    #[error("no content")]
    NoContent,
    #[error("{0}")]
    BadRequest(String),
    #[error("invalid request payload")]
    BadRequestJson(serde_json::Value),
    #[error("query timed out")]
    RequestTimeout,
    #[error("{0}")]
    Conflict(String),
    #[error("rate limit exceeded")]
    TooManyRequests(Duration),
    #[error("upstream Arrow Flight or IdP error")]
    BadGateway,
    #[error("internal server error")]
    Internal,
}

impl From<AuthError> for ApiError {
    fn from(err: AuthError) -> Self {
        match err {
            AuthError::InvalidCallbackParams => Self::BadRequest(err.to_string()),
            AuthError::Unauthorized => Self::Unauthorized,
            AuthError::UpstreamProvider => Self::BadGateway,
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        match self {
            Self::Unauthorized => StatusCode::UNAUTHORIZED.into_response(),
            Self::Forbidden => StatusCode::FORBIDDEN.into_response(),
            Self::NotFound => StatusCode::NOT_FOUND.into_response(),
            Self::NoContent => StatusCode::NO_CONTENT.into_response(),
            Self::BadRequest(msg) => (
                StatusCode::BAD_REQUEST,
                Json(serde_json::json!({ "error": msg })),
            )
                .into_response(),
            Self::BadRequestJson(body) => (StatusCode::BAD_REQUEST, Json(body)).into_response(),
            Self::RequestTimeout => StatusCode::REQUEST_TIMEOUT.into_response(),
            Self::Conflict(msg) => (
                StatusCode::CONFLICT,
                Json(serde_json::json!({ "error": msg })),
            )
                .into_response(),
            Self::TooManyRequests(retry_after) => too_many_requests_response(retry_after),
            Self::BadGateway => StatusCode::BAD_GATEWAY.into_response(),
            Self::Internal => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    }
}

/// Same-origin CSRF / CSWSH policy parsed once at startup.
#[derive(Debug, Clone)]
pub(crate) enum AllowedOrigins {
    SameHostOnly,
    Explicit(Arc<[String]>),
}

impl AllowedOrigins {
    pub(crate) fn from_env() -> Self {
        let origins: Vec<String> = std::env::var("ALLOWED_ORIGIN")
            .ok()
            .into_iter()
            .flat_map(|raw| {
                raw.split(',')
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
                    .collect::<Vec<_>>()
            })
            .collect();
        if origins.is_empty() {
            Self::SameHostOnly
        } else {
            Self::Explicit(Arc::from(origins))
        }
    }

    /// Allows non-browser requests without an `Origin` header; when `Origin` is present,
    /// verifies it matches either the startup `ALLOWED_ORIGIN` list or the request's `Host` header.
    pub(crate) fn is_allowed(&self, headers: &HeaderMap) -> bool {
        let Some(origin_raw) = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()) else {
            return true;
        };
        match self {
            Self::Explicit(list) => list
                .iter()
                .any(|allowed| allowed.eq_ignore_ascii_case(origin_raw.trim())),
            Self::SameHostOnly => {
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
        }
    }
}

/// Axum extractor enforcing same-origin CSRF policy before handler execution.
struct SameOrigin;

impl FromRequestParts<AppState> for SameOrigin {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        state
            .allowed_origins
            .is_allowed(&parts.headers)
            .then_some(Self)
            .ok_or(ApiError::Forbidden)
    }
}

/// Axum extractor resolving the caller's `AuthenticatedPrincipal` via `JwtAuthenticator`.
struct AuthenticatedUser(AuthenticatedPrincipal);

impl FromRequestParts<AppState> for AuthenticatedUser {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let query = parts.uri.query().unwrap_or_default();
        let principal = state.authn.authenticate(&parts.headers, query).await?;
        Ok(Self(principal))
    }
}

/// Axum extractor enforcing authentication + AWS Cedar `Action::"ViewAudit"` authorization.
struct AuthorizedAdmin(#[allow(dead_code)] AuthenticatedPrincipal);

impl FromRequestParts<AppState> for AuthorizedAdmin {
    type Rejection = ApiError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let AuthenticatedUser(principal) =
            AuthenticatedUser::from_request_parts(parts, state).await?;
        let decision = state.authz.authorize_principal(
            &principal.subject,
            &principal.role,
            AuthzAction::ViewAudit,
            "__audit__",
            AuditMode::Record,
        );
        if !decision.is_allowed() {
            return Err(ApiError::Forbidden);
        }
        Ok(Self(principal))
    }
}

// ---------------------------------------------------------------------------
// Domain ADTs (Transport, Paged Engine, TLS, Formats, Session & TEA Lifecycle)
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub(crate) enum FlightTransport {
    Embedded,
    Remote(Channel),
}

impl FlightTransport {
    pub(crate) fn channel(&self) -> Option<Channel> {
        match self {
            Self::Embedded => None,
            Self::Remote(ch) => Some(ch.clone()),
        }
    }

    pub(crate) const fn is_remote(&self) -> bool {
        matches!(self, Self::Remote(_))
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub(crate) enum PagedEngine {
    FastCatalog,
    DataFusion,
}

impl PagedEngine {
    pub(crate) fn from_env() -> Self {
        if std::env::var("QUERY_ENGINE").is_ok_and(|v| v.eq_ignore_ascii_case("datafusion")) {
            Self::DataFusion
        } else {
            Self::FastCatalog
        }
    }

    pub(crate) const fn is_datafusion(self) -> bool {
        matches!(self, Self::DataFusion)
    }

    pub(crate) const fn label(self) -> &'static str {
        match self {
            Self::DataFusion => "datafusion",
            Self::FastCatalog => "hybrid_datafusion_fast",
        }
    }
}

struct MtlsPaths {
    cert_path: String,
    key_path: String,
}

enum FlightTls {
    Plaintext,
    Tls {
        ca_cert_path: Option<String>,
        domain_override: Option<String>,
        mtls: Option<MtlsPaths>,
    },
}

impl FlightTls {
    fn from_env(addr: &str) -> anyhow::Result<Self> {
        let ca_cert_path = env_non_empty("FLIGHT_TLS_CA_CERT");
        let domain_override = env_non_empty("FLIGHT_TLS_DOMAIN");
        let mtls = match (
            env_non_empty("FLIGHT_TLS_CLIENT_CERT"),
            env_non_empty("FLIGHT_TLS_CLIENT_KEY"),
        ) {
            (Some(cert_path), Some(key_path)) => Some(MtlsPaths {
                cert_path,
                key_path,
            }),
            (None, None) => None,
            _ => anyhow::bail!(
                "both FLIGHT_TLS_CLIENT_CERT and FLIGHT_TLS_CLIENT_KEY must be set for mTLS"
            ),
        };
        if addr.starts_with("https://") || ca_cert_path.is_some() || mtls.is_some() {
            Ok(Self::Tls {
                ca_cert_path,
                domain_override,
                mtls,
            })
        } else {
            Ok(Self::Plaintext)
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum QueryFormat {
    Json,
    Ndjson,
    Csv,
    Parquet,
    Arrow,
}

impl QueryFormat {
    fn negotiate(param: Option<&str>, headers: &HeaderMap) -> Self {
        if let Some(raw) = param.map(str::trim).filter(|s| !s.is_empty()) {
            return match raw.to_ascii_lowercase().as_str() {
                "csv" => Self::Csv,
                "parquet" => Self::Parquet,
                "arrow" | "ipc" => Self::Arrow,
                "ndjson" | "jsonl" => Self::Ndjson,
                _ => Self::Json,
            };
        }
        headers
            .get(header::ACCEPT)
            .and_then(|v| v.to_str().ok())
            .map(|accept| {
                let lower = accept.to_ascii_lowercase();
                if lower.contains("application/vnd.apache.arrow.stream") {
                    Self::Arrow
                } else if lower.contains("application/vnd.apache.parquet") {
                    Self::Parquet
                } else if lower.contains("text/csv") {
                    Self::Csv
                } else if lower.contains("application/x-ndjson")
                    || lower.contains("application/jsonl")
                {
                    Self::Ndjson
                } else {
                    Self::Json
                }
            })
            .unwrap_or(Self::Json)
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum ExportFormat {
    Csv,
    Parquet,
    Arrow,
}

impl ExportFormat {
    fn parse(raw: Option<&str>) -> Self {
        match raw.unwrap_or("csv").trim().to_ascii_lowercase().as_str() {
            "parquet" => Self::Parquet,
            "arrow" | "ipc" => Self::Arrow,
            _ => Self::Csv,
        }
    }

    const fn content_type(self) -> &'static str {
        match self {
            Self::Csv => "text/csv; charset=utf-8",
            Self::Parquet => "application/vnd.apache.parquet",
            Self::Arrow => "application/vnd.apache.arrow.stream",
        }
    }

    const fn extension(self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::Parquet => "parquet",
            Self::Arrow => "arrow",
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum AuditFormat {
    Json,
    Jsonl,
}

impl AuditFormat {
    fn parse(raw: Option<&str>) -> Self {
        match raw.map(str::trim) {
            Some(f) if f.eq_ignore_ascii_case("jsonl") || f.eq_ignore_ascii_case("ndjson") => {
                Self::Jsonl
            }
            _ => Self::Json,
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
enum HostAction<'a> {
    Init,
    SetRole,
    RefreshTickets,
    SyncCaps,
    Other(&'a str),
}

impl<'a> HostAction<'a> {
    fn from_path(path: &'a str) -> Self {
        match path {
            "/init" => Self::Init,
            "/set-role" => Self::SetRole,
            "/refresh-tickets" => Self::RefreshTickets,
            "/sync-caps" => Self::SyncCaps,
            other => Self::Other(other),
        }
    }

    const fn as_path(self) -> &'a str {
        match self {
            Self::Init => "/init",
            Self::SetRole => "/set-role",
            Self::RefreshTickets => "/refresh-tickets",
            Self::SyncCaps => "/sync-caps",
            Self::Other(p) => p,
        }
    }

    const fn forces_resync(self) -> bool {
        matches!(self, Self::Init | Self::RefreshTickets | Self::SyncCaps)
    }

    const fn enriches_caps(self) -> bool {
        matches!(self, Self::SetRole | Self::SyncCaps)
    }

    const fn should_record_replay(self) -> bool {
        !matches!(self, Self::SyncCaps)
    }
}

pub(crate) struct ActiveIslandSub {
    fingerprint: String,
    #[cfg(test)]
    ticket: String,
}

/// Session principal + role with compile-time distinction between interactive and locked roles.
#[derive(Debug, Clone)]
pub(crate) enum SessionIdentity {
    Unlocked { principal: String, role: String },
    Locked { principal: String, role: String },
}

impl SessionIdentity {
    fn default_unlocked() -> Self {
        Self::Unlocked {
            principal: "admin".to_owned(),
            role: "admin".to_owned(),
        }
    }

    fn from_authenticated(p: AuthenticatedPrincipal) -> Self {
        if p.is_role_locked() {
            Self::Locked {
                principal: p.subject,
                role: p.role,
            }
        } else {
            Self::Unlocked {
                principal: p.subject,
                role: p.role,
            }
        }
    }

    fn from_boot_query(boot_query: &str) -> Self {
        let norm = CedarAuthorizer::normalize_role(resolve_boot_role("", boot_query));
        Self::Unlocked {
            principal: norm.clone(),
            role: norm,
        }
    }

    fn principal(&self) -> &str {
        match self {
            Self::Unlocked { principal, .. } | Self::Locked { principal, .. } => principal,
        }
    }

    fn role(&self) -> &str {
        match self {
            Self::Unlocked { role, .. } | Self::Locked { role, .. } => role,
        }
    }

    const fn is_locked(&self) -> bool {
        matches!(self, Self::Locked { .. })
    }

    fn try_switch_role(&mut self, new_role: &str) {
        if let Self::Unlocked { principal, role } = self {
            let norm = CedarAuthorizer::normalize_role(new_role);
            *principal = norm.clone();
            *role = norm;
        }
    }
}

pub(crate) enum TeaLifecycle {
    Uninitialized,
    Running {
        model: OwnedRocModel,
        active_subs: HashMap<String, ActiveIslandSub>,
    },
}

impl TeaLifecycle {
    const fn is_uninitialized(&self) -> bool {
        matches!(self, Self::Uninitialized)
    }
}

pub(crate) struct SessionTeaState {
    lifecycle: TeaLifecycle,
    identity: SessionIdentity,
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
                lifecycle: TeaLifecycle::Uninitialized,
                identity: SessionIdentity::default_unlocked(),
                last_active: Instant::now(),
            }),
        }
    }
}

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) sessions: Arc<RwLock<HashMap<SessionId, Arc<SessionHandle>>>>,
    pub(crate) signer: TicketSigner,
    pub(crate) authn: JwtAuthenticator,
    pub(crate) oidc: Option<OidcClient>,
    pub(crate) deploy_env: DeployEnv,
    pub(crate) allowed_origins: AllowedOrigins,
    pub(crate) security: SecurityConfig,
    pub(crate) query_timeout: Duration,
    pub(crate) authz: CedarAuthorizer,
    pub(crate) session_secret: HmacSecret,
    pub(crate) flight_transport: FlightTransport,
    pub(crate) catalog: DataCatalog,
    pub(crate) df_engine: DataFusionEngine,
    pub(crate) paged_engine: PagedEngine,
    pub(crate) live_feed: LiveFeed,
    pub(crate) replay: Option<Arc<ReplayLog>>,
    pub(crate) started_at: Instant,
}

impl AppState {
    fn mint_session_id(&self) -> SessionId {
        let seq = SESSION_SEQ.fetch_add(1, Ordering::Relaxed);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let pid = std::process::id();
        let tag = self.session_secret.mac_bytes(&[
            &seq.to_le_bytes(),
            &nanos.to_le_bytes(),
            &pid.to_le_bytes(),
        ]);
        // 16 bytes -> 32 lowercase hex chars prefixed with "s_", valid for URL path & SessionId.
        use std::fmt::Write as _;
        let raw = tag[..16].iter().fold(String::from("s_"), |mut out, b| {
            let _ = write!(&mut out, "{b:02x}");
            out
        });
        SessionId::parse(raw).expect("minted hex session ID is always valid")
    }

    async fn get_or_create_session(&self, session_id: &SessionId) -> Arc<SessionHandle> {
        if let Some(existing) = self.sessions.read().await.get(session_id) {
            return existing.clone();
        }
        let mut map = self.sessions.write().await;
        map.entry(session_id.clone())
            .or_insert_with(|| Arc::new(SessionHandle::new()))
            .clone()
    }

    async fn evict_idle_sessions(&self, idle_ttl: Duration) -> usize {
        // Snapshot candidates without holding the map write lock across try_lock checks.
        let candidates: Vec<(SessionId, Arc<SessionHandle>)> = {
            let map = self.sessions.read().await;
            map.iter()
                .filter(|(_, h)| h.sse_tx.receiver_count() == 0)
                .map(|(k, h)| (k.clone(), h.clone()))
                .collect()
        };

        let to_remove: Vec<SessionId> = candidates
            .into_iter()
            .filter_map(|(id, handle)| {
                let guard = handle.tea.try_lock().ok()?;
                (guard.last_active.elapsed() >= idle_ttl && handle.sse_tx.receiver_count() == 0)
                    .then_some(id)
            })
            .collect();

        if to_remove.is_empty() {
            return 0;
        }

        let mut map = self.sessions.write().await;
        to_remove
            .into_iter()
            .filter(|id| {
                let still_idle = map.get(id).is_some_and(|h| {
                    h.sse_tx.receiver_count() == 0
                        && h.tea
                            .try_lock()
                            .is_ok_and(|g| g.last_active.elapsed() >= idle_ttl)
                });
                still_idle && map.remove(id).is_some()
            })
            .count()
    }
}

// ---------------------------------------------------------------------------
// Entry Point & Server Boot
// ---------------------------------------------------------------------------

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
    let _ = rustls::crypto::ring::default_provider().install_default();
    let _telemetry = query_core::telemetry::init_telemetry("roc-axum-host");

    let deploy_env = if std::env::var("APP_ENV").is_ok_and(|v| v.eq_ignore_ascii_case("production"))
    {
        DeployEnv::Production
    } else {
        DeployEnv::Development
    };
    let secret = match env_non_empty("TICKET_SECRET") {
        Some(s) => s,
        None if deploy_env.is_prod() => {
            anyhow::bail!("TICKET_SECRET must be set when APP_ENV=production")
        }
        None => "dev-only-secret".into(),
    };
    if deploy_env.is_prod() && secret == "dev-only-secret" {
        anyhow::bail!("refusing to run in production with default dev-only-secret");
    }

    let data_dir = std::env::var("DATA_DIR").unwrap_or_else(|_| ".".into());
    let bind_addr = std::env::var("BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:3000".into());
    let idle_ttl_secs: u64 = env_non_empty("SESSION_IDLE_TTL_SECS")
        .and_then(|v| v.parse().ok())
        .unwrap_or(DEFAULT_SESSION_IDLE_TTL_SECS);
    let idle_ttl = Duration::from_secs(idle_ttl_secs.max(1));

    let catalog = DataCatalog::new(&data_dir);
    let df_engine = DataFusionEngine::new(&data_dir);
    let paged_engine = PagedEngine::from_env();

    let query_timeout_secs: u64 = env_non_empty("QUERY_TIMEOUT_SECS")
        .and_then(|v| v.parse().ok())
        .unwrap_or(30);
    let query_timeout = Duration::from_secs(query_timeout_secs.max(1));

    let flight_transport = match env_non_empty("FLIGHT_ADDR") {
        Some(addr) => FlightTransport::Remote(connect_flight_channel(&addr, query_timeout)?),
        None => {
            tracing::info!(
                data_dir = %catalog.data_dir().display(),
                "FLIGHT_ADDR not set; streaming generic Arrow IPC from embedded DataFusion"
            );
            FlightTransport::Embedded
        }
    };

    let replay = env_non_empty("DEV_REPLAY_FILE").map(|path| {
        tracing::info!(path = %path, "recording & replaying sessions");
        Arc::new(ReplayLog::open(path))
    });

    let audit_path = std::env::var("AUDIT_LOG_FILE").ok();
    let audit = AuditLogger::open(audit_path.as_deref())?;
    if let Some(p) = audit.path_label() {
        tracing::info!(audit_log = %p, "writing structured Cedar JSONL audit trail");
    }

    let cedar_path = std::env::var("CEDAR_POLICY_FILE").ok();
    let authz = CedarAuthorizer::load_with_audit(cedar_path.as_deref(), audit)?;
    tracing::info!(
        policy_count = authz.policy_count(),
        source = %authz.source_label(),
        "loaded AWS Cedar policies (strict schema + partial-eval RLS enabled)"
    );

    let session_secret = HmacSecret::try_new(secret.as_bytes().to_vec())?;
    let authn = JwtAuthenticator::from_env()?;
    let oidc = OidcClient::from_env(session_secret.clone(), CookieSecurity::from(deploy_env))?;
    tracing::info!(
        mode = %authn.mode_label(),
        oidc_pkce = oidc.is_some(),
        "authentication configured"
    );

    let security = SecurityConfig::from_env(deploy_env);
    let allowed_origins = AllowedOrigins::from_env();

    let state = AppState {
        sessions: Arc::new(RwLock::new(HashMap::new())),
        signer: TicketSigner::from_secret(session_secret.clone()),
        authn,
        oidc,
        deploy_env,
        allowed_origins,
        security: security.clone(),
        query_timeout,
        authz,
        session_secret,
        flight_transport,
        catalog,
        df_engine,
        paged_engine,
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
                let _ = broadcast_sync_caps(&cedar_watch_state).await;
            }
        }
    });

    let shutdown_state = state.clone();
    let upload_router = Router::new()
        .route("/api/datasets/upload", post(api_datasets_upload))
        .layer(DefaultBodyLimit::max(32 * 1024 * 1024));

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
        .route(
            "/api/cedar/policies",
            get(api_cedar_policies).put(api_cedar_apply_policies),
        )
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
        .merge(upload_router)
        .layer(CompressionLayer::new())
        .layer(axum::middleware::from_fn_with_state(
            security,
            security_headers_middleware,
        ))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(&bind_addr).await?;
    tracing::info!(bind_addr = %bind_addr, "Listening on http://{bind_addr}");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    let dropped = {
        let mut map = shutdown_state.sessions.write().await;
        let n = map.len();
        map.clear();
        n
    };
    tracing::info!(
        sessions_released = dropped,
        "drained server cleanly (Roc TEA sessions released)"
    );
    Ok(())
}

async fn broadcast_sync_caps(app: &AppState) -> usize {
    let active_ids: Vec<SessionId> = app.sessions.read().await.keys().cloned().collect();
    let mut notified = 0usize;
    for sid in active_ids {
        if run_http_action_with_boot(app, &sid, HostAction::SyncCaps, "{}", "", None)
            .await
            .is_ok()
        {
            notified += 1;
        }
    }
    notified
}

fn connect_flight_channel(addr: &str, query_timeout: Duration) -> anyhow::Result<Channel> {
    use anyhow::Context as _;
    use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity};

    let base_ep = Endpoint::from_shared(addr.to_owned())?
        .connect_timeout(Duration::from_secs(5))
        .timeout(query_timeout)
        .tcp_keepalive(Some(Duration::from_secs(30)))
        .http2_keep_alive_interval(Duration::from_secs(30))
        .keep_alive_while_idle(true);

    let ep = match FlightTls::from_env(addr)? {
        FlightTls::Plaintext => {
            tracing::info!(
                flight_addr = %addr,
                tls = "plaintext",
                "connecting to Arrow Flight server (auto-reconnect enabled)"
            );
            base_ep
        }
        FlightTls::Tls {
            ca_cert_path,
            domain_override,
            mtls,
        } => {
            let tls = match ca_cert_path {
                Some(ca) => {
                    let pem = std::fs::read(&ca)
                        .with_context(|| format!("failed to read FLIGHT_TLS_CA_CERT={ca}"))?;
                    ClientTlsConfig::new().ca_certificate(Certificate::from_pem(pem))
                }
                None => ClientTlsConfig::new().with_webpki_roots(),
            };
            let tls = match domain_override {
                Some(domain) => tls.domain_name(domain),
                None => tls,
            };
            let (tls, mode_label) = match mtls {
                Some(MtlsPaths {
                    cert_path,
                    key_path,
                }) => {
                    let cert_pem = std::fs::read(&cert_path).with_context(|| {
                        format!("failed to read FLIGHT_TLS_CLIENT_CERT={cert_path}")
                    })?;
                    let key_pem = std::fs::read(&key_path).with_context(|| {
                        format!("failed to read FLIGHT_TLS_CLIENT_KEY={key_path}")
                    })?;
                    (tls.identity(Identity::from_pem(cert_pem, key_pem)), "mTLS")
                }
                None => (tls, "TLS"),
            };
            tracing::info!(
                flight_addr = %addr,
                tls = %mode_label,
                "connecting to Arrow Flight server (auto-reconnect enabled)"
            );
            base_ep.tls_config(tls)?
        }
    };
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
        () = ctrl_c => tracing::info!(signal = "SIGINT", "received shutdown signal, draining connections"),
        () = terminate => tracing::info!(signal = "SIGTERM", "received shutdown signal, draining connections"),
    }
}

// ---------------------------------------------------------------------------
// HTML & OIDC Routes
// ---------------------------------------------------------------------------

/// Serves `static/index.html` with a freshly minted per-tab session ID injected into
/// `__SESSION_ID__` so every open browser tab gets an isolated TEA session.
async fn serve_index(
    State(app): State<AppState>,
    headers: HeaderMap,
    RawQuery(raw_query): RawQuery,
) -> Response {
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
            tracing::error!(error = %err, "failed to read static/index.html");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                "Missing static/index.html",
            )
                .into_response();
        }
    };
    let session_id = app.mint_session_id();
    AxumHtml(template.replace("__SESSION_ID__", session_id.as_str())).into_response()
}

#[derive(serde::Deserialize)]
struct LoginQuery {
    #[serde(default)]
    next: Option<String>,
}

async fn serve_docs() -> Result<AxumHtml<String>, ApiError> {
    tokio::fs::read_to_string("static/docs.html")
        .await
        .map(AxumHtml)
        .map_err(|_| ApiError::NotFound)
}

async fn oidc_login(
    State(app): State<AppState>,
    Query(q): Query<LoginQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let oidc = app.oidc.as_ref().ok_or(ApiError::NotFound)?;
    let redirect = oidc
        .start_login(q.next.as_deref())
        .await
        .map_err(|err| {
            tracing::warn!(error = %format!("{err:#}"), "OIDC login start failed");
            ApiError::BadGateway
        })?;
    let headers = cookie_headers([redirect.tx_set_cookie]);
    Ok((headers, Redirect::temporary(&redirect.authorize_url)))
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
) -> Result<impl IntoResponse, ApiError> {
    let oidc = app.oidc.as_ref().ok_or(ApiError::NotFound)?;
    let cb = oidc
        .finish_callback(&headers, &q.code, &q.state, &app.authn)
        .await?;
    tracing::info!(
        principal = %cb.principal.subject,
        role = %cb.principal.role,
        "OIDC user signed in"
    );
    let out_headers = cookie_headers([cb.auth_set_cookie, cb.clear_tx_cookie]);
    Ok((out_headers, Redirect::temporary(cb.return_to.as_str())))
}

async fn oidc_logout(State(app): State<AppState>) -> impl IntoResponse {
    match &app.oidc {
        Some(oidc) => {
            let logout = oidc.logout_redirect().await;
            let headers = cookie_headers([logout.clear_auth_cookie, logout.clear_tx_cookie]);
            (headers, Redirect::temporary(&logout.target_url))
        }
        None => {
            let clear_auth = clear_auth_cookie_header(
                app.authn.cookie_name(),
                CookieSecurity::from(app.deploy_env),
            );
            (cookie_headers([clear_auth]), Redirect::temporary("/"))
        }
    }
}

async fn sse_stream(
    State(app): State<AppState>,
    AuthenticatedUser(principal): AuthenticatedUser,
    Path(session_id): Path<SessionId>,
    RawQuery(raw_query): RawQuery,
) -> Result<Sse<impl Stream<Item = Result<SseEvent, Infallible>>>, ApiError> {
    let query_clone = raw_query.unwrap_or_default();
    let session = app.get_or_create_session(&session_id).await;
    let rx = session.sse_tx.subscribe();

    let app_clone = app.clone();
    let sid_clone = session_id.clone();
    tokio::spawn(async move {
        let _ = run_http_action_with_boot(
            &app_clone,
            &sid_clone,
            HostAction::Init,
            "{}",
            &query_clone,
            Some(principal),
        )
        .await;
    });

    let stream = BroadcastStream::new(rx).filter_map(|res| res.ok().map(Ok));
    Ok(Sse::new(stream).keep_alive(KeepAlive::default()))
}

// ---------------------------------------------------------------------------
// OpenAPI, Health, Readiness & Unified Metrics Snapshot
// ---------------------------------------------------------------------------

fn build_openapi_spec() -> serde_json::Value {
    serde_json::json!({
        "openapi": "3.1.0",
        "info": {
            "title": "roc-axum-arrow API",
            "version": "2.12.0",
            "description": "Schema-agnostic financial data explorer combining Roc 0.1.0 TEA, Axum 0.8, Apache Arrow 60 IPC/Flight, DataFusion 56, and AWS Cedar 4.15 (RBAC + RLS + CLS)."
        },
        "paths": {
            "/docs": { "get": { "summary": "Air-gapped interactive OpenAPI 3.1 reference and live SQL console", "responses": { "200": { "description": "Interactive HTML documentation" } } } },
            "/healthz": { "get": { "summary": "Kubernetes liveness probe", "responses": { "200": { "description": "Process alive" } } } },
            "/readyz": { "get": { "summary": "Kubernetes readiness probe (Cedar + Arrow Flight gRPC connectivity)", "responses": { "200": { "description": "Ready" }, "503": { "description": "Upstream Arrow Flight unreachable" } } } },
            "/api/version": { "get": { "summary": "Runtime build version, uptime, and engine metadata", "responses": { "200": { "description": "Version metadata JSON" } } } },
            "/metrics": { "get": { "summary": "JSON runtime/Cedar/cache/latency metrics (or Prometheus text when Accept: text/plain)", "responses": { "200": { "description": "Metrics snapshot" } } } },
            "/metrics/prometheus": { "get": { "summary": "Prometheus 0.0.4 exposition metrics (including query latency histogram)", "responses": { "200": { "description": "Prometheus metrics text" } } } },
            "/api/datasets": { "get": { "summary": "Cedar-authorized dynamic DATA_DIR dataset catalog discovery (Parquet/CSV format, byte size, SQL alias, RLS/CLS metadata)", "responses": { "200": { "description": "Authorized dataset list" }, "401": { "description": "Unauthenticated" } } } },
            "/api/datasets/upload": { "post": { "summary": "Admin-only validated .csv/.parquet dataset upload into DATA_DIR (Action::ViewAudit, atomic write, zero restart)", "parameters": [{ "name": "name", "in": "query", "required": true, "schema": { "type": "string" } }], "responses": { "201": { "description": "Dataset uploaded and indexed" }, "400": { "description": "Invalid filename or corrupt CSV/Parquet payload" }, "403": { "description": "Denied by Cedar" } } } },
            "/api/schema": { "get": { "summary": "Cedar-scoped SQL table & column schema introspection (Action::SqlQuery)", "responses": { "200": { "description": "Authorized tables & columns" }, "401": { "description": "Unauthenticated" }, "403": { "description": "Denied by Cedar" } } } },
            "/api/query": { "post": { "summary": "Stateless authenticated Read-Only DataFusion/Flight SQL API (JSON, NDJSON, CSV, Parquet, or zero-copy Arrow IPC stream) with per-table Cedar RLS + CLS views", "parameters": [{ "name": "format", "in": "query", "schema": { "type": "string", "enum": ["json", "ndjson", "csv", "parquet", "arrow"], "default": "json" } }, { "name": "limit", "in": "query", "schema": { "type": "integer", "default": 1000, "maximum": 50000 } }, { "name": "explain", "in": "query", "schema": { "type": "boolean", "default": false } }], "responses": { "200": { "description": "Query result rows or Arrow IPC stream" }, "400": { "description": "Invalid/write SQL" }, "401": { "description": "Unauthenticated" }, "403": { "description": "Denied by Cedar" }, "408": { "description": "Query timeout" }, "429": { "description": "Rate limit exceeded" } } } },
            "/api/cedar/policies": { "get": { "summary": "Admin-only inspection of the active AWS Cedar policy set source (Action::ViewAudit)", "responses": { "200": { "description": "Active policy metadata and source text" }, "403": { "description": "Denied by Cedar" } } }, "put": { "summary": "Admin-only strict-schema validate, atomic save, and live SSE hot-reload of CEDAR_POLICY_FILE (Action::ViewAudit)", "responses": { "200": { "description": "Policy applied and hot-reloaded across active sessions" }, "400": { "description": "Cedar syntax or strict schema validation error" }, "403": { "description": "Denied by Cedar" }, "409": { "description": "Active policy source is embedded/read-only" } } } },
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

async fn openapi_spec(headers: HeaderMap) -> Response {
    if headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.trim() == OPENAPI_ETAG)
    {
        return (StatusCode::NOT_MODIFIED, [(header::ETAG, OPENAPI_ETAG)]).into_response();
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

async fn api_version(State(app): State<AppState>) -> impl IntoResponse {
    Json(serde_json::json!({
        "name": "roc-axum-arrow",
        "version": "2.12.0",
        "uptime_secs": app.started_at.elapsed().as_secs(),
        "flight_enabled": app.flight_transport.is_remote(),
        "authn_mode": app.authn.mode_label(),
        "authz_engine": "cedar-4.15",
        "cedar_policies": app.authz.policy_count(),
        "query_engine": app.paged_engine.label(),
    }))
}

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
    if let Some(ch) = app.flight_transport.channel() {
        let probe = tokio::time::timeout(Duration::from_secs(2), async move {
            let mut client = flight_ws::traced_flight_client(ch, None);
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

/// Immutable point-in-time metrics snapshot rendered purely as Prometheus text or JSON.
struct MetricsSnapshot {
    active_sessions: usize,
    cached_datasets: usize,
    query_cache_entries: usize,
    query_cache_hits: u64,
    query_cache_misses: u64,
    live_subscribers: u64,
    query_engine: &'static str,
    authn_mode: &'static str,
    oidc_pkce_enabled: bool,
    cedar_policies: usize,
    cedar_source: String,
    cedar_reloads: u64,
    audit: AuditStats,
    audit_log_file: Option<String>,
    flight_enabled: bool,
    rate_limited_total: u64,
    query_timeout_secs: u64,
    query_latency: LatencySnapshot,
    http_metrics: HttpMetricsSnapshot,
}

impl MetricsSnapshot {
    async fn collect(app: &AppState) -> Self {
        let _ = app.authz.reload_if_changed();
        let active_sessions = app.sessions.read().await.len();
        let (query_cache_entries, query_cache_hits, query_cache_misses) =
            app.catalog.query_cache_stats();
        Self {
            active_sessions,
            cached_datasets: app.catalog.cached_dataset_count(),
            query_cache_entries,
            query_cache_hits,
            query_cache_misses,
            live_subscribers: app.live_feed.active_subscriber_count(),
            query_engine: app.paged_engine.label(),
            authn_mode: app.authn.mode_label(),
            oidc_pkce_enabled: app.oidc.is_some(),
            cedar_policies: app.authz.policy_count(),
            cedar_source: app.authz.source_label(),
            cedar_reloads: app.authz.reload_count(),
            audit: app.authz.audit_stats(),
            audit_log_file: app.authz.audit_log_path().map(str::to_owned),
            flight_enabled: app.flight_transport.is_remote(),
            rate_limited_total: app.security.total_rate_limited(),
            query_timeout_secs: app.query_timeout.as_secs(),
            query_latency: app.security.query_latency.snapshot(),
            http_metrics: app.security.http_metrics.snapshot(),
        }
    }

    fn to_prometheus(&self) -> String {
        use std::fmt::Write as _;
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
            active_sessions = self.active_sessions,
            cached_datasets = self.cached_datasets,
            query_cache_entries = self.query_cache_entries,
            query_cache_hits = self.query_cache_hits,
            query_cache_misses = self.query_cache_misses,
            live_subscribers = self.live_subscribers,
            cedar_policies = self.cedar_policies,
            cedar_reloads = self.cedar_reloads,
            allow = self.audit.allow_total,
            allow_rls = self.audit.allow_rls_total,
            deny = self.audit.deny_total,
            flight_enabled = usize::from(self.flight_enabled),
            rate_limited = self.rate_limited_total,
            active_ws = self.http_metrics.active_ws,
            http_2xx = self.http_metrics.status_2xx,
            http_3xx = self.http_metrics.status_3xx,
            http_4xx = self.http_metrics.status_4xx,
            http_5xx = self.http_metrics.status_5xx,
        );
        for (bound, c) in self
            .query_latency
            .bounds_ms
            .iter()
            .zip(self.query_latency.cumulative_counts.iter())
        {
            let _ = writeln!(
                &mut out,
                "roc_arrow_query_duration_ms_bucket{{le=\"{bound}\"}} {c}"
            );
        }
        let inf_count = self
            .query_latency
            .cumulative_counts
            .last()
            .copied()
            .unwrap_or(0);
        let _ = writeln!(
            &mut out,
            "roc_arrow_query_duration_ms_bucket{{le=\"+Inf\"}} {inf_count}"
        );
        let _ = writeln!(
            &mut out,
            "roc_arrow_query_duration_ms_sum {:.3}",
            self.query_latency.sum_ms
        );
        let _ = writeln!(
            &mut out,
            "roc_arrow_query_duration_ms_count {}",
            self.query_latency.count
        );
        out
    }

    fn to_json(&self) -> serde_json::Value {
        serde_json::json!({
            "active_sessions": self.active_sessions,
            "cached_datasets": self.cached_datasets,
            "query_cache_entries": self.query_cache_entries,
            "query_cache_hits": self.query_cache_hits,
            "query_cache_misses": self.query_cache_misses,
            "live_subscribers": self.live_subscribers,
            "query_engine": self.query_engine,
            "authn_mode": self.authn_mode,
            "oidc_pkce_enabled": self.oidc_pkce_enabled,
            "authz_engine": "cedar-4.15",
            "cedar_policies": self.cedar_policies,
            "cedar_source": self.cedar_source,
            "cedar_reloads": self.cedar_reloads,
            "audit_allow_total": self.audit.allow_total,
            "audit_allow_rls_total": self.audit.allow_rls_total,
            "audit_deny_total": self.audit.deny_total,
            "audit_log_file": self.audit_log_file,
            "rate_limited_total": self.rate_limited_total,
            "query_timeout_secs": self.query_timeout_secs,
            "query_latency_ms": self.query_latency,
            "http_metrics": self.http_metrics,
        })
    }
}

async fn metrics_prometheus(State(app): State<AppState>) -> impl IntoResponse {
    let snap = MetricsSnapshot::collect(&app).await;
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        snap.to_prometheus(),
    )
}

async fn metrics(State(app): State<AppState>, headers: HeaderMap) -> Response {
    let snap = MetricsSnapshot::collect(&app).await;
    let wants_prom = headers
        .get(header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|a| a.contains("text/plain") || a.contains("openmetrics"));
    if wants_prom {
        (
            [(
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            )],
            snap.to_prometheus(),
        )
            .into_response()
    } else {
        Json(snap.to_json()).into_response()
    }
}

// ---------------------------------------------------------------------------
// Cedar Governance, Dataset Catalog & Stateless SQL API Endpoints
// ---------------------------------------------------------------------------

#[derive(serde::Deserialize)]
struct AuditRecentQuery {
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    format: Option<String>,
}

/// Cedar-authorized (`Action::"ViewAudit"`) recent audit log endpoint (`GET /audit/recent`).
async fn audit_recent(
    State(app): State<AppState>,
    _admin: AuthorizedAdmin,
    Query(q): Query<AuditRecentQuery>,
) -> Response {
    let events = app.authz.recent_audit_events(q.limit.unwrap_or(100));
    match AuditFormat::parse(q.format.as_deref()) {
        AuditFormat::Jsonl => (
            [(header::CONTENT_TYPE, "application/x-ndjson; charset=utf-8")],
            to_ndjson(events),
        )
            .into_response(),
        AuditFormat::Json => Json(serde_json::json!({
            "stats": app.authz.audit_stats(),
            "events": events,
        }))
        .into_response(),
    }
}

/// Cedar-authorized dynamic dataset catalog discovery (`GET /api/datasets`).
async fn api_datasets(
    State(app): State<AppState>,
    AuthenticatedUser(principal): AuthenticatedUser,
) -> Result<impl IntoResponse, ApiError> {
    let discovered = app
        .catalog
        .list_datasets()
        .map_err(|_| ApiError::Internal)?;

    let visible: Vec<serde_json::Value> = discovered
        .into_iter()
        .filter_map(|d| {
            let rls_predicates = match app.authz.authorize_principal(
                &principal.subject,
                &principal.role,
                AuthzAction::Query,
                &d.dataset,
                AuditMode::Skip,
            ) {
                AuthzDecision::Deny => return None,
                AuthzDecision::AllowUnrestricted => Vec::new(),
                AuthzDecision::AllowWithRls(preds) => preds,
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
            Some(serde_json::json!({
                "dataset": d.dataset,
                "alias": d.alias,
                "format": d.format,
                "size_bytes": d.size_bytes,
                "can_export": caps.can_export,
                "can_live_tape": caps.can_live_tape,
                "rls_predicates": rls_predicates,
                "denied_columns": denied_columns,
            }))
        })
        .collect();

    Ok(Json(serde_json::json!({
        "principal": principal.subject,
        "role": principal.role,
        "datasets": visible,
    })))
}

/// Cedar-scoped schema introspection endpoint (`GET /api/schema`).
async fn api_schema(
    State(app): State<AppState>,
    AuthenticatedUser(principal): AuthenticatedUser,
) -> Result<impl IntoResponse, ApiError> {
    let decision = app.authz.authorize_principal(
        &principal.subject,
        &principal.role,
        AuthzAction::SqlQuery,
        datafusion_engine::SQL_WORKBENCH_DATASET,
        AuditMode::Record,
    );
    if !decision.is_allowed() {
        return Err(ApiError::Forbidden);
    }
    let tables = app.catalog.sql_logical_tables();
    let scopes = app
        .authz
        .sql_table_scopes_for_tables(&principal.subject, &principal.role, &tables);
    let audit_tbl = app
        .authz
        .can_view_audit(&principal.subject, &principal.role)
        .then(|| app.authz.audit_record_batch().ok())
        .flatten();
    let schema_tables = app
        .df_engine
        .introspect_scoped_schema(&app.catalog, &scopes, audit_tbl)
        .await
        .map_err(|_| ApiError::Internal)?;
    Ok(Json(serde_json::json!({
        "principal": principal.subject,
        "role": principal.role,
        "tables": schema_tables,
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

fn attach_query_meta_headers(resp: &mut Response, elapsed: f64, row_count: usize, role: &str) {
    let h = resp.headers_mut();
    if let Ok(v) = HeaderValue::from_str(&format!("{elapsed:.2}")) {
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
async fn api_query(
    State(app): State<AppState>,
    _origin: SameOrigin,
    AuthenticatedUser(principal): AuthenticatedUser,
    request_id: Option<axum::Extension<security::RequestId>>,
    headers: HeaderMap,
    Query(q): Query<ApiQueryParams>,
    Json(body): Json<ApiQueryBody>,
) -> Result<Response, ApiError> {
    let req_id_str = request_id.map(|axum::Extension(r)| r.as_str().to_owned());
    let client_key = ClientKey::from_headers(&headers);
    if let RateLimitOutcome::Throttled { retry_after } =
        app.security.export_limiter.check(client_key.as_str())
    {
        return Err(ApiError::TooManyRequests(retry_after));
    }

    let decision = app.authz.authorize_principal(
        &principal.subject,
        &principal.role,
        AuthzAction::SqlQuery,
        datafusion_engine::SQL_WORKBENCH_DATASET,
        AuditMode::Record,
    );
    if !decision.is_allowed() {
        return Err(ApiError::Forbidden);
    }

    let raw_sql = if q.explain.unwrap_or(false) {
        let trimmed = body.sql.trim();
        if trimmed.to_ascii_lowercase().starts_with("explain ") {
            trimmed.to_owned()
        } else {
            format!("EXPLAIN {trimmed}")
        }
    } else {
        body.sql
    };

    let cleaned_sql = datafusion_engine::validate_readonly_sql(&raw_sql)
        .map_err(|err| ApiError::BadRequest(format!("{err:#}")))?;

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
        .then(|| app.flight_transport.channel())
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
        let ticket_bytes = serde_json::to_vec(&ticket_payload).map_err(|_| ApiError::Internal)?;
        let (schema_opt, batches) = tokio::time::timeout(app.query_timeout, async move {
            let mut client = flight_ws::traced_flight_client(ch, req_id_str.as_deref());
            flight_ws::collect_flight_batches(&mut client, ticket_bytes).await
        })
        .await
        .map_err(|_| ApiError::RequestTimeout)?
        .map_err(|err| ApiError::BadRequest(format!("{err:#}")))?;
        (schema_opt.ok_or(ApiError::NoContent)?, batches)
    } else {
        let audit_tbl = app
            .authz
            .can_view_audit(&principal.subject, &principal.role)
            .then(|| app.authz.audit_record_batch().ok())
            .flatten();
        tokio::time::timeout(
            app.query_timeout,
            app.df_engine
                .execute_readonly_sql(&app.catalog, &cleaned_sql, &scopes, audit_tbl),
        )
        .await
        .map_err(|_| ApiError::RequestTimeout)?
        .map_err(|err| ApiError::BadRequest(format!("{err:#}")))?
    };

    let elapsed = t0.elapsed();
    app.security.query_latency.observe(elapsed);
    let elapsed_ms_val = duration_to_rounded_ms(elapsed);
    let total_batch_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    let format = QueryFormat::negotiate(q.format.as_deref(), &headers);

    let (mut resp, reported_rows) = match format {
        QueryFormat::Csv => {
            let data =
                DataCatalog::export_batches_to_csv(&batches).map_err(|_| ApiError::Internal)?;
            (
                ([(header::CONTENT_TYPE, "text/csv; charset=utf-8")], data).into_response(),
                total_batch_rows,
            )
        }
        QueryFormat::Parquet => {
            let data = DataCatalog::export_batches_to_parquet(schema, &batches)
                .map_err(|_| ApiError::Internal)?;
            (
                (
                    [(header::CONTENT_TYPE, "application/vnd.apache.parquet")],
                    data,
                )
                    .into_response(),
                total_batch_rows,
            )
        }
        QueryFormat::Arrow => {
            let data = DataCatalog::export_batches_to_arrow_ipc(schema, &batches)
                .map_err(|_| ApiError::Internal)?;
            (
                (
                    [(header::CONTENT_TYPE, "application/vnd.apache.arrow.stream")],
                    data,
                )
                    .into_response(),
                total_batch_rows,
            )
        }
        QueryFormat::Ndjson => {
            let rows = DataCatalog::export_batches_to_json_rows(&schema, &batches, max_rows);
            let row_count = rows.len();
            (
                (
                    [(header::CONTENT_TYPE, "application/x-ndjson; charset=utf-8")],
                    to_ndjson(rows),
                )
                    .into_response(),
                row_count,
            )
        }
        QueryFormat::Json => {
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
                    "elapsed_ms": elapsed_ms_val,
                    "columns": cols,
                    "rows": rows,
                }))
                .into_response(),
                row_count,
            )
        }
    };
    attach_query_meta_headers(&mut resp, elapsed_ms_val, reported_rows, &principal.role);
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
async fn api_cedar_check(
    State(app): State<AppState>,
    _origin: SameOrigin,
    _admin: AuthorizedAdmin,
    Json(req): Json<CedarCheckRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let action: AuthzAction = req
        .action
        .parse()
        .map_err(|_| ApiError::BadRequest(format!("unknown Cedar action: {}", req.action)))?;
    let eff_principal = Some(req.principal.trim())
        .filter(|s| !s.is_empty())
        .unwrap_or(req.role.as_str());

    let decision = app.authz.authorize_principal(
        eff_principal,
        &req.role,
        action,
        &req.dataset,
        AuditMode::Skip,
    );
    let (decision_label, rls_predicates) = match decision {
        AuthzDecision::AllowUnrestricted => ("allow", Vec::new()),
        AuthzDecision::AllowWithRls(preds) => ("allow_rls", preds),
        AuthzDecision::Deny => ("deny", Vec::new()),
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
async fn api_cedar_validate(
    _origin: SameOrigin,
    _admin: AuthorizedAdmin,
    Json(req): Json<CedarValidateRequest>,
) -> Result<impl IntoResponse, ApiError> {
    if req.policy.len() > 256 * 1024 {
        return Err(ApiError::BadRequestJson(serde_json::json!({
            "valid": false,
            "error": "candidate policy exceeds 256 KiB limit",
        })));
    }

    let candidate = CedarAuthorizer::from_policy_str(&req.policy).map_err(|err| {
        ApiError::BadRequestJson(serde_json::json!({
            "valid": false,
            "error": format!("{err:#}"),
        }))
    })?;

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
    })))
}

fn build_cedar_matrix(authz: &CedarAuthorizer, datasets: &[String]) -> Vec<serde_json::Value> {
    CEDAR_PREVIEW_ROLES
        .into_iter()
        .flat_map(|role| {
            datasets.iter().map(move |ds| {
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
                    AuthzDecision::AllowWithRls(preds) => preds,
                    AuthzDecision::AllowUnrestricted | AuthzDecision::Deny => Vec::new(),
                };
                serde_json::json!({
                    "role": role,
                    "dataset": ds,
                    "can_query": caps.can_query,
                    "can_export": caps.can_export,
                    "can_live_tape": caps.can_live_tape,
                    "can_sql_query": caps.can_sql_query,
                    "rls_predicate_count": rls_predicates.len(),
                    "rls_predicates": rls_predicates,
                    "denied_columns": denied_cols,
                })
            })
        })
        .collect()
}

/// Admin-only live RBAC × RLS × CLS governance matrix across all discovered `DATA_DIR` datasets.
async fn api_cedar_matrix(
    State(app): State<AppState>,
    _admin: AuthorizedAdmin,
) -> impl IntoResponse {
    let datasets: Vec<String> = app
        .catalog
        .sql_logical_tables()
        .into_iter()
        .map(|(_, ds)| ds)
        .collect();
    let matrix = build_cedar_matrix(&app.authz, &datasets);
    Json(serde_json::json!({
        "source": app.authz.source_label(),
        "policy_count": app.authz.policy_count(),
        "reload_count": app.authz.reload_count(),
        "roles": CEDAR_PREVIEW_ROLES,
        "datasets": datasets,
        "matrix": matrix,
    }))
}

#[derive(serde::Deserialize)]
struct UploadDatasetQuery {
    name: String,
}

/// Admin-only validated `.csv`/`.parquet` upload straight into `DATA_DIR` (`POST /api/datasets/upload`).
/// When `FLIGHT_ADDR` is configured, also forwards the validated bytes to `flight-server` over
/// Arrow Flight `DoAction("upload_dataset")` for zero-shared-volume distributed parity.
async fn api_datasets_upload(
    State(app): State<AppState>,
    _origin: SameOrigin,
    _admin: AuthorizedAdmin,
    headers: HeaderMap,
    Query(q): Query<UploadDatasetQuery>,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ApiError> {
    let catalog = app.catalog.clone();
    let name = q.name;
    let body_for_flight = body.clone();
    let uploaded = tokio::task::spawn_blocking(move || catalog.save_uploaded_dataset(&name, body))
        .await
        .map_err(|_| ApiError::Internal)?
        .map_err(|err| match err {
            UploadError::EmptyPayload
            | UploadError::InvalidName(_)
            | UploadError::CorruptCsv(_)
            | UploadError::CorruptParquet(_) => ApiError::BadRequest(err.to_string()),
            UploadError::Io(e) => {
                tracing::error!(error = %e, "failed to persist uploaded dataset");
                ApiError::Internal
            }
        })?;

    let req_id = headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let flight_synced = if let Some(ch) = app.flight_transport.channel() {
        flight_ws::upload_dataset_via_flight(
            ch,
            &uploaded.dataset,
            body_for_flight.as_ref(),
            req_id.as_deref(),
        )
        .await
        .map_err(|err| {
            tracing::error!(
                dataset = %uploaded.dataset,
                error = %err,
                "failed to replicate uploaded dataset to Arrow Flight server"
            );
            ApiError::Internal
        })?;
        true
    } else {
        false
    };

    tracing::info!(
        dataset = %uploaded.dataset,
        alias = %uploaded.alias,
        format = %uploaded.format,
        row_count = uploaded.row_count,
        size_bytes = uploaded.size_bytes,
        flight_synced = flight_synced,
        "admin uploaded dataset into DATA_DIR"
    );
    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({
            "uploaded": uploaded.uploaded,
            "dataset": uploaded.dataset,
            "alias": uploaded.alias,
            "format": uploaded.format,
            "size_bytes": uploaded.size_bytes,
            "row_count": uploaded.row_count,
            "columns": uploaded.columns,
            "flight_synced": flight_synced,
        })),
    ))
}

/// Admin-only read-only inspection of the active AWS Cedar policy set (`GET /api/cedar/policies`).
async fn api_cedar_policies(
    State(app): State<AppState>,
    _admin: AuthorizedAdmin,
) -> impl IntoResponse {
    Json(serde_json::json!({
        "source": app.authz.source_label(),
        "writable": app.authz.is_file_backed(),
        "policy_count": app.authz.policy_count(),
        "reload_count": app.authz.reload_count(),
        "policy_text": app.authz.policy_source_text(),
    }))
}

/// Admin-only strict-schema validate, atomic save, and live SSE hot-reload (`PUT /api/cedar/policies`).
async fn api_cedar_apply_policies(
    State(app): State<AppState>,
    _origin: SameOrigin,
    _admin: AuthorizedAdmin,
    Json(body): Json<CedarValidateRequest>,
) -> Result<impl IntoResponse, ApiError> {
    if body.policy.len() > 256 * 1024 {
        return Err(ApiError::BadRequest(
            "policy payload exceeds 256 KiB limit".into(),
        ));
    }
    let (policy_count, reload_count) = app.authz.apply_policy_str(&body.policy).map_err(|err| {
        match err {
            PolicyApplyError::InvalidPolicy(msg) => ApiError::BadRequestJson(serde_json::json!({
                "applied": false,
                "valid": false,
                "error": msg,
            })),
            PolicyApplyError::ReadOnlySource => ApiError::Conflict(err.to_string()),
            PolicyApplyError::Io(e) => {
                tracing::error!(error = %e, "failed to write CEDAR_POLICY_FILE");
                ApiError::Internal
            }
        }
    })?;
    let notified_sessions = broadcast_sync_caps(&app).await;
    Ok(Json(serde_json::json!({
        "applied": true,
        "valid": true,
        "source": app.authz.source_label(),
        "policy_count": policy_count,
        "reload_count": reload_count,
        "notified_sessions": notified_sessions,
    })))
}

/// Admin-only immediate AWS Cedar policy hot-reload trigger (`POST /api/cedar/reload`).
async fn api_cedar_reload(
    State(app): State<AppState>,
    _origin: SameOrigin,
    _admin: AuthorizedAdmin,
) -> impl IntoResponse {
    let reloaded = app.authz.reload_if_changed();
    let notified_sessions = if reloaded {
        broadcast_sync_caps(&app).await
    } else {
        0
    };
    Json(serde_json::json!({
        "reloaded": reloaded,
        "source": app.authz.source_label(),
        "policy_count": app.authz.policy_count(),
        "reload_count": app.authz.reload_count(),
        "notified_sessions": notified_sessions,
    }))
}

// ---------------------------------------------------------------------------
// Ticket-Authenticated Filtered Export
// ---------------------------------------------------------------------------

#[derive(serde::Deserialize)]
struct ExportQuery {
    ticket: String,
    #[serde(default)]
    format: Option<String>,
}

/// Ticket-authenticated + Cedar-authorized filtered export (`GET /export?ticket=...&format=csv|parquet|arrow`).
async fn export_filtered(
    State(app): State<AppState>,
    request_id: Option<axum::Extension<security::RequestId>>,
    headers: HeaderMap,
    Query(q): Query<ExportQuery>,
) -> Result<Response, ApiError> {
    let req_id_str = request_id.map(|axum::Extension(r)| r.as_str().to_owned());
    let t0 = Instant::now();
    let client_key = ClientKey::from_headers(&headers);
    if let RateLimitOutcome::Throttled { retry_after } =
        app.security.export_limiter.check(client_key.as_str())
    {
        return Err(ApiError::TooManyRequests(retry_after));
    }

    let verified = app
        .signer
        .verify(&q.ticket)
        .map_err(|_| ApiError::Unauthorized)?;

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
            .map_err(|_| ApiError::Forbidden)?;
    }
    let authorized = verified
        .authorize(&app.authz, AuthzAction::Export)
        .map_err(|_| ApiError::Forbidden)?;
    let claims = authorized.claims();

    let format = ExportFormat::parse(q.format.as_deref());
    let catalog = app.catalog.clone();
    let dataset = claims.dataset.clone();
    let filter = claims.filter.clone();
    let stem = sanitize_filename_stem(
        dataset
            .strip_suffix(".csv")
            .or_else(|| dataset.strip_suffix(".parquet"))
            .unwrap_or("export"),
    );

    let flt_lower = filter.to_ascii_lowercase();
    let uses_host_virtual_table = dataset == datafusion_engine::SQL_WORKBENCH_DATASET
        && (flt_lower.contains("audit_events") || flt_lower.contains("information_schema"));
    let (raw_schema, raw_batches) =
        if let Some(ch) = (!uses_host_virtual_table)
            .then(|| app.flight_transport.channel())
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
                .map_err(|_| ApiError::Internal)?;
            let mut client = flight_ws::traced_flight_client(ch, req_id_str.as_deref());
            let (schema_opt, batches) =
                flight_ws::collect_flight_batches(&mut client, flight_ticket_bytes)
                    .await
                    .map_err(|_| ApiError::BadGateway)?;
            (schema_opt.ok_or(ApiError::NoContent)?, batches)
        } else if dataset == datafusion_engine::SQL_WORKBENCH_DATASET {
            let sql = datafusion_engine::extract_sql_from_filter(&filter)
                .ok_or_else(|| ApiError::BadRequest("missing SQL in ticket filter".into()))?;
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
            .map_err(|_| ApiError::RequestTimeout)?
            .map_err(|err| ApiError::BadRequest(format!("{err:#}")))?
        } else {
            app.df_engine
                .query_batches(&catalog, &dataset, &filter)
                .await
                .map_err(|_| ApiError::Internal)?
        };

    // Enforce AWS Cedar Column-Level Security (CLS) fail-closed before serializing bytes.
    let cls = app
        .authz
        .project_schema_cls(
            &raw_schema,
            authorized.effective_principal(),
            &claims.role,
            &claims.dataset,
        )
        .map_err(|_| ApiError::Internal)?;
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
        .map_err(|_| ApiError::Internal)?;

    let bytes = match format {
        ExportFormat::Parquet => DataCatalog::export_batches_to_parquet(schema, &batches)
            .map_err(|_| ApiError::Internal)?,
        ExportFormat::Arrow => DataCatalog::export_batches_to_arrow_ipc(schema, &batches)
            .map_err(|_| ApiError::Internal)?,
        ExportFormat::Csv => {
            DataCatalog::export_batches_to_csv(&batches).map_err(|_| ApiError::Internal)?
        }
    };

    let elapsed = t0.elapsed();
    app.security.query_latency.observe(elapsed);
    let elapsed_ms_val = duration_to_rounded_ms(elapsed);
    let filename = format!("{stem}-filtered.{}", format.extension());

    let mut out_headers = HeaderMap::new();
    out_headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(format.content_type()),
    );
    let disposition = HeaderValue::from_str(&format!("attachment; filename=\"{filename}\""))
        .map_err(|_| ApiError::Internal)?;
    out_headers.insert(header::CONTENT_DISPOSITION, disposition);

    let mut resp = (out_headers, bytes).into_response();
    attach_query_meta_headers(&mut resp, elapsed_ms_val, exported_rows, &claims.role);
    Ok(resp)
}

// ---------------------------------------------------------------------------
// Per-Tab Pure-Roc TEA Dispatch & Declarative Subscription Reconciliation
// ---------------------------------------------------------------------------

async fn handle_action(
    State(app): State<AppState>,
    _origin: SameOrigin,
    headers: HeaderMap,
    Path((session_id, path)): Path<(SessionId, String)>,
    ReadSignals(signals): ReadSignals<serde_json::Value>,
) -> Result<StatusCode, ApiError> {
    let path_owned = format!("/{path}");
    let action = HostAction::from_path(&path_owned);
    let auth_principal = if app.authn.is_jwt_enabled() {
        Some(app.authn.authenticate(&headers, "").await?)
    } else if headers.get("x-auth-role").is_some() {
        app.authn.authenticate(&headers, "").await.ok()
    } else {
        None
    };

    // Block client-side role spoofing when authenticated via JWT or locked header role.
    if action == HostAction::SetRole {
        if auth_principal.as_ref().is_some_and(|p| p.is_role_locked()) {
            return Err(ApiError::Forbidden);
        }
        if let Some(existing) = app.sessions.read().await.get(&session_id).cloned()
            && existing.tea.lock().await.identity.is_locked()
        {
            return Err(ApiError::Forbidden);
        }
    }

    let signals_json = signals.to_string();
    run_http_action_with_boot(&app, &session_id, action, &signals_json, "", auth_principal)
        .await
        .map_err(|err| {
            tracing::error!(action = %path_owned, error = %format!("{err:#}"), "TEA action error");
            ApiError::Internal
        })?;
    Ok(StatusCode::NO_CONTENT)
}

/// Runs a single TEA transition + follow-up commands + declarative subscription diffing
/// while holding the per-session mutex.
async fn run_http_action_with_boot(
    app: &AppState,
    session_id: &SessionId,
    action: HostAction<'_>,
    signals_json: &str,
    boot_query: &str,
    auth_principal: Option<AuthenticatedPrincipal>,
) -> anyhow::Result<()> {
    let session = app.get_or_create_session(session_id).await;
    let mut tea = session.tea.lock().await;
    tea.last_active = Instant::now();

    // Synchronize host-tracked Cedar identity with JWT/header auth & `/set-role`.
    if let Some(p) = auth_principal
        && (tea.lifecycle.is_uninitialized() || p.is_role_locked())
    {
        tea.identity = SessionIdentity::from_authenticated(p);
    } else if tea.lifecycle.is_uninitialized() {
        tea.identity = SessionIdentity::from_boot_query(boot_query);
    }

    if action == HostAction::SetRole
        && let Ok(v) = serde_json::from_str::<serde_json::Value>(signals_json)
        && let Some(r) = v.get("role").and_then(|x| x.as_str())
    {
        tea.identity.try_switch_role(r);
    }

    let live_caps = app.authz.capabilities_for_principal(
        tea.identity.principal(),
        tea.identity.role(),
        LIVE_TAPE_DATASET,
    );
    let can_live_tape_str = if live_caps.can_live_tape {
        "true"
    } else {
        "false"
    };
    let can_sql_query_str = if live_caps.can_sql_query {
        "true"
    } else {
        "false"
    };

    let effective_signals = if action.enriches_caps() {
        let s1 = inject_json_str_field(signals_json, "canLiveTape", can_live_tape_str);
        inject_json_str_field(&s1, "canSqlQuery", can_sql_query_str)
    } else {
        signals_json.to_owned()
    };

    let prev_lifecycle = std::mem::replace(&mut tea.lifecycle, TeaLifecycle::Uninitialized);
    let (next_model, active_subs, cmds, subs) = match prev_lifecycle {
        TeaLifecycle::Running { model, active_subs } => {
            let path_owned = action.as_path().to_owned();
            let signals_owned = effective_signals.clone();
            let out = tokio::task::spawn_blocking(move || {
                ffi::update_tea(
                    model,
                    HostEvent::HttpAction {
                        path: &path_owned,
                        signals_json: &signals_owned,
                    },
                )
            })
            .await??;
            if let Some(replay) = &app.replay
                && action.should_record_replay()
            {
                replay.record_action(session_id.as_str(), action.as_path(), signals_json);
            }
            (out.model, active_subs, out.cmds, out.subs)
        }
        TeaLifecycle::Uninitialized => {
            let recorded = (action == HostAction::Init)
                .then(|| app.replay.as_ref().and_then(|r| r.snapshot(session_id.as_str())))
                .flatten();

            if let Some(rec) = recorded {
                let sid_owned = session_id.as_str().to_owned();
                let replay_count = rec.actions.len();
                let can_live_owned = can_live_tape_str.to_owned();
                let out = tokio::task::spawn_blocking(
                    move || -> Result<ffi::TeaStepOutput, ffi::FfiWireError> {
                        let flags = serde_json::json!({
                            "session_id": sid_owned,
                            "query": rec.boot_query,
                            "can_live_tape": can_live_owned,
                        })
                        .to_string();
                        let init = ffi::init_tea(&flags)?;
                        let replayed = rec.actions.iter().try_fold(init, |step, act| {
                            ffi::update_tea(
                                step.model,
                                HostEvent::HttpAction {
                                    path: &act.path,
                                    signals_json: &act.signals_json,
                                },
                            )
                        })?;
                        ffi::update_tea(
                            replayed.model,
                            HostEvent::HttpAction {
                                path: "/init",
                                signals_json: "{}",
                            },
                        )
                    })
                    .await??;
                tracing::info!(
                    session_id = %session_id,
                    replay_count,
                    "restored dev-replay session"
                );
                (out.model, HashMap::new(), out.cmds, out.subs)
            } else {
                let flags_owned = serde_json::json!({
                    "session_id": session_id.as_str(),
                    "query": boot_query,
                    "role": tea.identity.role(),
                    "principal": tea.identity.principal(),
                    "role_locked": if tea.identity.is_locked() { "true" } else { "false" },
                    "can_live_tape": can_live_tape_str,
                    "can_sql_query": can_sql_query_str,
                })
                .to_string();
                let init_out =
                    tokio::task::spawn_blocking(move || ffi::init_tea(&flags_owned)).await??;
                if let Some(replay) = &app.replay {
                    replay.record_boot(session_id.as_str(), boot_query);
                }

                if action == HostAction::Init {
                    (init_out.model, HashMap::new(), init_out.cmds, init_out.subs)
                } else {
                    let path_owned = action.as_path().to_owned();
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
                        && action.should_record_replay()
                    {
                        replay.record_action(session_id.as_str(), action.as_path(), signals_json);
                    }
                    (out.model, HashMap::new(), out.cmds, out.subs)
                }
            }
        }
    };

    tea.lifecycle = TeaLifecycle::Running {
        model: next_model,
        active_subs,
    };

    execute_cmds(app, session_id, &session, &mut tea, cmds).await;
    let SessionTeaState {
        lifecycle,
        identity,
        last_active,
    } = &mut *tea;
    if let TeaLifecycle::Running { active_subs, .. } = lifecycle {
        reconcile_subscriptions(
            app,
            session_id,
            &session,
            identity,
            active_subs,
            subs,
            action.forces_resync(),
        );
    }
    *last_active = Instant::now();
    Ok(())
}

/// Diffs the declarative `List(Sub)` returned by Roc against the session's active subscriptions:
/// - Unchanged `(dataset, filter, render_key)` -> no-op (no ticket minted, no SSE patch).
/// - Changed or added -> mints a ticket (reusing one ticket per unique `(dataset, filter)` in this step)
///   and patches only that island's DOM element.
/// - Omitted -> prunes the stale subscription from `active_subs`.
fn reconcile_subscriptions(
    app: &AppState,
    session_id: &SessionId,
    session: &SessionHandle,
    identity: &SessionIdentity,
    active_subs: &mut HashMap<String, ActiveIslandSub>,
    subs: Vec<HostSub>,
    force_resync: bool,
) -> usize {
    let dataset_cls_hidden: HashMap<String, String> = subs
        .iter()
        .filter_map(|HostSub::Island {
             dataset,
             html_template,
             ..
         }| {
            let cols = extract_col_config_keys(html_template)?;
            let col_refs: Vec<&str> = cols.iter().map(String::as_str).collect();
            let denied = app.authz.denied_columns(
                identity.principal(),
                identity.role(),
                dataset,
                &col_refs,
            );
            Some((dataset.clone(), denied.join(", ")))
        })
        .collect();

    let mut seen_ids = HashSet::with_capacity(subs.len());
    let mut step_tickets: HashMap<(String, String), String> = HashMap::new();
    let mut patched = 0usize;

    for HostSub::Island {
        id,
        selector,
        dataset,
        filter,
        render_key,
        html_template,
    } in subs
    {
        let sub_action = if dataset == datafusion_engine::SQL_WORKBENCH_DATASET {
            AuthzAction::SqlQuery
        } else {
            AuthzAction::Query
        };
        let Ok(hardened_filter) = app.authz.authorize_filter(
            identity.principal(),
            identity.role(),
            sub_action,
            &dataset,
            &filter,
        ) else {
            continue;
        };

        let caps =
            app.authz
                .capabilities_for_principal(identity.principal(), identity.role(), &dataset);
        let can_export_str = if caps.can_export { "true" } else { "false" };
        let cls_hidden_str = dataset_cls_hidden
            .get(&dataset)
            .map(String::as_str)
            .unwrap_or("");

        seen_ids.insert(id.clone());
        let fingerprint = format!(
            "{}\0{}\0{dataset}\0{}\0{render_key}\0{}\0{}\0{cls_hidden_str}",
            identity.principal(),
            identity.role(),
            hardened_filter.as_str(),
            caps.can_export,
            caps.can_live_tape
        );

        let unchanged = active_subs
            .get(&id)
            .is_some_and(|prev| prev.fingerprint == fingerprint);
        if unchanged && !force_resync {
            continue;
        }

        let ticket_key = (dataset.clone(), hardened_filter.as_str().to_owned());
        let ticket = if let Some(cached) = step_tickets.get(&ticket_key) {
            cached.clone()
        } else {
            let Ok(minted) = app.signer.mint(TicketRequest {
                session_id,
                principal: identity.principal(),
                role: identity.role(),
                dataset: &dataset,
                filter: hardened_filter,
                ttl: Duration::from_secs(300),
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

        active_subs.insert(
            id,
            ActiveIslandSub {
                fingerprint,
                #[cfg(test)]
                ticket,
            },
        );
    }

    active_subs.retain(|id, _| seen_ids.contains(id));
    patched
}

async fn execute_cmds(
    app: &AppState,
    session_id: &SessionId,
    session: &SessionHandle,
    tea: &mut SessionTeaState,
    cmds: Vec<HostCmd>,
) {
    for cmd in cmds {
        match cmd {
            HostCmd::MintFlightTicket { dataset, filter } => {
                let Ok(authorized_filter) = app.authz.authorize_filter(
                    tea.identity.principal(),
                    tea.identity.role(),
                    AuthzAction::Query,
                    &dataset,
                    &filter,
                ) else {
                    continue;
                };
                let Ok(signed) = app.signer.mint(TicketRequest {
                    session_id,
                    principal: tea.identity.principal(),
                    role: tea.identity.role(),
                    dataset: &dataset,
                    filter: authorized_filter,
                    ttl: Duration::from_secs(300),
                }) else {
                    continue;
                };

                let prev_lifecycle =
                    std::mem::replace(&mut tea.lifecycle, TeaLifecycle::Uninitialized);
                let TeaLifecycle::Running {
                    model: prev_model,
                    active_subs,
                } = prev_lifecycle
                else {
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
                    tea.lifecycle = TeaLifecycle::Running {
                        model: out.model,
                        active_subs,
                    };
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

// ---------------------------------------------------------------------------
// Pure Helpers
// ---------------------------------------------------------------------------

fn env_non_empty(name: &str) -> Option<String> {
    std::env::var(name)
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

fn duration_to_rounded_ms(elapsed: Duration) -> f64 {
    (elapsed.as_secs_f64() * 1_000.0 * 100.0).round() / 100.0
}

fn to_ndjson<T: Serialize>(items: impl IntoIterator<Item = T>) -> String {
    items
        .into_iter()
        .filter_map(|item| serde_json::to_string(&item).ok())
        .fold(String::new(), |mut out, line| {
            out.push_str(&line);
            out.push('\n');
            out
        })
}

fn cookie_headers(cookies: impl IntoIterator<Item = String>) -> HeaderMap {
    cookies
        .into_iter()
        .filter_map(|c| HeaderValue::from_str(&c).ok())
        .fold(HeaderMap::new(), |mut map, val| {
            map.append(header::SET_COOKIE, val);
            map
        })
}

fn sanitize_filename_stem(raw: &str) -> String {
    let cleaned: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
        .take(64)
        .collect();
    if cleaned.is_empty() {
        "export".to_owned()
    } else {
        cleaned
    }
}

/// Extracts top-level JSON keys from an HTML-escaped `col-config="..."` attribute
/// so Cedar CLS evaluates exact view columns generically.
fn extract_col_config_keys(html_template: &str) -> Option<Vec<String>> {
    let marker = "col-config=\"";
    let start = html_template.find(marker)? + marker.len();
    let rest = &html_template[start..];
    let end = rest.find('"')?;
    let unescaped = rest[..end]
        .replace("&quot;", "\"")
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&#39;", "'");
    let obj = serde_json::from_str::<serde_json::Value>(&unescaped).ok()?;
    let mut keys: Vec<String> = obj.as_object()?.keys().cloned().collect();
    keys.sort();
    Some(keys)
}

fn inject_json_str_field(raw_json: &str, key: &str, val: &str) -> String {
    let mut obj = serde_json::from_str::<serde_json::Value>(raw_json)
        .ok()
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    obj.insert(key.to_owned(), serde_json::Value::String(val.to_owned()));
    serde_json::Value::Object(obj).to_string()
}

fn resolve_boot_role<'a>(header_role: &'a str, boot_query: &'a str) -> &'a str {
    let hdr = header_role.trim();
    if !hdr.is_empty() {
        return hdr;
    }
    boot_query
        .strip_prefix('?')
        .unwrap_or(boot_query)
        .split('&')
        .find_map(|pair| {
            let (k, v) = pair.split_once('=')?;
            (k == "role").then_some(v.trim()).filter(|s| !s.is_empty())
        })
        .unwrap_or("admin")
}

fn publish_patch(session: &SessionHandle, selector: String, html: String) {
    let ev = PatchElements::new(html)
        .selector(selector)
        .write_as_axum_sse_event();
    let _ = session.sse_tx.send(ev);
}

fn publish_replace_url(session: &SessionHandle, url: &str) {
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
        let secret = HmacSecret::try_new(b"test-secret".to_vec()).unwrap();
        AppState {
            sessions: Arc::new(RwLock::new(HashMap::new())),
            signer: TicketSigner::from_secret(secret.clone()),
            authn: JwtAuthenticator::disabled(),
            oidc: None,
            deploy_env: DeployEnv::Development,
            allowed_origins: AllowedOrigins::SameHostOnly,
            security: SecurityConfig::test_default(),
            query_timeout: Duration::from_secs(30),
            authz: CedarAuthorizer::load(None).expect("embedded cedar policies"),
            session_secret: secret,
            flight_transport: FlightTransport::Embedded,
            catalog: DataCatalog::new("."),
            df_engine: DataFusionEngine::new("."),
            paged_engine: PagedEngine::FastCatalog,
            live_feed: LiveFeed::new(),
            replay: None,
            started_at: Instant::now(),
        }
    }

    #[test]
    fn origin_guard_enforces_same_origin() {
        let origins = AllowedOrigins::SameHostOnly;
        let mut h = HeaderMap::new();
        assert!(origins.is_allowed(&h)); // non-browser curl/load-test client

        h.insert(header::HOST, "127.0.0.1:3000".parse().unwrap());
        h.insert(header::ORIGIN, "http://127.0.0.1:3000".parse().unwrap());
        assert!(origins.is_allowed(&h));

        h.insert(header::ORIGIN, "https://evil.example".parse().unwrap());
        assert!(!origins.is_allowed(&h));

        let explicit = AllowedOrigins::Explicit(Arc::from(["https://app.example".to_owned()]));
        h.insert(header::ORIGIN, "https://app.example".parse().unwrap());
        assert!(explicit.is_allowed(&h));
    }

    #[test]
    fn minted_session_ids_are_unique_and_valid() {
        let state = test_state();
        let a = state.mint_session_id();
        let b = state.mint_session_id();
        assert_ne!(a, b);
        assert!(SessionId::parse(a.as_str()).is_ok());
        assert!(SessionId::parse(b.as_str()).is_ok());
        assert!(SessionId::parse("").is_err());
        assert!(SessionId::parse("bad'quote").is_err());
        assert!(SessionId::parse("../etc").is_err());
    }

    #[tokio::test]
    async fn subscription_diffing_skips_unchanged_and_reuses_shared_tickets() {
        let state = test_state();
        let session = SessionHandle::new();
        let mut rx = session.sse_tx.subscribe();
        let identity = SessionIdentity::default_unlocked();
        let mut active_subs = HashMap::new();
        let sid = SessionId::parse("s1").unwrap();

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
            &sid,
            &session,
            &identity,
            &mut active_subs,
            vec![mk_sub("live-grid", "f1"), mk_sub("live-chart", "f1")],
            false,
        );
        assert_eq!(p1, 2);
        assert_eq!(
            active_subs["live-grid"].ticket,
            active_subs["live-chart"].ticket
        );
        assert!(rx.try_recv().is_ok());
        assert!(rx.try_recv().is_ok());

        // Sort-only change on unlimited dataset: grid filter changes, chart filter stays "f1".
        let p2 = reconcile_subscriptions(
            &state,
            &sid,
            &session,
            &identity,
            &mut active_subs,
            vec![mk_sub("live-grid", "f1-sorted"), mk_sub("live-chart", "f1")],
            false,
        );
        assert_eq!(p2, 1);
        assert!(rx.try_recv().is_ok());
        assert!(rx.try_recv().is_err());

        // Force resync (SSE reconnect): both active islands re-patched.
        let p3 = reconcile_subscriptions(
            &state,
            &sid,
            &session,
            &identity,
            &mut active_subs,
            vec![mk_sub("live-grid", "f1-sorted"), mk_sub("live-chart", "f1")],
            true,
        );
        assert_eq!(p3, 2);

        // Omitting #live-chart automatically removes it from active_subs.
        let p4 = reconcile_subscriptions(
            &state,
            &sid,
            &session,
            &identity,
            &mut active_subs,
            vec![mk_sub("live-grid", "f1-sorted")],
            false,
        );
        assert_eq!(p4, 0);
        assert!(active_subs.contains_key("live-grid"));
        assert!(!active_subs.contains_key("live-chart"));
    }

    #[tokio::test]
    async fn evicts_disconnected_idle_sessions_only() {
        let state = test_state();
        let idle_disc_id = SessionId::parse("idle-disc").unwrap();
        let idle_conn_id = SessionId::parse("idle-conn").unwrap();
        let active_disc_id = SessionId::parse("active-disc").unwrap();

        let idle_disconnected = state.get_or_create_session(&idle_disc_id).await;
        let idle_connected = state.get_or_create_session(&idle_conn_id).await;
        let _rx = idle_connected.sse_tx.subscribe();
        let active_disconnected = state.get_or_create_session(&active_disc_id).await;

        let stale = Instant::now() - Duration::from_secs(60);
        idle_disconnected.tea.lock().await.last_active = stale;
        idle_connected.tea.lock().await.last_active = stale;
        active_disconnected.tea.lock().await.last_active = Instant::now();

        let evicted = state.evict_idle_sessions(Duration::from_secs(10)).await;
        assert_eq!(evicted, 1);

        let map = state.sessions.read().await;
        assert!(!map.contains_key(&idle_disc_id));
        assert!(map.contains_key(&idle_conn_id));
        assert!(map.contains_key(&active_disc_id));
    }

    #[tokio::test]
    async fn prometheus_metrics_exposes_standard_text_format() {
        let app = test_state();
        let text = MetricsSnapshot::collect(&app).await.to_prometheus();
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
        assert_eq!(spec["info"]["version"], "2.12.0");
        assert!(spec["paths"]["/api/datasets/upload"]["post"].is_object());
        assert!(spec["paths"]["/api/cedar/policies"]["put"].is_object());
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
        assert_eq!(QueryFormat::negotiate(None, &h), QueryFormat::Json);
        assert_eq!(
            QueryFormat::negotiate(Some("parquet"), &h),
            QueryFormat::Parquet
        );

        h.insert(
            header::ACCEPT,
            HeaderValue::from_static("application/vnd.apache.arrow.stream"),
        );
        assert_eq!(QueryFormat::negotiate(None, &h), QueryFormat::Arrow);
        // Explicit query param takes precedence over Accept header.
        assert_eq!(QueryFormat::negotiate(Some("csv"), &h), QueryFormat::Csv);

        h.insert(
            header::ACCEPT,
            HeaderValue::from_static("application/x-ndjson"),
        );
        assert_eq!(QueryFormat::negotiate(None, &h), QueryFormat::Ndjson);
    }
}
