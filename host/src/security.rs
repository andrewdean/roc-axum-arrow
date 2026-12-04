//! Production HTTP hardening:
//! - Bounded per-client token-bucket rate limiter (`RATE_LIMIT_RPS`, `EXPORT_RATE_LIMIT_RPM`)
//!   returning `429 Too Many Requests` + `Retry-After` and incrementing Prometheus counters.
//! - Defense-in-depth HTTP security headers middleware (strict air-gapped CSP, `X-Frame-Options`,
//!   `X-Content-Type-Options`, `Referrer-Policy`, `Permissions-Policy`, HSTS in production)
//!   plus validated `RequestId` (`X-Request-Id`) correlation header propagation.

use axum::{
    extract::{Request, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use query_core::telemetry::{OpenTelemetrySpanExt as _, extract_http_parent_context};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tracing::Instrument as _;

const MAX_TRACKED_KEYS: usize = 4096;
const STALE_BUCKET_TTL: Duration = Duration::from_secs(300);

/// Strict air-gapped Content Security Policy:
/// - Zero external origins (`default-src 'self'`, `object-src 'none'`, `frame-ancestors 'none'`).
/// - Allows Datastar expression evaluation (`'unsafe-eval'`) and local inline bootstrap styles/scripts.
pub const AIR_GAPPED_CSP: &str = "default-src 'self'; script-src 'self' 'unsafe-inline' 'unsafe-eval'; style-src 'self' 'unsafe-inline'; connect-src 'self' ws: wss:; img-src 'self' data:; font-src 'self' data:; object-src 'none'; base-uri 'self'; frame-ancestors 'none'";

static REQ_ID_SEQ: AtomicU64 = AtomicU64::new(1);

// ---------------------------------------------------------------------------
// Boundary Newtypes & Deployment ADTs
// ---------------------------------------------------------------------------

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum DeployEnv {
    Development,
    Production,
}

impl DeployEnv {
    pub const fn is_prod(self) -> bool {
        matches!(self, Self::Production)
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum AccessLogMode {
    Disabled,
    Json,
}

/// ASCII-validated request correlation ID guaranteeing infallible HTTP header conversion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RequestId(String);

impl RequestId {
    pub fn from_headers_or_mint(headers: &HeaderMap) -> Self {
        let existing = headers
            .get("x-request-id")
            .and_then(|v| v.to_str().ok())
            .map(|raw| {
                raw.trim()
                    .chars()
                    .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
                    .take(64)
                    .collect::<String>()
            })
            .filter(|s| !s.is_empty());

        Self(existing.unwrap_or_else(|| {
            let seq = REQ_ID_SEQ.fetch_add(1, Ordering::Relaxed);
            format!("req-{}-{seq}", std::process::id())
        }))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn to_header_value(&self) -> HeaderValue {
        HeaderValue::from_str(&self.0)
            .expect("RequestId contains only ASCII alphanumeric, '-', '_', '.'")
    }
}

/// Bounded client key extracted from forwarding headers for per-client rate limiting.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ClientKey(String);

impl ClientKey {
    pub fn from_headers(headers: &HeaderMap) -> Self {
        let key = headers
            .get("x-forwarded-for")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split(',').next())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                headers
                    .get("x-real-ip")
                    .and_then(|v| v.to_str().ok())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .map(|s| s.chars().take(64).collect::<String>())
            .unwrap_or_else(|| "local".to_owned());
        Self(key)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

// ---------------------------------------------------------------------------
// Token-Bucket Limiter ADT (Zero Allocation When Disabled)
// ---------------------------------------------------------------------------

struct Bucket {
    tokens: f64,
    last_refill: Instant,
}

struct ActiveLimiter {
    refill_per_sec: f64,
    capacity: f64,
    buckets: Mutex<HashMap<String, Bucket>>,
    rejected_total: AtomicU64,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum RateLimitOutcome {
    Allowed,
    Throttled { retry_after: Duration },
}

#[derive(Clone)]
enum LimiterKind {
    Disabled,
    Active(Arc<ActiveLimiter>),
}

#[derive(Clone)]
pub struct TokenBucketLimiter(LimiterKind);

impl TokenBucketLimiter {
    /// Creates an active limiter when `refill_per_sec` is finite and `> 0.0`,
    /// or disabled otherwise (zero heap allocation).
    pub fn new(refill_per_sec: f64, capacity: f64) -> Self {
        if !refill_per_sec.is_finite() || refill_per_sec <= 0.0 {
            return Self(LimiterKind::Disabled);
        }
        let cap = if capacity.is_finite() {
            capacity.max(1.0)
        } else {
            1.0
        };
        Self(LimiterKind::Active(Arc::new(ActiveLimiter {
            refill_per_sec,
            capacity: cap,
            buckets: Mutex::new(HashMap::new()),
            rejected_total: AtomicU64::new(0),
        })))
    }

    #[cfg(test)]
    pub const fn disabled() -> Self {
        Self(LimiterKind::Disabled)
    }

    pub const fn is_enabled(&self) -> bool {
        matches!(self.0, LimiterKind::Active(_))
    }

    pub fn rejected_total(&self) -> u64 {
        match &self.0 {
            LimiterKind::Disabled => 0,
            LimiterKind::Active(inner) => inner.rejected_total.load(Ordering::Relaxed),
        }
    }

    /// Consumes 1 token for `key`.
    pub fn check(&self, key: &str) -> RateLimitOutcome {
        let LimiterKind::Active(inner) = &self.0 else {
            return RateLimitOutcome::Allowed;
        };
        let now = Instant::now();
        let Ok(mut map) = inner.buckets.lock() else {
            return RateLimitOutcome::Allowed;
        };

        if map.len() >= MAX_TRACKED_KEYS {
            map.retain(|_, b| now.duration_since(b.last_refill) < STALE_BUCKET_TTL);
            if map.len() >= MAX_TRACKED_KEYS {
                map.clear();
            }
        }

        let bucket = map.entry(key.to_owned()).or_insert_with(|| Bucket {
            tokens: inner.capacity,
            last_refill: now,
        });
        let elapsed = now.duration_since(bucket.last_refill).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * inner.refill_per_sec).min(inner.capacity);
        bucket.last_refill = now;

        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            RateLimitOutcome::Allowed
        } else {
            inner.rejected_total.fetch_add(1, Ordering::Relaxed);
            let deficit = 1.0 - bucket.tokens;
            let retry_secs = (deficit / inner.refill_per_sec).ceil().max(1.0) as u64;
            RateLimitOutcome::Throttled {
                retry_after: Duration::from_secs(retry_secs),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Lock-Free Telemetry (Single-Arc HttpMetrics + Iterator Scan Histogram)
// ---------------------------------------------------------------------------

pub const QUERY_LATENCY_BOUNDS_MS: [u64; 5] = [5, 25, 100, 500, 2000];

struct LatencyInner {
    buckets: [AtomicU64; 6],
    sum_us: AtomicU64,
    count: AtomicU64,
}

/// Lock-free Prometheus-compatible latency histogram in milliseconds (`le` buckets + `_sum` + `_count`).
#[derive(Clone)]
pub struct LatencyHistogram {
    inner: Arc<LatencyInner>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct LatencySnapshot {
    pub bounds_ms: Vec<u64>,
    pub cumulative_counts: Vec<u64>,
    pub count: u64,
    pub sum_ms: f64,
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self::new()
    }
}

impl LatencyHistogram {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(LatencyInner {
                buckets: std::array::from_fn(|_| AtomicU64::new(0)),
                sum_us: AtomicU64::new(0),
                count: AtomicU64::new(0),
            }),
        }
    }

    pub fn observe(&self, dur: Duration) {
        let us = dur.as_micros().min(u128::from(u64::MAX)) as u64;
        let ms = dur.as_secs_f64() * 1_000.0;
        let idx = QUERY_LATENCY_BOUNDS_MS
            .iter()
            .position(|&bound| ms <= bound as f64)
            .unwrap_or(QUERY_LATENCY_BOUNDS_MS.len());
        self.inner.buckets[idx].fetch_add(1, Ordering::Relaxed);
        self.inner.sum_us.fetch_add(us, Ordering::Relaxed);
        self.inner.count.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> LatencySnapshot {
        let cumulative_counts: Vec<u64> = self
            .inner
            .buckets
            .iter()
            .scan(0u64, |running, b| {
                *running += b.load(Ordering::Relaxed);
                Some(*running)
            })
            .collect();
        LatencySnapshot {
            bounds_ms: QUERY_LATENCY_BOUNDS_MS.to_vec(),
            cumulative_counts,
            count: self.inner.count.load(Ordering::Relaxed),
            sum_ms: (self.inner.sum_us.load(Ordering::Relaxed) as f64) / 1_000.0,
        }
    }
}

struct HttpMetricsInner {
    status_2xx: AtomicU64,
    status_3xx: AtomicU64,
    status_4xx: AtomicU64,
    status_5xx: AtomicU64,
    active_ws: AtomicU64,
}

/// Lock-free RED (Rate/Errors) HTTP status counters + active WebSocket connection gauge
/// packed into a single `Arc`.
#[derive(Clone)]
pub struct HttpMetrics {
    inner: Arc<HttpMetricsInner>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct HttpMetricsSnapshot {
    pub status_2xx: u64,
    pub status_3xx: u64,
    pub status_4xx: u64,
    pub status_5xx: u64,
    pub active_ws: u64,
}

pub struct WsConnGuard {
    inner: Arc<HttpMetricsInner>,
}

impl Drop for WsConnGuard {
    fn drop(&mut self) {
        self.inner.active_ws.fetch_sub(1, Ordering::Relaxed);
    }
}

impl Default for HttpMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl HttpMetrics {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(HttpMetricsInner {
                status_2xx: AtomicU64::new(0),
                status_3xx: AtomicU64::new(0),
                status_4xx: AtomicU64::new(0),
                status_5xx: AtomicU64::new(0),
                active_ws: AtomicU64::new(0),
            }),
        }
    }

    pub fn record_status(&self, status: StatusCode) {
        let counter = match status.as_u16() {
            200..=299 => &self.inner.status_2xx,
            300..=399 => &self.inner.status_3xx,
            400..=499 => &self.inner.status_4xx,
            500..=599 => &self.inner.status_5xx,
            _ => return,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn track_ws(&self) -> WsConnGuard {
        self.inner.active_ws.fetch_add(1, Ordering::Relaxed);
        WsConnGuard {
            inner: self.inner.clone(),
        }
    }

    pub fn snapshot(&self) -> HttpMetricsSnapshot {
        HttpMetricsSnapshot {
            status_2xx: self.inner.status_2xx.load(Ordering::Relaxed),
            status_3xx: self.inner.status_3xx.load(Ordering::Relaxed),
            status_4xx: self.inner.status_4xx.load(Ordering::Relaxed),
            status_5xx: self.inner.status_5xx.load(Ordering::Relaxed),
            active_ws: self.inner.active_ws.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone)]
pub struct SecurityConfig {
    pub deploy_env: DeployEnv,
    pub access_log: AccessLogMode,
    pub global_limiter: TokenBucketLimiter,
    pub export_limiter: TokenBucketLimiter,
    pub query_latency: LatencyHistogram,
    pub http_metrics: HttpMetrics,
}

impl SecurityConfig {
    pub fn from_env(deploy_env: DeployEnv) -> Self {
        let global_rps: f64 = std::env::var("RATE_LIMIT_RPS")
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(0.0);
        let global_limiter = TokenBucketLimiter::new(global_rps, (global_rps * 2.0).max(10.0));

        let export_rpm: f64 = std::env::var("EXPORT_RATE_LIMIT_RPM")
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(60.0);
        let export_limiter =
            TokenBucketLimiter::new(export_rpm / 60.0, 20.0_f64.max(export_rpm / 3.0));

        let access_log = if std::env::var("ACCESS_LOG_JSON")
            .is_ok_and(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
        {
            AccessLogMode::Json
        } else {
            AccessLogMode::Disabled
        };

        Self {
            deploy_env,
            access_log,
            global_limiter,
            export_limiter,
            query_latency: LatencyHistogram::new(),
            http_metrics: HttpMetrics::new(),
        }
    }

    #[cfg(test)]
    pub fn test_default() -> Self {
        Self {
            deploy_env: DeployEnv::Development,
            access_log: AccessLogMode::Disabled,
            global_limiter: TokenBucketLimiter::disabled(),
            export_limiter: TokenBucketLimiter::new(1.0, 20.0),
            query_latency: LatencyHistogram::new(),
            http_metrics: HttpMetrics::new(),
        }
    }

    pub fn total_rate_limited(&self) -> u64 {
        self.global_limiter.rejected_total() + self.export_limiter.rejected_total()
    }
}

pub fn too_many_requests_response(retry_after: Duration) -> Response {
    let mut headers = HeaderMap::new();
    if let Ok(val) = HeaderValue::from_str(&retry_after.as_secs().max(1).to_string()) {
        headers.insert(header::RETRY_AFTER, val);
    }
    (
        StatusCode::TOO_MANY_REQUESTS,
        headers,
        "Rate limit exceeded; please retry shortly",
    )
        .into_response()
}

pub fn cache_control_for_path(path: &str) -> Option<&'static str> {
    if path.starts_with("/vendor/") {
        Some("public, max-age=31536000, immutable")
    } else if path.starts_with("/api/")
        || path.starts_with("/audit/")
        || path == "/export"
        || path.starts_with("/session/")
    {
        Some("no-store")
    } else {
        None
    }
}

/// Axum middleware that enforces optional global rate limiting (`RATE_LIMIT_RPS`), propagates
/// `X-Request-Id` and W3C `traceparent` into a structured `http_request` tracing span, and
/// injects defense-in-depth HTTP security headers (CSP, XFO, XCTO, HSTS).
pub async fn security_headers_middleware(
    State(sec): State<SecurityConfig>,
    mut req: Request,
    next: Next,
) -> Response {
    let t0 = Instant::now();
    let req_id = RequestId::from_headers_or_mint(req.headers());
    let parent_cx = extract_http_parent_context(req.headers());
    req.extensions_mut().insert(req_id.clone());

    let method = req.method().as_str().to_owned();
    let path = req.uri().path().to_owned();
    let span = tracing::info_span!(
        "http_request",
        request_id = %req_id.as_str(),
        http.method = %method,
        http.route = %path,
        http.status_code = tracing::field::Empty,
        latency_ms = tracing::field::Empty,
    );
    let _ = span.set_parent(parent_cx);

    let skip_rate_limit = matches!(
        path.as_str(),
        "/healthz" | "/readyz" | "/metrics" | "/metrics/prometheus"
    );

    let mut resp = if !skip_rate_limit && sec.global_limiter.is_enabled() {
        let key = ClientKey::from_headers(req.headers());
        match sec.global_limiter.check(key.as_str()) {
            RateLimitOutcome::Allowed => next.run(req).instrument(span.clone()).await,
            RateLimitOutcome::Throttled { retry_after } => too_many_requests_response(retry_after),
        }
    } else {
        next.run(req).instrument(span.clone()).await
    };

    let h = resp.headers_mut();
    h.insert(
        HeaderName::from_static("x-request-id"),
        req_id.to_header_value(),
    );
    h.insert(
        HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    h.insert(
        HeaderName::from_static("x-frame-options"),
        HeaderValue::from_static("DENY"),
    );
    h.insert(
        HeaderName::from_static("referrer-policy"),
        HeaderValue::from_static("strict-origin-when-cross-origin"),
    );
    h.insert(
        HeaderName::from_static("permissions-policy"),
        HeaderValue::from_static("camera=(), microphone=(), geolocation=()"),
    );
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(AIR_GAPPED_CSP),
    );
    if sec.deploy_env.is_prod() {
        h.insert(
            header::STRICT_TRANSPORT_SECURITY,
            HeaderValue::from_static("max-age=31536000; includeSubDomains"),
        );
    }
    if !h.contains_key(header::CACHE_CONTROL)
        && let Some(cc) = cache_control_for_path(&path)
    {
        h.insert(header::CACHE_CONTROL, HeaderValue::from_static(cc));
    }
    let status_u16 = resp.status().as_u16();
    let latency_ms = (t0.elapsed().as_secs_f64() * 1_000.0 * 100.0).round() / 100.0;
    span.record("http.status_code", status_u16);
    span.record("latency_ms", latency_ms);
    sec.http_metrics.record_status(resp.status());
    if sec.access_log == AccessLogMode::Json {
        let _entered = span.enter();
        tracing::info!(
            request_id = %req_id.as_str(),
            method = %method,
            path = %path,
            status = status_u16,
            latency_ms = latency_ms,
            "http_access"
        );
    }
    resp
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_bucket_allows_burst_throttles_excess_and_tracks_rejections() {
        let limiter = TokenBucketLimiter::new(10.0, 3.0);
        assert_eq!(limiter.check("10.0.0.1"), RateLimitOutcome::Allowed);
        assert_eq!(limiter.check("10.0.0.1"), RateLimitOutcome::Allowed);
        assert_eq!(limiter.check("10.0.0.1"), RateLimitOutcome::Allowed);
        assert!(matches!(
            limiter.check("10.0.0.1"),
            RateLimitOutcome::Throttled { retry_after } if retry_after >= Duration::from_secs(1)
        ));
        assert_eq!(limiter.rejected_total(), 1);
        assert_eq!(limiter.check("10.0.0.2"), RateLimitOutcome::Allowed);
        assert!(!TokenBucketLimiter::new(f64::NAN, 10.0).is_enabled());
    }

    #[test]
    fn request_id_sanitizes_incoming_or_mints_fresh() {
        let mut h = HeaderMap::new();
        let minted = RequestId::from_headers_or_mint(&h);
        assert!(minted.as_str().starts_with("req-"));

        h.insert(
            HeaderName::from_static("x-request-id"),
            HeaderValue::from_static("trace-abc_123.45"),
        );
        assert_eq!(
            RequestId::from_headers_or_mint(&h).as_str(),
            "trace-abc_123.45"
        );

        h.insert(
            HeaderName::from_static("x-request-id"),
            HeaderValue::from_static("bad<script>inject"),
        );
        assert_eq!(
            RequestId::from_headers_or_mint(&h).as_str(),
            "badscriptinject"
        );
    }

    #[test]
    fn latency_histogram_accumulates_monotonic_buckets() {
        let hist = LatencyHistogram::new();
        hist.observe(Duration::from_millis(2));
        hist.observe(Duration::from_millis(40));
        hist.observe(Duration::from_millis(3000));
        let snap = hist.snapshot();
        assert_eq!(snap.count, 3);
        assert_eq!(snap.cumulative_counts, vec![1, 1, 2, 2, 2, 3]);
        assert!(snap.sum_ms >= 3042.0);
    }

    #[test]
    fn cache_control_policies_match_asset_and_api_paths() {
        assert_eq!(
            cache_control_for_path("/vendor/ag-grid-community.mjs"),
            Some("public, max-age=31536000, immutable")
        );
        assert_eq!(cache_control_for_path("/api/query"), Some("no-store"));
        assert_eq!(cache_control_for_path("/audit/recent"), Some("no-store"));
        assert_eq!(cache_control_for_path("/export"), Some("no-store"));
        assert_eq!(
            cache_control_for_path("/session/s_1/stream"),
            Some("no-store")
        );
        assert_eq!(cache_control_for_path("/healthz"), None);
    }

    #[test]
    fn http_metrics_tracks_status_classes_and_ws_raii_guard() {
        let m = HttpMetrics::new();
        m.record_status(StatusCode::OK);
        m.record_status(StatusCode::NOT_MODIFIED);
        m.record_status(StatusCode::FORBIDDEN);
        m.record_status(StatusCode::INTERNAL_SERVER_ERROR);
        {
            let _g1 = m.track_ws();
            let _g2 = m.track_ws();
            assert_eq!(m.snapshot().active_ws, 2);
        }
        let snap = m.snapshot();
        assert_eq!(snap.status_2xx, 1);
        assert_eq!(snap.status_3xx, 1);
        assert_eq!(snap.status_4xx, 1);
        assert_eq!(snap.status_5xx, 1);
        assert_eq!(snap.active_ws, 0);
    }
}
