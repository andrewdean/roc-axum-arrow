//! Production HTTP hardening:
//! - Bounded per-client token-bucket rate limiter (`RATE_LIMIT_RPS`, `EXPORT_RATE_LIMIT_RPM`)
//!   returning `429 Too Many Requests` + `Retry-After` and incrementing Prometheus counters.
//! - Defense-in-depth HTTP security headers middleware (strict air-gapped CSP, `X-Frame-Options`,
//!   `X-Content-Type-Options`, `Referrer-Policy`, `Permissions-Policy`, HSTS in production)
//!   plus `X-Request-Id` correlation header propagation.

use axum::{
    extract::{Request, State},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

const MAX_TRACKED_KEYS: usize = 4096;
const STALE_BUCKET_TTL: Duration = Duration::from_secs(300);

/// Strict air-gapped Content Security Policy:
/// - Zero external origins (`default-src 'self'`, `object-src 'none'`, `frame-ancestors 'none'`).
/// - Allows Datastar expression evaluation (`'unsafe-eval'`) and local inline bootstrap styles/scripts.
pub const AIR_GAPPED_CSP: &str = "default-src 'self'; script-src 'self' 'unsafe-inline' 'unsafe-eval'; style-src 'self' 'unsafe-inline'; connect-src 'self' ws: wss:; img-src 'self' data:; font-src 'self' data:; object-src 'none'; base-uri 'self'; frame-ancestors 'none'";

static REQ_ID_SEQ: AtomicU64 = AtomicU64::new(1);

struct Bucket {
    tokens: f64,
    last_refill: Instant,
}

#[derive(Clone)]
pub struct TokenBucketLimiter {
    refill_per_sec: f64,
    capacity: f64,
    buckets: Arc<Mutex<HashMap<String, Bucket>>>,
    rejected_total: Arc<AtomicU64>,
}

impl TokenBucketLimiter {
    /// Creates a token bucket limiter. Setting `refill_per_sec <= 0.0` disables limiting.
    pub fn new(refill_per_sec: f64, capacity: f64) -> Self {
        Self {
            refill_per_sec: refill_per_sec.max(0.0),
            capacity: capacity.max(1.0),
            buckets: Arc::new(Mutex::new(HashMap::new())),
            rejected_total: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn disabled() -> Self {
        Self::new(0.0, 1.0)
    }

    pub fn is_enabled(&self) -> bool {
        self.refill_per_sec > 0.0
    }

    pub fn rejected_total(&self) -> u64 {
        self.rejected_total.load(Ordering::Relaxed)
    }

    /// Consumes 1 token for `key`. Returns `Ok(())` if allowed, or `Err(retry_after_secs)` if throttled.
    pub fn check(&self, key: &str) -> Result<(), u64> {
        if !self.is_enabled() {
            return Ok(());
        }
        let now = Instant::now();
        let Ok(mut map) = self.buckets.lock() else {
            return Ok(());
        };

        // Bound memory under high-cardinality client keys.
        if map.len() >= MAX_TRACKED_KEYS {
            map.retain(|_, b| now.duration_since(b.last_refill) < STALE_BUCKET_TTL);
            if map.len() >= MAX_TRACKED_KEYS {
                map.clear();
            }
        }

        let bucket = map.entry(key.to_owned()).or_insert_with(|| Bucket {
            tokens: self.capacity,
            last_refill: now,
        });
        let elapsed = now.duration_since(bucket.last_refill).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * self.refill_per_sec).min(self.capacity);
        bucket.last_refill = now;

        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            Ok(())
        } else {
            self.rejected_total.fetch_add(1, Ordering::Relaxed);
            let deficit = 1.0 - bucket.tokens;
            let retry_secs = (deficit / self.refill_per_sec).ceil().max(1.0) as u64;
            Err(retry_secs)
        }
    }
}

pub const QUERY_LATENCY_BOUNDS_MS: [u64; 5] = [5, 25, 100, 500, 2000];

/// Lock-free Prometheus-compatible latency histogram in milliseconds (`le` buckets + `_sum` + `_count`).
#[derive(Clone)]
pub struct LatencyHistogram {
    // 5 finite upper bounds + 1 `+Inf` bucket (stored as non-cumulative per-bucket counts,
    // summed monotonically on Prometheus snapshot).
    buckets: Arc<[AtomicU64; 6]>,
    sum_us: Arc<AtomicU64>,
    count: Arc<AtomicU64>,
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
            buckets: Arc::new([
                AtomicU64::new(0),
                AtomicU64::new(0),
                AtomicU64::new(0),
                AtomicU64::new(0),
                AtomicU64::new(0),
                AtomicU64::new(0),
            ]),
            sum_us: Arc::new(AtomicU64::new(0)),
            count: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn observe(&self, dur: Duration) {
        let us = dur.as_micros().min(u128::from(u64::MAX)) as u64;
        let ms = dur.as_secs_f64() * 1_000.0;
        let idx = QUERY_LATENCY_BOUNDS_MS
            .iter()
            .position(|&bound| ms <= bound as f64)
            .unwrap_or(QUERY_LATENCY_BOUNDS_MS.len());
        self.buckets[idx].fetch_add(1, Ordering::Relaxed);
        self.sum_us.fetch_add(us, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> LatencySnapshot {
        let mut cumulative = Vec::with_capacity(6);
        let mut running = 0u64;
        for b in self.buckets.iter() {
            running += b.load(Ordering::Relaxed);
            cumulative.push(running);
        }
        LatencySnapshot {
            bounds_ms: QUERY_LATENCY_BOUNDS_MS.to_vec(),
            cumulative_counts: cumulative,
            count: self.count.load(Ordering::Relaxed),
            sum_ms: (self.sum_us.load(Ordering::Relaxed) as f64) / 1_000.0,
        }
    }
}

/// Lock-free RED (Rate/Errors) HTTP status counters + active WebSocket connection gauge.
#[derive(Clone)]
pub struct HttpMetrics {
    status_2xx: Arc<AtomicU64>,
    status_3xx: Arc<AtomicU64>,
    status_4xx: Arc<AtomicU64>,
    status_5xx: Arc<AtomicU64>,
    active_ws: Arc<AtomicU64>,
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
    active_ws: Arc<AtomicU64>,
}

impl Drop for WsConnGuard {
    fn drop(&mut self) {
        self.active_ws.fetch_sub(1, Ordering::Relaxed);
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
            status_2xx: Arc::new(AtomicU64::new(0)),
            status_3xx: Arc::new(AtomicU64::new(0)),
            status_4xx: Arc::new(AtomicU64::new(0)),
            status_5xx: Arc::new(AtomicU64::new(0)),
            active_ws: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn record_status(&self, status: StatusCode) {
        match status.as_u16() {
            200..=299 => {
                self.status_2xx.fetch_add(1, Ordering::Relaxed);
            }
            300..=399 => {
                self.status_3xx.fetch_add(1, Ordering::Relaxed);
            }
            400..=499 => {
                self.status_4xx.fetch_add(1, Ordering::Relaxed);
            }
            500..=599 => {
                self.status_5xx.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
    }

    pub fn track_ws(&self) -> WsConnGuard {
        self.active_ws.fetch_add(1, Ordering::Relaxed);
        WsConnGuard {
            active_ws: self.active_ws.clone(),
        }
    }

    pub fn snapshot(&self) -> HttpMetricsSnapshot {
        HttpMetricsSnapshot {
            status_2xx: self.status_2xx.load(Ordering::Relaxed),
            status_3xx: self.status_3xx.load(Ordering::Relaxed),
            status_4xx: self.status_4xx.load(Ordering::Relaxed),
            status_5xx: self.status_5xx.load(Ordering::Relaxed),
            active_ws: self.active_ws.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone)]
pub struct SecurityConfig {
    pub is_prod: bool,
    pub access_log_json: bool,
    pub global_limiter: TokenBucketLimiter,
    pub export_limiter: TokenBucketLimiter,
    pub query_latency: LatencyHistogram,
    pub http_metrics: HttpMetrics,
}

impl SecurityConfig {
    pub fn from_env(is_prod: bool) -> Self {
        let global_rps: f64 = std::env::var("RATE_LIMIT_RPS")
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(0.0);
        let global_limiter = if global_rps > 0.0 {
            TokenBucketLimiter::new(global_rps, (global_rps * 2.0).max(10.0))
        } else {
            TokenBucketLimiter::disabled()
        };

        let export_rpm: f64 = std::env::var("EXPORT_RATE_LIMIT_RPM")
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(60.0);
        let export_limiter = if export_rpm > 0.0 {
            TokenBucketLimiter::new(export_rpm / 60.0, 20.0_f64.max(export_rpm / 3.0))
        } else {
            TokenBucketLimiter::disabled()
        };

        let access_log_json = std::env::var("ACCESS_LOG_JSON")
            .map(|v| matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes"))
            .unwrap_or(false);

        Self {
            is_prod,
            access_log_json,
            global_limiter,
            export_limiter,
            query_latency: LatencyHistogram::new(),
            http_metrics: HttpMetrics::new(),
        }
    }

    #[cfg(test)]
    pub fn test_default() -> Self {
        Self {
            is_prod: false,
            access_log_json: false,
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

pub fn client_key_from_headers(headers: &HeaderMap) -> String {
    if let Some(xff) = headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(',').next())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return xff.chars().take(64).collect();
    }
    if let Some(xri) = headers
        .get("x-real-ip")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        return xri.chars().take(64).collect();
    }
    "local".to_owned()
}

pub fn sanitize_or_mint_request_id(headers: &HeaderMap) -> String {
    if let Some(raw) = headers.get("x-request-id").and_then(|v| v.to_str().ok()) {
        let cleaned: String = raw
            .trim()
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.'))
            .take(64)
            .collect();
        if !cleaned.is_empty() {
            return cleaned;
        }
    }
    let seq = REQ_ID_SEQ.fetch_add(1, Ordering::Relaxed);
    format!("req-{}-{seq}", std::process::id())
}

pub fn too_many_requests_response(retry_after_secs: u64) -> Response {
    let mut headers = HeaderMap::new();
    if let Ok(val) = HeaderValue::from_str(&retry_after_secs.to_string()) {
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
/// `X-Request-Id`, and injects defense-in-depth HTTP security headers (CSP, XFO, XCTO, HSTS).
pub async fn security_headers_middleware(
    State(sec): State<SecurityConfig>,
    req: Request,
    next: Next,
) -> Response {
    let t0 = Instant::now();
    let req_id = sanitize_or_mint_request_id(req.headers());
    let method = req.method().as_str().to_owned();
    let path = req.uri().path().to_owned();
    let skip_rate_limit =
        path == "/healthz" || path == "/readyz" || path == "/metrics" || path == "/metrics/prometheus";

    let mut resp = if !skip_rate_limit && sec.global_limiter.is_enabled() {
        let key = client_key_from_headers(req.headers());
        match sec.global_limiter.check(&key) {
            Ok(()) => next.run(req).await,
            Err(retry_after) => too_many_requests_response(retry_after),
        }
    } else {
        next.run(req).await
    };

    let h = resp.headers_mut();
    if let Ok(v) = HeaderValue::from_str(&req_id) {
        h.insert(HeaderName::from_static("x-request-id"), v);
    }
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
    if sec.is_prod {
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
    sec.http_metrics.record_status(resp.status());
    if sec.access_log_json {
        let ts_unix_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);
        let latency_ms = (t0.elapsed().as_secs_f64() * 1_000.0 * 100.0).round() / 100.0;
        let line = serde_json::json!({
            "ts_unix_ms": ts_unix_ms,
            "request_id": req_id,
            "method": method,
            "path": path,
            "status": resp.status().as_u16(),
            "latency_ms": latency_ms,
        });
        eprintln!("{line}");
    }
    resp
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_bucket_allows_burst_throttles_excess_and_tracks_rejections() {
        let limiter = TokenBucketLimiter::new(10.0, 3.0);
        assert!(limiter.check("10.0.0.1").is_ok());
        assert!(limiter.check("10.0.0.1").is_ok());
        assert!(limiter.check("10.0.0.1").is_ok());
        // 4th immediate call exceeds burst capacity -> 429 retry-after >= 1s
        let err = limiter.check("10.0.0.1").unwrap_err();
        assert!(err >= 1);
        assert_eq!(limiter.rejected_total(), 1);
        // Distinct client has its own independent bucket
        assert!(limiter.check("10.0.0.2").is_ok());
    }

    #[test]
    fn request_id_sanitizes_incoming_or_mints_fresh() {
        let mut h = HeaderMap::new();
        let minted = sanitize_or_mint_request_id(&h);
        assert!(minted.starts_with("req-"));

        h.insert(
            HeaderName::from_static("x-request-id"),
            HeaderValue::from_static("trace-abc_123.45"),
        );
        assert_eq!(sanitize_or_mint_request_id(&h), "trace-abc_123.45");

        h.insert(
            HeaderName::from_static("x-request-id"),
            HeaderValue::from_static("bad<script>inject"),
        );
        assert_eq!(sanitize_or_mint_request_id(&h), "badscriptinject");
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
        assert_eq!(cache_control_for_path("/session/s_1/stream"), Some("no-store"));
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
