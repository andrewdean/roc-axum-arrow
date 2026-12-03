//! Shared structured `tracing` + optional OpenTelemetry OTLP exporter and W3C
//! `traceparent` / `x-request-id` propagation across Axum HTTP and Tonic Arrow Flight gRPC.
//!
//! - Zero OTLP overhead when `OTEL_EXPORTER_OTLP_ENDPOINT` is unset.
//! - Controlled via `RUST_LOG` (default `info`), `LOG_FORMAT=json` (or `ACCESS_LOG_JSON=true`),
//!   `OTEL_EXPORTER_OTLP_ENDPOINT`, and `OTEL_SERVICE_NAME`.
//! - [`TelemetryGuard`] flushes buffered OTLP spans cleanly on graceful shutdown.

use opentelemetry::{
    Context, global,
    propagation::{Extractor, Injector},
    trace::TracerProvider as _,
};
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::{
    Resource, propagation::TraceContextPropagator, trace::SdkTracerProvider,
};
use std::str::FromStr;
use tonic::metadata::{MetadataKey, MetadataMap, MetadataValue};
use tracing_subscriber::{EnvFilter, Registry, fmt, layer::SubscriberExt, util::SubscriberInitExt};

pub use tracing_opentelemetry::OpenTelemetrySpanExt;

const DEFAULT_LOG_FILTER: &str = "info,datafusion=warn,hyper=warn,h2=warn,tonic=warn,tower_http=warn";

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum LogFormat {
    Compact,
    Json,
}

impl LogFormat {
    pub fn parse_env(log_format: Option<&str>, access_log_json: Option<&str>) -> Self {
        let wants_json = log_format
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("json"))
            || access_log_json.is_some_and(|v| {
                matches!(v.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes")
            });
        if wants_json {
            Self::Json
        } else {
            Self::Compact
        }
    }

    pub fn from_env() -> Self {
        Self::parse_env(
            std::env::var("LOG_FORMAT").ok().as_deref(),
            std::env::var("ACCESS_LOG_JSON").ok().as_deref(),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OtlpConfig {
    Disabled,
    Enabled {
        endpoint: String,
        service_name: String,
    },
}

impl OtlpConfig {
    pub fn parse_env(
        endpoint: Option<&str>,
        service_override: Option<&str>,
        default_service: &str,
    ) -> Self {
        let Some(ep) = endpoint.map(str::trim).filter(|s| !s.is_empty()) else {
            return Self::Disabled;
        };
        let service_name = service_override
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(default_service)
            .to_owned();
        Self::Enabled {
            endpoint: ep.to_owned(),
            service_name,
        }
    }

    pub fn from_env(default_service: &str) -> Self {
        Self::parse_env(
            std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT").ok().as_deref(),
            std::env::var("OTEL_SERVICE_NAME").ok().as_deref(),
            default_service,
        )
    }
}

/// RAII guard flushing OpenTelemetry spans when dropped at graceful server shutdown.
pub struct TelemetryGuard {
    provider: Option<SdkTracerProvider>,
}

impl TelemetryGuard {
    pub fn otlp_enabled(&self) -> bool {
        self.provider.is_some()
    }
}

impl Drop for TelemetryGuard {
    fn drop(&mut self) {
        if let Some(provider) = self.provider.take() {
            let _ = provider.shutdown();
        }
    }
}

/// Initializes the global `tracing` subscriber and optional OTLP gRPC tracer provider.
///
/// Safe to call once per process; ignores re-initialization errors (e.g., in unit tests).
pub fn init_telemetry(default_service_name: &str) -> TelemetryGuard {
    global::set_text_map_propagator(TraceContextPropagator::new());

    let log_format = LogFormat::from_env();
    let otlp_cfg = OtlpConfig::from_env(default_service_name);
    let env_filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(DEFAULT_LOG_FILTER));

    let provider = match &otlp_cfg {
        OtlpConfig::Disabled => None,
        OtlpConfig::Enabled {
            endpoint,
            service_name,
        } => match opentelemetry_otlp::SpanExporter::builder()
            .with_tonic()
            .with_endpoint(endpoint.clone())
            .build()
        {
            Ok(exporter) => {
                let resource = Resource::builder()
                    .with_service_name(service_name.clone())
                    .build();
                let sdk_provider = SdkTracerProvider::builder()
                    .with_resource(resource)
                    .with_batch_exporter(exporter)
                    .build();
                global::set_tracer_provider(sdk_provider.clone());
                Some(sdk_provider)
            }
            Err(err) => {
                eprintln!(
                    "[telemetry] failed to initialize OTLP exporter at {endpoint}: {err}; continuing without OTLP"
                );
                None
            }
        },
    };

    let otel_layer = provider.as_ref().map(|p| {
        let tracer = p.tracer(default_service_name.to_owned());
        tracing_opentelemetry::layer().with_tracer(tracer)
    });

    match log_format {
        LogFormat::Json => {
            let _ = Registry::default()
                .with(env_filter)
                .with(otel_layer)
                .with(fmt::layer().json().with_target(true))
                .try_init();
        }
        LogFormat::Compact => {
            let _ = Registry::default()
                .with(env_filter)
                .with(otel_layer)
                .with(fmt::layer().compact().with_target(false))
                .try_init();
        }
    }

    if let OtlpConfig::Enabled {
        endpoint,
        service_name,
    } = otlp_cfg
        && provider.is_some()
    {
        tracing::info!(
            service = %service_name,
            otlp_endpoint = %endpoint,
            "OpenTelemetry OTLP trace export enabled"
        );
    }

    TelemetryGuard { provider }
}

// ---------------------------------------------------------------------------
// W3C TraceContext Propagation (HTTP HeaderMap <-> Tonic MetadataMap)
// ---------------------------------------------------------------------------

struct HeaderExtractor<'a>(&'a http::HeaderMap);

impl Extractor for HeaderExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).and_then(|v| v.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0.keys().map(http::HeaderName::as_str).collect()
    }
}

struct MetadataInjector<'a>(&'a mut MetadataMap);

impl Injector for MetadataInjector<'_> {
    fn set(&mut self, key: &str, value: String) {
        if let Ok(meta_key) = MetadataKey::from_str(&key.to_ascii_lowercase())
            && let Ok(meta_val) = MetadataValue::try_from(value)
        {
            self.0.insert(meta_key, meta_val);
        }
    }
}

struct MetadataExtractor<'a>(&'a MetadataMap);

impl Extractor for MetadataExtractor<'_> {
    fn get(&self, key: &str) -> Option<&str> {
        self.0
            .get(key.to_ascii_lowercase())
            .and_then(|v| v.to_str().ok())
    }

    fn keys(&self) -> Vec<&str> {
        self.0
            .keys()
            .filter_map(|k| match k {
                tonic::metadata::KeyRef::Ascii(name) => Some(name.as_str()),
                tonic::metadata::KeyRef::Binary(_) => None,
            })
            .collect()
    }
}

/// Extracts an OpenTelemetry parent [`Context`] from incoming HTTP headers (`traceparent` / `tracestate`).
pub fn extract_http_parent_context(headers: &http::HeaderMap) -> Context {
    global::get_text_map_propagator(|prop| prop.extract(&HeaderExtractor(headers)))
}

/// Injects the active `tracing` span's W3C trace context (`traceparent` / `tracestate`) and an
/// optional `x-request-id` into outgoing Tonic Arrow Flight gRPC metadata.
pub fn inject_grpc_trace_context(metadata: &mut MetadataMap, request_id: Option<&str>) {
    let cx = tracing::Span::current().context();
    inject_context_into_metadata(&cx, metadata, request_id);
}

/// Pure helper injecting an explicit OpenTelemetry [`Context`] + optional `x-request-id`
/// into a Tonic [`MetadataMap`].
pub fn inject_context_into_metadata(
    cx: &Context,
    metadata: &mut MetadataMap,
    request_id: Option<&str>,
) {
    global::get_text_map_propagator(|prop| {
        prop.inject_context(cx, &mut MetadataInjector(metadata));
    });
    if let Some(req_id) = request_id.map(str::trim).filter(|s| !s.is_empty())
        && let Ok(val) = MetadataValue::try_from(req_id)
    {
        metadata.insert("x-request-id", val);
    }
}

/// Extracts the parent OpenTelemetry [`Context`] and optional `x-request-id` from incoming
/// Tonic Arrow Flight gRPC metadata.
pub fn extract_grpc_parent_context(metadata: &MetadataMap) -> (Context, Option<String>) {
    let parent_cx =
        global::get_text_map_propagator(|prop| prop.extract(&MetadataExtractor(metadata)));
    let req_id = metadata
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    (parent_cx, req_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::trace::{SpanContext, SpanId, TraceFlags, TraceId, TraceState};
    use opentelemetry::trace::TraceContextExt;

    #[test]
    fn env_parsers_select_expected_adts() {
        assert_eq!(LogFormat::parse_env(None, None), LogFormat::Compact);
        assert_eq!(LogFormat::parse_env(Some("json"), None), LogFormat::Json);
        assert_eq!(LogFormat::parse_env(None, Some("true")), LogFormat::Json);
        assert_eq!(LogFormat::parse_env(None, Some("0")), LogFormat::Compact);

        assert_eq!(
            OtlpConfig::parse_env(None, None, "roc-axum-host"),
            OtlpConfig::Disabled
        );
        assert_eq!(
            OtlpConfig::parse_env(Some("  "), None, "roc-axum-host"),
            OtlpConfig::Disabled
        );
        assert_eq!(
            OtlpConfig::parse_env(
                Some("http://127.0.0.1:4317"),
                Some("custom-svc"),
                "roc-axum-host"
            ),
            OtlpConfig::Enabled {
                endpoint: "http://127.0.0.1:4317".into(),
                service_name: "custom-svc".into(),
            }
        );
        assert_eq!(
            OtlpConfig::parse_env(Some("http://otel:4317"), None, "roc-axum-host"),
            OtlpConfig::Enabled {
                endpoint: "http://otel:4317".into(),
                service_name: "roc-axum-host".into(),
            }
        );
    }

    #[test]
    fn grpc_metadata_roundtrips_w3c_traceparent_and_request_id() {
        global::set_text_map_propagator(TraceContextPropagator::new());

        let trace_id = TraceId::from_hex("4bf92f3577b34da6a3ce929d0e0e4736").unwrap();
        let span_id = SpanId::from_hex("00f067aa0ba902b7").unwrap();
        let span_ctx = SpanContext::new(
            trace_id,
            span_id,
            TraceFlags::SAMPLED,
            true,
            TraceState::default(),
        );
        let cx = Context::new().with_remote_span_context(span_ctx);

        let mut md = MetadataMap::new();
        inject_context_into_metadata(&cx, &mut md, Some("req-42-99"));

        assert_eq!(
            md.get("traceparent").and_then(|v| v.to_str().ok()),
            Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
        );

        let (extracted_cx, req_id) = extract_grpc_parent_context(&md);
        let extracted_span = extracted_cx.span();
        let extracted_sc = extracted_span.span_context();
        assert!(extracted_sc.is_valid());
        assert_eq!(extracted_sc.trace_id(), trace_id);
        assert_eq!(extracted_sc.span_id(), span_id);
        assert_eq!(req_id.as_deref(), Some("req-42-99"));
    }

    #[test]
    fn http_header_extractor_parses_w3c_traceparent() {
        global::set_text_map_propagator(TraceContextPropagator::new());

        let mut headers = http::HeaderMap::new();
        headers.insert(
            "traceparent",
            http::HeaderValue::from_static(
                "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01",
            ),
        );
        let cx = extract_http_parent_context(&headers);
        let span = cx.span();
        let sc = span.span_context();
        assert!(sc.is_valid());
        assert_eq!(
            sc.trace_id().to_string(),
            "0af7651916cd43dd8448eb211c80319c"
        );
        assert_eq!(sc.span_id().to_string(), "b7ad6b7169203331");
    }
}
