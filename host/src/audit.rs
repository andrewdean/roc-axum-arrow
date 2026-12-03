//! Structured JSONL Cedar authorization audit trail + atomic decision counters.
//!
//! Always tracks `allow`, `allow_rls`, and `deny` counters for `/metrics`.
//! When `AUDIT_LOG_FILE` is set, appends one JSON line per Cedar authorization decision
//! (`ts_unix_ms`, `principal`, `role`, `action`, `dataset`, `decision`, `rls_predicates`,
//! `latency_us`) and flushes immediately for real-time log tailing / SIEM ingestion.

use anyhow::{Context, Result};
use serde::Serialize;
use std::{
    fs::{File, OpenOptions},
    io::{BufWriter, Write},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

#[derive(Debug, Clone, Serialize)]
pub struct AuditPredicate<'a> {
    pub col: &'a str,
    pub op: &'a str,
    pub val: &'a str,
}

#[derive(Debug, Clone, Serialize)]
struct AuditRecord<'a> {
    ts_unix_ms: u128,
    principal: &'a str,
    role: &'a str,
    action: &'a str,
    dataset: &'a str,
    decision: &'a str,
    rls_predicates: &'a [AuditPredicate<'a>],
    latency_us: u64,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct AuditStats {
    pub allow_total: u64,
    pub allow_rls_total: u64,
    pub deny_total: u64,
}

struct AuditSink {
    writer: Mutex<Option<BufWriter<File>>>,
    path_label: Option<String>,
    allow_total: AtomicU64,
    allow_rls_total: AtomicU64,
    deny_total: AtomicU64,
}

#[derive(Clone)]
pub struct AuditLogger {
    inner: Arc<AuditSink>,
}

impl AuditLogger {
    pub fn disabled() -> Self {
        Self {
            inner: Arc::new(AuditSink {
                writer: Mutex::new(None),
                path_label: None,
                allow_total: AtomicU64::new(0),
                allow_rls_total: AtomicU64::new(0),
                deny_total: AtomicU64::new(0),
            }),
        }
    }

    pub fn open(path: Option<&str>) -> Result<Self> {
        let Some(p) = path.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(Self::disabled());
        };
        let pb = PathBuf::from(p);
        if let Some(parent) = pb.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create audit log directory for {p}"))?;
        }
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&pb)
            .with_context(|| format!("failed to open AUDIT_LOG_FILE={p}"))?;
        Ok(Self {
            inner: Arc::new(AuditSink {
                writer: Mutex::new(Some(BufWriter::new(file))),
                path_label: Some(p.to_owned()),
                allow_total: AtomicU64::new(0),
                allow_rls_total: AtomicU64::new(0),
                deny_total: AtomicU64::new(0),
            }),
        })
    }

    pub fn path_label(&self) -> Option<&str> {
        self.inner.path_label.as_deref()
    }

    pub fn stats(&self) -> AuditStats {
        AuditStats {
            allow_total: self.inner.allow_total.load(Ordering::Relaxed),
            allow_rls_total: self.inner.allow_rls_total.load(Ordering::Relaxed),
            deny_total: self.inner.deny_total.load(Ordering::Relaxed),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn record(
        &self,
        principal: &str,
        role: &str,
        action: &str,
        dataset: &str,
        decision: &str,
        rls_predicates: &[AuditPredicate<'_>],
        latency_us: u64,
    ) {
        match decision {
            "allow" => {
                self.inner.allow_total.fetch_add(1, Ordering::Relaxed);
            }
            "allow_rls" => {
                self.inner.allow_rls_total.fetch_add(1, Ordering::Relaxed);
            }
            _ => {
                self.inner.deny_total.fetch_add(1, Ordering::Relaxed);
            }
        }

        let Ok(mut guard) = self.inner.writer.lock() else {
            return;
        };
        let Some(writer) = guard.as_mut() else {
            return;
        };

        let ts_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        let rec = AuditRecord {
            ts_unix_ms,
            principal,
            role,
            action,
            dataset,
            decision,
            rls_predicates,
            latency_us,
        };
        if let Ok(line) = serde_json::to_string(&rec) {
            let _ = writeln!(writer, "{line}");
            let _ = writer.flush();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_structured_jsonl_and_tracks_counters() {
        let tmp = std::env::temp_dir().join(format!("roc_audit_test_{}.jsonl", std::process::id()));
        let _ = std::fs::remove_file(&tmp);

        let logger = AuditLogger::open(Some(tmp.to_str().unwrap())).unwrap();
        logger.record("alice", "admin", "Query", "equity-000.csv", "allow", &[], 42);
        logger.record(
            "bob",
            "emea_desk",
            "Query",
            "account-000.csv",
            "allow_rls",
            &[AuditPredicate {
                col: "currency_code",
                op: "in",
                val: "EUR,GBP",
            }],
            85,
        );
        logger.record(
            "carol",
            "iex_trader",
            "Export",
            "trades-10m.csv",
            "deny",
            &[],
            33,
        );

        let st = logger.stats();
        assert_eq!(st.allow_total, 1);
        assert_eq!(st.allow_rls_total, 1);
        assert_eq!(st.deny_total, 1);

        let body = std::fs::read_to_string(&tmp).unwrap();
        let lines: Vec<serde_json::Value> = body
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 3);
        assert_eq!(lines[0]["principal"], "alice");
        assert_eq!(lines[0]["decision"], "allow");
        assert_eq!(lines[1]["principal"], "bob");
        assert_eq!(lines[1]["decision"], "allow_rls");
        assert_eq!(lines[1]["rls_predicates"][0]["col"], "currency_code");
        assert_eq!(lines[2]["principal"], "carol");
        assert_eq!(lines[2]["decision"], "deny");

        let _ = std::fs::remove_file(&tmp);
    }
}
