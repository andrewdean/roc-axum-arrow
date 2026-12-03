//! Structured JSONL Cedar authorization audit trail + atomic decision counters.
//!
//! Always tracks `allow`, `allow_rls`, and `deny` counters for `/metrics`.
//! When `AUDIT_LOG_FILE` is set, appends one JSON line per Cedar authorization decision
//! (`ts_unix_ms`, `principal`, `role`, `action`, `dataset`, `decision`, `rls_predicates`,
//! `latency_us`) and flushes immediately for real-time log tailing / SIEM ingestion.

use anyhow::{Context, Result};
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde::Serialize;
use std::{
    collections::VecDeque,
    fs::{File, OpenOptions},
    io::{BufWriter, Write},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

const AUDIT_RING_CAPACITY: usize = 1000;

#[derive(Debug, Clone, Serialize)]
pub struct AuditPredicate<'a> {
    pub col: &'a str,
    pub op: &'a str,
    pub val: &'a str,
}

#[derive(Debug, Clone, Serialize)]
pub struct AuditEvent {
    pub ts_unix_ms: i64,
    pub principal: String,
    pub role: String,
    pub action: String,
    pub dataset: String,
    pub decision: String,
    pub rls_predicates: String,
    pub latency_us: i64,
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

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize)]
pub struct AuditStats {
    pub allow_total: u64,
    pub allow_rls_total: u64,
    pub deny_total: u64,
}

struct AuditSink {
    writer: Mutex<Option<BufWriter<File>>>,
    ring: Mutex<VecDeque<AuditEvent>>,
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
                ring: Mutex::new(VecDeque::with_capacity(128)),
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
                ring: Mutex::new(VecDeque::with_capacity(128)),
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

    /// Returns up to `limit` most recent Cedar enforcement events (newest first).
    pub fn recent(&self, limit: usize) -> Vec<AuditEvent> {
        let cap = limit.clamp(1, AUDIT_RING_CAPACITY);
        let Ok(guard) = self.inner.ring.lock() else {
            return Vec::new();
        };
        guard.iter().rev().take(cap).cloned().collect()
    }

    /// Materializes the live in-memory audit ring buffer as a zero-I/O Arrow `RecordBatch`
    /// for querying via DataFusion SQL Workbench (`SELECT * FROM audit_events`).
    pub fn to_record_batch(&self) -> Result<(Arc<Schema>, RecordBatch)> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("ts_unix_ms", DataType::Int64, false),
            Field::new("principal", DataType::Utf8, false),
            Field::new("role", DataType::Utf8, false),
            Field::new("action", DataType::Utf8, false),
            Field::new("dataset", DataType::Utf8, false),
            Field::new("decision", DataType::Utf8, false),
            Field::new("rls_predicates", DataType::Utf8, false),
            Field::new("latency_us", DataType::Int64, false),
        ]));
        let events = self.recent(AUDIT_RING_CAPACITY);
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(events.iter().map(|e| e.ts_unix_ms))),
                Arc::new(StringArray::from_iter_values(events.iter().map(|e| e.principal.as_str()))),
                Arc::new(StringArray::from_iter_values(events.iter().map(|e| e.role.as_str()))),
                Arc::new(StringArray::from_iter_values(events.iter().map(|e| e.action.as_str()))),
                Arc::new(StringArray::from_iter_values(events.iter().map(|e| e.dataset.as_str()))),
                Arc::new(StringArray::from_iter_values(events.iter().map(|e| e.decision.as_str()))),
                Arc::new(StringArray::from_iter_values(
                    events.iter().map(|e| e.rls_predicates.as_str()),
                )),
                Arc::new(Int64Array::from_iter_values(events.iter().map(|e| e.latency_us))),
            ],
        )?;
        Ok((schema, batch))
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

        let ts_unix_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);

        let rls_summary = if rls_predicates.is_empty() {
            String::new()
        } else {
            rls_predicates
                .iter()
                .map(|p| format!("{} {} {}", p.col, p.op, p.val))
                .collect::<Vec<_>>()
                .join(" AND ")
        };

        if let Ok(mut ring) = self.inner.ring.lock() {
            if ring.len() >= AUDIT_RING_CAPACITY {
                ring.pop_front();
            }
            ring.push_back(AuditEvent {
                ts_unix_ms: ts_unix_ms.min(i64::MAX as u128) as i64,
                principal: principal.to_owned(),
                role: role.to_owned(),
                action: action.to_owned(),
                dataset: dataset.to_owned(),
                decision: decision.to_owned(),
                rls_predicates: rls_summary,
                latency_us: latency_us.min(i64::MAX as u64) as i64,
            });
        }

        let Ok(mut guard) = self.inner.writer.lock() else {
            return;
        };
        let Some(writer) = guard.as_mut() else {
            return;
        };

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

        let recent = logger.recent(10);
        assert_eq!(recent.len(), 3);
        assert_eq!(recent[0].decision, "deny");
        assert_eq!(recent[1].rls_predicates, "currency_code in EUR,GBP");

        let (schema, batch) = logger.to_record_batch().expect("audit arrow batch");
        assert_eq!(batch.num_rows(), 3);
        assert!(schema.index_of("decision").is_ok());
        assert!(schema.index_of("latency_us").is_ok());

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
