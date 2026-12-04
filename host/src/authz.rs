//! AWS Cedar Policy Decision Point (PDP) for RBAC + Row-Level Security (RLS)
//! + Column-Level Security (CLS).
//!
//! Uses `cedar-policy` partial evaluation (`is_authorized_partial`) with known
//! `(principal, role, action, resource.dataset)` and unknown row/column attributes,
//! compiling residual `.cedar` policies once per ticket/request into deduplicated
//! Arrow/DataFusion filter pushdowns and zero-copy Arrow `Schema`/`RecordBatch`
//! projections.

use crate::audit::{AuditDecision, AuditEntry, AuditError, AuditLogger, AuditStats};
use anyhow::{Context, Result};
use arrow_array::RecordBatch;
use arrow_schema::{ArrowError, Schema};
use cedar_policy::{
    Authorizer, Context as CedarContext, Decision, Effect, Entities, Entity, EntityId,
    EntityTypeName, EntityUid, PolicySet, Request, RestrictedExpression, Schema as CedarSchema,
    ValidationMode, Validator,
};
pub use query_core::{Predicate as RlsPredicate, PredicateOp, SqlTableScope, TableAccess};
use serde_json::Value;
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fmt,
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, LazyLock, RwLock},
    time::{Instant, SystemTime},
};
use thiserror::Error;

const EMBEDDED_POLICIES: &str = include_str!("../../policies/authz.cedar");
const EMBEDDED_SCHEMA: &str = include_str!("../../policies/schema.cedarschema");

static CEDAR_SCHEMA: LazyLock<CedarSchema> = LazyLock::new(|| {
    CedarSchema::from_cedarschema_str(EMBEDDED_SCHEMA)
        .expect("embedded policies/schema.cedarschema must be valid")
        .0
});

fn parse_and_validate_policies(src: &str, label: &str) -> Result<PolicySet> {
    let policy_set =
        PolicySet::from_str(src).with_context(|| format!("failed to parse Cedar policy set ({label})"))?;
    let validator = Validator::new(CEDAR_SCHEMA.clone());
    let outcome = validator.validate(&policy_set, ValidationMode::Strict);
    if !outcome.validation_passed() {
        let details = outcome
            .validation_errors()
            .map(|e| e.to_string())
            .collect::<Vec<_>>()
            .join("; ");
        anyhow::bail!("Cedar schema validation failed ({label}): {details}");
    }
    Ok(policy_set)
}

/// Row attributes exposed as Cedar `Unknown`s for partial-evaluation RLS compilation.
const UNKNOWN_ROW_ATTRS: &[&str] = &[
    "voting_rights",
    "currency_code",
    "venue",
    "share_class",
    "account_type",
    "status",
    "side",
    "symbol",
    "region",
];

/// Logical tables exposed inside the Read-Only DataFusion SQL Workbench, mapped to their
/// underlying catalog dataset identifiers so Cedar RLS (`Action::"Query"`) and CLS
/// (`Action::"ViewColumn"`) policies govern ad-hoc SQL identically to structured tabs.
pub const SQL_LOGICAL_TABLES: &[(&str, &str)] = &[
    ("equities", "equity-000.csv"),
    ("accounts", "account-000.csv"),
    ("trades", "trades-10m.csv"),
    ("venues", "venues-000.csv"),
];

// ---------------------------------------------------------------------------
// Boundary Newtypes, Sealed Proofs & Typed Errors
// ---------------------------------------------------------------------------

/// Normalized Cedar role identifier (e.g. `admin`, `emea_desk`, `iex_trader`).
/// Unknown names are preserved verbatim so Cedar fails closed (`Deny`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize)]
#[serde(transparent)]
pub struct CedarRole(String);

impl CedarRole {
    pub fn parse(raw: &str) -> Self {
        let normalized = match raw.trim().to_ascii_lowercase().as_str() {
            "" | "admin" => "admin".to_owned(),
            "emea" | "emea_desk" => "emea_desk".to_owned(),
            "iex" | "iex_trader" => "iex_trader".to_owned(),
            other => other.to_owned(),
        };
        Self(normalized)
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for CedarRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for CedarRole {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Non-empty, ASCII-sanitized Cedar user subject (`User::"<subject>"`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize)]
#[serde(transparent)]
pub struct Subject(String);

impl Subject {
    pub fn from_raw_or_role(raw: &str, role: &CedarRole) -> Self {
        let cleaned: String = raw
            .trim()
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.' | '@' | ':'))
            .take(64)
            .collect();
        if cleaned.is_empty() {
            Self(role.as_str().to_owned())
        } else {
            Self(cleaned)
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Subject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for Subject {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Sealed filter JSON proven to have passed Cedar authorization and RLS
/// predicate injection. Constructible *exclusively* by [`CedarAuthorizer::authorize_filter`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AuthorizedFilter(String);

impl AuthorizedFilter {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

#[derive(Debug, Error)]
pub enum AuthzError {
    #[error("access denied by Cedar policy for action {action:?} on dataset '{dataset}'")]
    Denied {
        action: AuthzAction,
        dataset: String,
    },
    #[error("unknown Cedar action '{0}' (expected Query, Export, LiveTape, SqlQuery, ViewAudit)")]
    UnknownAction(String),
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum AuthzAction {
    Query,
    Export,
    LiveTape,
    SqlQuery,
    ViewAudit,
}

impl AuthzAction {
    pub const fn cedar_id(self) -> &'static str {
        match self {
            Self::Query => "Query",
            Self::Export => "Export",
            Self::LiveTape => "LiveTape",
            Self::SqlQuery => "SqlQuery",
            Self::ViewAudit => "ViewAudit",
        }
    }
}

impl FromStr for AuthzAction {
    type Err = AuthzError;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "query" => Ok(Self::Query),
            "export" => Ok(Self::Export),
            "livetape" | "live_tape" => Ok(Self::LiveTape),
            "sqlquery" | "sql_query" | "sql" => Ok(Self::SqlQuery),
            "viewaudit" | "view_audit" | "audit" => Ok(Self::ViewAudit),
            other => Err(AuthzError::UnknownAction(other.to_owned())),
        }
    }
}

/// Controls whether a Cedar evaluation emits an entry to the structured audit trail.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum AuditMode {
    Record,
    Skip,
}

#[derive(Debug, thiserror::Error)]
pub enum PolicyApplyError {
    #[error("{0}")]
    InvalidPolicy(String),
    #[error("active policy source is read-only (set CEDAR_POLICY_FILE to enable live saves)")]
    ReadOnlySource,
    #[error("failed to write policy file: {0}")]
    Io(#[from] std::io::Error),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthzDecision {
    AllowUnrestricted,
    AllowWithRls(Vec<RlsPredicate>),
    Deny,
}

impl AuthzDecision {
    pub const fn is_allowed(&self) -> bool {
        !matches!(self, Self::Deny)
    }
}

/// Fail-closed Column-Level Security projection result.
#[derive(Debug, Clone)]
pub enum ClsProjection {
    Unrestricted(Arc<Schema>),
    Projected {
        schema: Arc<Schema>,
        keep_indices: Vec<usize>,
    },
}

impl ClsProjection {
    pub fn schema(&self) -> &Arc<Schema> {
        match self {
            Self::Unrestricted(s) | Self::Projected { schema: s, .. } => s,
        }
    }

    pub fn project_batch(&self, batch: &RecordBatch) -> Result<RecordBatch, ArrowError> {
        match self {
            Self::Unrestricted(_) => Ok(batch.clone()),
            Self::Projected { keep_indices, .. } => batch.project(keep_indices),
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct ActionCapabilities {
    pub can_query: bool,
    pub can_export: bool,
    pub can_live_tape: bool,
    pub can_sql_query: bool,
}

/// Backing source for active Cedar policies (eliminates paired `Option`s on `LoadedPolicies`).
enum PolicySource {
    Embedded,
    Inline,
    File {
        path: PathBuf,
        label: String,
        last_stat: Option<(SystemTime, u64)>,
        reload_count: u64,
    },
}

impl PolicySource {
    fn label(&self) -> &str {
        match self {
            Self::Embedded => "embedded:policies/authz.cedar",
            Self::Inline => "candidate:inline",
            Self::File { label, .. } => label.as_str(),
        }
    }

    fn reload_count(&self) -> u64 {
        match self {
            Self::File { reload_count, .. } => *reload_count,
            Self::Embedded | Self::Inline => 0,
        }
    }
}

struct LoadedPolicies {
    policy_set: Arc<PolicySet>,
    policy_count: usize,
    source: PolicySource,
    last_src: String,
}

fn file_stat_sig(path: &Path) -> Option<(SystemTime, u64)> {
    let meta = std::fs::metadata(path).ok()?;
    let mtime = meta.modified().ok()?;
    Some((mtime, meta.len()))
}

#[derive(Clone)]
pub struct CedarAuthorizer {
    inner: Arc<RwLock<LoadedPolicies>>,
    audit: AuditLogger,
}

impl CedarAuthorizer {
    /// Loads Cedar policies from `override_path` (if provided), else `policies/authz.cedar`
    /// on disk (if present), else the embedded default policy set.
    #[allow(dead_code)]
    pub fn load(override_path: Option<&str>) -> Result<Self> {
        Self::load_with_audit(override_path, AuditLogger::disabled())
    }

    pub fn load_with_audit(override_path: Option<&str>, audit: AuditLogger) -> Result<Self> {
        let (src, source) = if let Some(p) = override_path.filter(|s| !s.trim().is_empty()) {
            let pb = PathBuf::from(p);
            let text = std::fs::read_to_string(&pb)
                .with_context(|| format!("failed to read CEDAR_POLICY_FILE={p}"))?;
            let last_stat = file_stat_sig(&pb);
            (
                text,
                PolicySource::File {
                    path: pb,
                    label: p.to_owned(),
                    last_stat,
                    reload_count: 0,
                },
            )
        } else if let Ok(text) = std::fs::read_to_string("policies/authz.cedar") {
            let pb = PathBuf::from("policies/authz.cedar");
            let last_stat = file_stat_sig(&pb);
            (
                text,
                PolicySource::File {
                    path: pb,
                    label: "policies/authz.cedar".to_owned(),
                    last_stat,
                    reload_count: 0,
                },
            )
        } else {
            (EMBEDDED_POLICIES.to_owned(), PolicySource::Embedded)
        };

        let policy_set = parse_and_validate_policies(&src, source.label())?;
        let policy_count = policy_set.policies().count();

        Ok(Self {
            inner: Arc::new(RwLock::new(LoadedPolicies {
                policy_set: Arc::new(policy_set),
                policy_count,
                source,
                last_src: src,
            })),
            audit,
        })
    }

    /// Compiles and strictly schema-validates a candidate `.cedar` policy string in-memory
    /// without touching disk or audit logs (used by Admin-only `POST /api/cedar/validate`).
    pub fn from_policy_str(src: &str) -> Result<Self> {
        let policy_set = parse_and_validate_policies(src, "candidate:inline")?;
        let policy_count = policy_set.policies().count();
        Ok(Self {
            inner: Arc::new(RwLock::new(LoadedPolicies {
                policy_set: Arc::new(policy_set),
                policy_count,
                source: PolicySource::Inline,
                last_src: src.to_owned(),
            })),
            audit: AuditLogger::disabled(),
        })
    }

    pub fn audit_stats(&self) -> AuditStats {
        self.audit.stats()
    }

    pub fn audit_log_path(&self) -> Option<&str> {
        self.audit.path_label()
    }

    pub fn recent_audit_events(&self, limit: usize) -> Vec<crate::audit::AuditEvent> {
        self.audit.recent(limit)
    }

    pub fn audit_record_batch(&self) -> Result<(Arc<Schema>, RecordBatch), AuditError> {
        self.audit.to_record_batch()
    }

    pub fn can_view_audit(&self, principal: &str, role: &str) -> bool {
        self.authorize_principal(
            principal,
            role,
            AuthzAction::ViewAudit,
            "__audit__",
            AuditMode::Skip,
        )
        .is_allowed()
    }

    pub fn policy_count(&self) -> usize {
        self.inner.read().map(|g| g.policy_count).unwrap_or(0)
    }

    pub fn source_label(&self) -> String {
        self.inner
            .read()
            .map(|g| g.source.label().to_owned())
            .unwrap_or_default()
    }

    pub fn reload_count(&self) -> u64 {
        self.inner
            .read()
            .map(|g| g.source.reload_count())
            .unwrap_or(0)
    }

    pub fn policy_source_text(&self) -> String {
        self.inner
            .read()
            .map(|g| g.last_src.clone())
            .unwrap_or_default()
    }

    pub fn is_file_backed(&self) -> bool {
        self.inner
            .read()
            .map(|g| matches!(g.source, PolicySource::File { .. }))
            .unwrap_or(false)
    }

    /// Strictly validates `src` against the Cedar schema, atomically persists it to the backing
    /// `CEDAR_POLICY_FILE`, and hot-swaps the active policy set in memory.
    /// Returns an error without touching disk or active policies if validation fails or if the
    /// authorizer is running on embedded read-only policies.
    pub fn apply_policy_str(&self, src: &str) -> Result<(usize, u64), PolicyApplyError> {
        let next_set = parse_and_validate_policies(src, "policy-editor")
            .map_err(|e| PolicyApplyError::InvalidPolicy(format!("{e:#}")))?;
        let count = next_set.policies().count();

        let mut g = self
            .inner
            .write()
            .map_err(|_| PolicyApplyError::Io(std::io::Error::other("policy lock poisoned")))?;

        let (path, label) = match &g.source {
            PolicySource::File { path, label, .. } => (path.clone(), label.clone()),
            PolicySource::Embedded | PolicySource::Inline => {
                return Err(PolicyApplyError::ReadOnlySource);
            }
        };

        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        let tmp_path = parent.join(format!(
            ".cedar-apply-{}-{}.tmp",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        ));
        std::fs::write(&tmp_path, src)?;
        if let Err(err) = std::fs::rename(&tmp_path, &path) {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(PolicyApplyError::Io(err));
        }

        let next_stat = file_stat_sig(&path);
        g.policy_set = Arc::new(next_set);
        g.policy_count = count;
        g.last_src = src.to_owned();
        let next_reload = if let PolicySource::File {
            last_stat,
            reload_count,
            ..
        } = &mut g.source
        {
            *last_stat = next_stat;
            *reload_count += 1;
            *reload_count
        } else {
            0
        };
        tracing::info!(
            policy_count = count,
            source = %label,
            reload_count = next_reload,
            "applied & hot-reloaded AWS Cedar policies via admin API"
        );
        Ok((count, next_reload))
    }

    /// Checks whether the backing `.cedar` policy file changed on disk and atomically
    /// hot-reloads it. On syntax/IO errors, logs a warning and retains the last valid
    /// policy set so authorization stays fail-safe and uninterrupted.
    pub fn reload_if_changed(&self) -> bool {
        let (path, prev_stat) = {
            let Ok(g) = self.inner.read() else {
                return false;
            };
            match &g.source {
                PolicySource::File {
                    path, last_stat, ..
                } => (path.clone(), *last_stat),
                PolicySource::Embedded | PolicySource::Inline => return false,
            }
        };

        let Some(curr_stat) = file_stat_sig(&path) else {
            return false;
        };
        if prev_stat == Some(curr_stat) {
            return false;
        }

        let Ok(src) = std::fs::read_to_string(&path) else {
            return false;
        };

        let Ok(mut g) = self.inner.write() else {
            return false;
        };
        if let PolicySource::File { last_stat, .. } = &mut g.source {
            *last_stat = Some(curr_stat);
        }
        if src == g.last_src {
            return false;
        }

        match parse_and_validate_policies(&src, g.source.label()) {
            Ok(next_set) => {
                let count = next_set.policies().count();
                g.policy_set = Arc::new(next_set);
                g.policy_count = count;
                g.last_src = src;
                if let PolicySource::File {
                    label,
                    reload_count,
                    ..
                } = &mut g.source
                {
                    *reload_count += 1;
                    tracing::info!(
                        policy_count = count,
                        source = %label,
                        reload_count = *reload_count,
                        "hot-reloaded AWS Cedar policies"
                    );
                }
                true
            }
            Err(err) => {
                tracing::warn!(
                    source = %g.source.label(),
                    error = %err,
                    "AWS Cedar policy hot-reload failed; keeping previous valid policy set"
                );
                false
            }
        }
    }

    /// Normalizes role aliases (`""`/`"admin"`, `"emea"`/`"emea_desk"`, `"iex"`/`"iex_trader"`).
    /// Unknown role names are preserved as-is so Cedar fails closed (`Deny`).
    pub fn normalize_role(raw: &str) -> String {
        CedarRole::parse(raw).as_str().to_owned()
    }

    /// Evaluates Cedar policies for `(role, action, dataset)` using partial evaluation.
    #[allow(dead_code)]
    pub fn authorize_dataset(
        &self,
        role: &str,
        action: AuthzAction,
        dataset: &str,
    ) -> AuthzDecision {
        self.authorize_principal(role, role, action, dataset, AuditMode::Skip)
    }

    /// Evaluates Cedar policies for `(User::<principal> in Role::<role>, action, dataset)`
    /// using partial evaluation, optionally emitting a structured JSONL audit log entry.
    pub fn authorize_principal(
        &self,
        principal: &str,
        role: &str,
        action: AuthzAction,
        dataset: &str,
        audit_mode: AuditMode,
    ) -> AuthzDecision {
        let t0 = Instant::now();
        let _ = self.reload_if_changed();
        let norm_role = CedarRole::parse(role);
        let subject = Subject::from_raw_or_role(principal, &norm_role);

        let decision = self.eval_partial(&subject, &norm_role, action, dataset);

        if audit_mode == AuditMode::Record {
            let latency_us = t0.elapsed().as_micros().min(u64::MAX as u128) as u64;
            let (audit_decision, rls_preds): (AuditDecision, &[RlsPredicate]) = match &decision {
                AuthzDecision::AllowUnrestricted => (AuditDecision::Allow, &[]),
                AuthzDecision::AllowWithRls(preds) => (AuditDecision::AllowRls, preds.as_slice()),
                AuthzDecision::Deny => (AuditDecision::Deny, &[]),
            };
            self.audit.record(AuditEntry {
                principal: subject.as_str(),
                role: norm_role.as_str(),
                action: action.cedar_id(),
                dataset,
                decision: audit_decision,
                rls_predicates: rls_preds,
                latency_us,
            });
        }

        decision
    }

    fn eval_partial(
        &self,
        principal: &Subject,
        role: &CedarRole,
        action: AuthzAction,
        dataset: &str,
    ) -> AuthzDecision {
        let policy_set = match self.inner.read() {
            Ok(g) => g.policy_set.clone(),
            Err(_) => return AuthzDecision::Deny,
        };

        let Ok((request, entities)) = build_partial_request(principal, role, action, dataset)
        else {
            return AuthzDecision::Deny;
        };

        let authorizer = Authorizer::new();
        let partial = authorizer.is_authorized_partial(&request, &policy_set, &entities);

        match partial.decision() {
            Some(Decision::Allow) => AuthzDecision::AllowUnrestricted,
            Some(Decision::Deny) => AuthzDecision::Deny,
            None => {
                // Fail closed if any residual `forbid` policy remains un-eliminated
                // or any permit residual cannot be cleanly compiled.
                let permit_preds: Option<Vec<Vec<RlsPredicate>>> = partial
                    .nontrivial_residuals()
                    .map(|residual| {
                        if residual.effect() == Effect::Forbid {
                            return None;
                        }
                        let json = residual.to_json().ok()?;
                        compile_residual_policy_json(&json).filter(|p| !p.is_empty())
                    })
                    .collect();

                match permit_preds.as_deref() {
                    Some([single]) => AuthzDecision::AllowWithRls(single.clone()),
                    _ => AuthzDecision::Deny,
                }
            }
        }
    }

    /// Computes live action-level UI capabilities (`Query`, `Export`, `LiveTape`, `SqlQuery`)
    /// directly from the active Cedar policy set (without polluting audit logs).
    #[allow(dead_code)]
    pub fn capabilities_for(&self, role: &str, dataset: &str) -> ActionCapabilities {
        self.capabilities_for_principal(role, role, dataset)
    }

    pub fn capabilities_for_principal(
        &self,
        principal: &str,
        role: &str,
        dataset: &str,
    ) -> ActionCapabilities {
        let check = |action, ds| {
            self.authorize_principal(principal, role, action, ds, AuditMode::Skip)
                .is_allowed()
        };
        ActionCapabilities {
            can_query: check(AuthzAction::Query, dataset),
            can_export: check(AuthzAction::Export, dataset),
            can_live_tape: check(AuthzAction::LiveTape, dataset),
            can_sql_query: check(AuthzAction::SqlQuery, "__sql__"),
        }
    }

    /// Evaluates Cedar Column-Level Security (`Action::"ViewColumn"`, `resource is Column`)
    /// for a single `(principal, role, dataset, column)` tuple.
    pub fn can_view_column(
        &self,
        principal: &str,
        role: &str,
        dataset: &str,
        column: &str,
    ) -> bool {
        let _ = self.reload_if_changed();
        let Ok(policy_set) = self.inner.read().map(|g| g.policy_set.clone()) else {
            return false;
        };
        let norm_role = CedarRole::parse(role);
        let subject = Subject::from_raw_or_role(principal, &norm_role);
        let Ok((request, entities)) = build_column_request(&subject, &norm_role, dataset, column)
        else {
            return false;
        };
        Authorizer::new()
            .is_authorized(&request, &policy_set, &entities)
            .decision()
            == Decision::Allow
    }

    /// Returns the list of columns denied by Cedar CLS (`Action::"ViewColumn"`) from `columns`.
    pub fn denied_columns(
        &self,
        principal: &str,
        role: &str,
        dataset: &str,
        columns: &[&str],
    ) -> Vec<String> {
        columns
            .iter()
            .filter(|&&c| !self.can_view_column(principal, role, dataset, c))
            .map(|&c| c.to_owned())
            .collect()
    }

    /// Evaluates Cedar CLS against a known set of dataset columns to produce a human-readable
    /// UI badge summary (e.g. `"CLS: fee_bps, lit_market hidden"` or `""` if none).
    #[allow(dead_code)]
    pub fn cls_badge_for(
        &self,
        principal: &str,
        role: &str,
        dataset: &str,
        columns: &[&str],
    ) -> String {
        let denied = self.denied_columns(principal, role, dataset, columns);
        if denied.is_empty() {
            String::new()
        } else {
            format!("CLS: {} hidden", denied.join(", "))
        }
    }

    /// Partial-evaluates Cedar CLS (`Action::"ViewColumn"`, `resource.column == Unknown("column")`)
    /// to extract the sorted, deduplicated set of forbidden column names without requiring local
    /// schemas. Returns `None` (fail-closed) if all columns are denied or unrepresentable.
    pub fn denied_columns_partial(
        &self,
        principal: &str,
        role: &str,
        dataset: &str,
    ) -> Option<Vec<String>> {
        let _ = self.reload_if_changed();
        let policy_set = self.inner.read().ok()?.policy_set.clone();
        let norm_role = CedarRole::parse(role);
        let subject = Subject::from_raw_or_role(principal, &norm_role);
        let (request, entities) =
            build_partial_column_request(&subject, &norm_role, dataset).ok()?;
        let partial = Authorizer::new().is_authorized_partial(&request, &policy_set, &entities);

        match partial.decision() {
            Some(Decision::Allow) => Some(Vec::new()),
            Some(Decision::Deny) => None,
            None => {
                let mut denied = BTreeSet::new();
                for residual in partial.nontrivial_residuals() {
                    if residual.effect() != Effect::Forbid {
                        continue;
                    }
                    let json = residual.to_json().ok()?;
                    let preds = compile_residual_policy_json(&json)?;
                    if preds.is_empty() {
                        return None;
                    }
                    for pred in preds {
                        if pred.col != "column" {
                            return None;
                        }
                        match pred.op {
                            PredicateOp::Eq => {
                                denied.insert(pred.val);
                            }
                            PredicateOp::In => {
                                denied.extend(
                                    pred.val
                                        .split(',')
                                        .map(str::trim)
                                        .filter(|s| !s.is_empty())
                                        .map(str::to_owned),
                                );
                            }
                            _ => return None,
                        }
                    }
                }
                Some(denied.into_iter().collect())
            }
        }
    }

    /// Compiles per-table Cedar RLS (`Action::"Query"`) + CLS (`Action::"ViewColumn"`) scopes
    /// for all logical SQL Workbench tables (`equities`, `accounts`, `trades`, `venues`).
    #[cfg(test)]
    pub fn sql_table_scopes(
        &self,
        principal: &str,
        role: &str,
    ) -> HashMap<String, SqlTableScope> {
        let default_tables: Vec<(String, String)> = SQL_LOGICAL_TABLES
            .iter()
            .map(|&(a, s)| (a.to_owned(), s.to_owned()))
            .collect();
        self.sql_table_scopes_for_tables(principal, role, &default_tables)
    }

    /// Compiles per-table Cedar RLS + CLS scopes for any dynamically discovered `(alias, source)`
    /// tables in `DATA_DIR`, failing closed on any table not explicitly permitted by Cedar.
    pub fn sql_table_scopes_for_tables(
        &self,
        principal: &str,
        role: &str,
        tables: &[(String, String)],
    ) -> HashMap<String, SqlTableScope> {
        tables
            .iter()
            .map(|(alias, source)| {
                let decision = self.authorize_principal(
                    principal,
                    role,
                    AuthzAction::Query,
                    source,
                    AuditMode::Skip,
                );
                let rls_preds = match decision {
                    AuthzDecision::Deny => None,
                    AuthzDecision::AllowUnrestricted => Some(Vec::new()),
                    AuthzDecision::AllowWithRls(preds) => Some(preds),
                };
                let scope = rls_preds
                    .and_then(|preds| {
                        self.denied_columns_partial(principal, role, source)
                            .map(|denied_columns| {
                                SqlTableScope::allowed(source.clone(), preds, denied_columns)
                            })
                    })
                    .unwrap_or_else(|| SqlTableScope::denied(source.clone()));
                (alias.clone(), scope)
            })
            .collect()
    }

    /// Fail-closed Arrow `Schema` projection against Cedar Column-Level Security (`Action::"ViewColumn"`).
    pub fn project_schema_cls(
        &self,
        schema: &Arc<Schema>,
        principal: &str,
        role: &str,
        dataset: &str,
    ) -> Result<ClsProjection, ArrowError> {
        let keep: Vec<usize> = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, field)| self.can_view_column(principal, role, dataset, field.name()))
            .map(|(idx, _)| idx)
            .collect();

        if keep.len() == schema.fields().len() {
            Ok(ClsProjection::Unrestricted(schema.clone()))
        } else {
            let projected = Arc::new(schema.project(&keep)?);
            Ok(ClsProjection::Projected {
                schema: projected,
                keep_indices: keep,
            })
        }
    }

    /// Authorizes `(User::<principal> in Role::<role>, action, dataset)` via Cedar, emits a
    /// structured audit record, and injects any required RLS predicates into a sealed
    /// [`AuthorizedFilter`] required for HMAC ticket minting.
    pub fn authorize_filter(
        &self,
        principal: &str,
        role: &str,
        action: AuthzAction,
        dataset: &str,
        filter_json: &str,
    ) -> Result<AuthorizedFilter, AuthzError> {
        match self.authorize_principal(principal, role, action, dataset, AuditMode::Record) {
            AuthzDecision::Deny => Err(AuthzError::Denied {
                action,
                dataset: dataset.to_owned(),
            }),
            AuthzDecision::AllowUnrestricted => Ok(AuthorizedFilter(filter_json.to_owned())),
            AuthzDecision::AllowWithRls(rls_preds) => Ok(AuthorizedFilter(
                merge_rls_into_filter_json(filter_json, &rls_preds),
            )),
        }
    }
}

fn build_principal_entities(
    principal: &Subject,
    role: &CedarRole,
) -> Result<(EntityUid, [Entity; 2])> {
    let role_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("Role")?,
        EntityId::from_str(role.as_str())?,
    );
    let user_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("User")?,
        EntityId::from_str(principal.as_str())?,
    );
    let role_entity = Entity::new(role_uid.clone(), HashMap::new(), HashSet::new())?;
    let user_entity = Entity::new(user_uid.clone(), HashMap::new(), HashSet::from([role_uid]))?;
    Ok((user_uid, [role_entity, user_entity]))
}

fn build_partial_request(
    principal: &Subject,
    role: &CedarRole,
    action: AuthzAction,
    dataset: &str,
) -> Result<(Request, Entities)> {
    let (user_uid, [role_entity, user_entity]) = build_principal_entities(principal, role)?;
    let action_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("Action")?,
        EntityId::from_str(action.cedar_id())?,
    );
    let row_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("Row")?,
        EntityId::from_str("row")?,
    );
    let row_attrs: HashMap<String, RestrictedExpression> = std::iter::once((
        "dataset".to_owned(),
        RestrictedExpression::new_string(dataset.to_owned()),
    ))
    .chain(
        UNKNOWN_ROW_ATTRS
            .iter()
            .map(|&attr| (attr.to_owned(), RestrictedExpression::new_unknown(attr))),
    )
    .collect();
    let row_entity = Entity::new(row_uid.clone(), row_attrs, HashSet::new())?;

    let entities = Entities::from_entities([role_entity, user_entity, row_entity], None)?;
    let request = Request::new(user_uid, action_uid, row_uid, CedarContext::empty(), None)?;
    Ok((request, entities))
}

fn build_column_request(
    principal: &Subject,
    role: &CedarRole,
    dataset: &str,
    column: &str,
) -> Result<(Request, Entities)> {
    let (user_uid, [role_entity, user_entity]) = build_principal_entities(principal, role)?;
    let action_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("Action")?,
        EntityId::from_str("ViewColumn")?,
    );
    let col_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("Column")?,
        EntityId::from_str(&format!("{dataset}:{column}"))?,
    );
    let col_attrs = HashMap::from([
        (
            "dataset".to_owned(),
            RestrictedExpression::new_string(dataset.to_owned()),
        ),
        (
            "column".to_owned(),
            RestrictedExpression::new_string(column.to_owned()),
        ),
    ]);
    let col_entity = Entity::new(col_uid.clone(), col_attrs, HashSet::new())?;

    let entities = Entities::from_entities([role_entity, user_entity, col_entity], None)?;
    let request = Request::new(user_uid, action_uid, col_uid, CedarContext::empty(), None)?;
    Ok((request, entities))
}

fn build_partial_column_request(
    principal: &Subject,
    role: &CedarRole,
    dataset: &str,
) -> Result<(Request, Entities)> {
    let (user_uid, [role_entity, user_entity]) = build_principal_entities(principal, role)?;
    let action_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("Action")?,
        EntityId::from_str("ViewColumn")?,
    );
    let col_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("Column")?,
        EntityId::from_str(&format!("{dataset}:*"))?,
    );
    let col_attrs = HashMap::from([
        (
            "dataset".to_owned(),
            RestrictedExpression::new_string(dataset.to_owned()),
        ),
        (
            "column".to_owned(),
            RestrictedExpression::new_unknown("column"),
        ),
    ]);
    let col_entity = Entity::new(col_uid.clone(), col_attrs, HashSet::new())?;

    let entities = Entities::from_entities([role_entity, user_entity, col_entity], None)?;
    let request = Request::new(user_uid, action_uid, col_uid, CedarContext::empty(), None)?;
    Ok((request, entities))
}

/// Compiles a Cedar residual policy JSON AST into flat conjunction `RlsPredicate`s.
/// Returns `None` if any expression cannot be safely represented (enforcing fail-closed).
fn compile_residual_policy_json(policy_json: &Value) -> Option<Vec<RlsPredicate>> {
    let conditions = policy_json.get("conditions")?.as_array()?;
    let mut out = Vec::new();
    for cond in conditions {
        if cond.get("kind").and_then(Value::as_str) != Some("when") {
            return None;
        }
        extract_expr_predicates(cond.get("body")?, &mut out)?;
    }
    Some(out)
}

fn extract_expr_predicates(expr: &Value, out: &mut Vec<RlsPredicate>) -> Option<()> {
    let obj = expr.as_object()?;

    if let Some(v) = obj.get("Value") {
        return (v.as_bool() == Some(true)).then_some(());
    }

    if let Some(and_node) = obj.get("&&").and_then(Value::as_object) {
        extract_expr_predicates(and_node.get("left")?, out)?;
        extract_expr_predicates(and_node.get("right")?, out)?;
        return Some(());
    }

    for cedar_op in ["==", "!=", "<", "<=", ">", ">="] {
        let Some(ir_op) = PredicateOp::from_cedar(cedar_op) else {
            continue;
        };
        if let Some(bin) = obj.get(cedar_op).and_then(Value::as_object) {
            let left = bin.get("left")?;
            let right = bin.get("right")?;
            if let (Some(col), Some(val)) = (extract_unknown_name(left), extract_scalar_str(right))
            {
                out.push(RlsPredicate {
                    col,
                    op: ir_op,
                    val,
                });
                return Some(());
            }
            if let (Some(val), Some(col)) = (extract_scalar_str(left), extract_unknown_name(right))
            {
                out.push(RlsPredicate {
                    col,
                    op: ir_op.flip(),
                    val,
                });
                return Some(());
            }
            return None;
        }
    }

    if let Some(contains) = obj.get("contains").and_then(Value::as_object) {
        let left = contains.get("left")?;
        let right = contains.get("right")?;
        let col = extract_unknown_name(right)?;
        let vals = extract_string_set(left)?;
        if vals.is_empty() {
            return None;
        }
        out.push(RlsPredicate {
            col,
            op: PredicateOp::In,
            val: vals.join(","),
        });
        return Some(());
    }

    None
}

fn extract_unknown_name(node: &Value) -> Option<String> {
    let obj = node.as_object()?;
    if let Some(u) = obj.get("unknown").or_else(|| obj.get("Unknown")) {
        if let Some(arr) = u.as_array()
            && let Some(first) = arr.first()
            && let Some(name) = extract_scalar_str(first)
        {
            return Some(name);
        }
        if let Some(name) = u.get("name").and_then(Value::as_str) {
            return Some(name.to_owned());
        }
        if let Some(name) = u.as_str() {
            return Some(name.to_owned());
        }
    }
    if let Some(ga) = obj.get(".") {
        return ga.get("attr").and_then(Value::as_str).map(str::to_owned);
    }
    None
}

fn extract_scalar_str(node: &Value) -> Option<String> {
    match node.as_object()?.get("Value")? {
        Value::String(s) => Some(s.clone()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn extract_string_set(node: &Value) -> Option<Vec<String>> {
    let arr = node.as_object()?.get("Set")?.as_array()?;
    let mut out: Vec<String> = arr.iter().map(extract_scalar_str).collect::<Option<_>>()?;
    out.sort();
    Some(out)
}

fn predicate_val_matches(op: PredicateOp, existing_val: &str, rls_val: &str) -> bool {
    if existing_val == rls_val {
        return true;
    }
    if op == PredicateOp::In {
        let mut a: Vec<&str> = existing_val
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        let mut b: Vec<&str> = rls_val
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        a.sort_unstable();
        b.sort_unstable();
        return a == b;
    }
    false
}

fn merge_rls_into_filter_json(filter_json: &str, rls_preds: &[RlsPredicate]) -> String {
    let mut root: Value = if filter_json.trim().is_empty() {
        serde_json::json!({ "predicates": [], "defaultSort": [], "gridQuery": {} })
    } else {
        serde_json::from_str(filter_json).unwrap_or_else(|_| {
            serde_json::json!({ "predicates": [], "defaultSort": [], "gridQuery": {} })
        })
    };

    let Some(obj) = root.as_object_mut() else {
        return filter_json.to_owned();
    };
    let preds_val = obj
        .entry("predicates".to_owned())
        .or_insert_with(|| Value::Array(Vec::new()));
    let Some(arr) = preds_val.as_array_mut() else {
        return filter_json.to_owned();
    };

    let mut to_prepend: Vec<Value> = rls_preds
        .iter()
        .filter(|p| {
            !arr.iter().any(|existing| {
                existing.get("col").and_then(Value::as_str) == Some(p.col.as_str())
                    && existing.get("op").and_then(Value::as_str) == Some(p.op.as_wire_str())
                    && existing
                        .get("val")
                        .and_then(Value::as_str)
                        .is_some_and(|v| predicate_val_matches(p.op, v, &p.val))
            })
        })
        .map(|p| {
            serde_json::json!({
                "col": p.col,
                "op": p.op,
                "val": p.val,
            })
        })
        .collect();

    if !to_prepend.is_empty() {
        to_prepend.append(arr);
        *arr = to_prepend;
    }

    serde_json::to_string(&root).unwrap_or_else(|_| filter_json.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cedar_partial_eval_enforces_rbac_and_compiles_rls_predicates() {
        let authz = CedarAuthorizer::load(None).expect("load embedded cedar policies");
        assert!(authz.policy_count() >= 7);

        assert_eq!(
            authz.authorize_dataset("admin", AuthzAction::Query, "trades-10m.csv"),
            AuthzDecision::AllowUnrestricted
        );
        assert_eq!(
            authz.authorize_dataset("admin", AuthzAction::Export, "trades-10m.csv"),
            AuthzDecision::AllowUnrestricted
        );
        assert_eq!(
            authz.authorize_dataset("admin", AuthzAction::LiveTape, "trades-10m.csv"),
            AuthzDecision::AllowUnrestricted
        );

        assert_eq!(
            authz.authorize_dataset("emea_desk", AuthzAction::Query, "equity-000.csv"),
            AuthzDecision::AllowWithRls(vec![RlsPredicate {
                col: "voting_rights".into(),
                op: PredicateOp::Eq,
                val: "true".into(),
            }])
        );
        assert_eq!(
            authz.authorize_dataset("emea_desk", AuthzAction::Query, "account-000.csv"),
            AuthzDecision::AllowWithRls(vec![RlsPredicate {
                col: "currency_code".into(),
                op: PredicateOp::In,
                val: "EUR,GBP".into(),
            }])
        );
        assert_eq!(
            authz.authorize_dataset("emea_desk", AuthzAction::Export, "trades-10m.csv"),
            AuthzDecision::AllowWithRls(vec![RlsPredicate {
                col: "venue".into(),
                op: PredicateOp::In,
                val: "BATS,NYSE".into(),
            }])
        );
        assert_eq!(
            authz.authorize_dataset("emea_desk", AuthzAction::LiveTape, "trades-10m.csv"),
            AuthzDecision::Deny
        );

        assert_eq!(
            authz.authorize_dataset("iex_trader", AuthzAction::Query, "equity-000.csv"),
            AuthzDecision::AllowUnrestricted
        );
        assert_eq!(
            authz.authorize_dataset("iex_trader", AuthzAction::Export, "account-000.csv"),
            AuthzDecision::AllowWithRls(vec![RlsPredicate {
                col: "currency_code".into(),
                op: PredicateOp::Eq,
                val: "USD".into(),
            }])
        );
        assert_eq!(
            authz.authorize_dataset("iex_trader", AuthzAction::LiveTape, "trades-10m.csv"),
            AuthzDecision::AllowWithRls(vec![RlsPredicate {
                col: "venue".into(),
                op: PredicateOp::Eq,
                val: "IEX".into(),
            }])
        );
        assert_eq!(
            authz.authorize_dataset("iex_trader", AuthzAction::Export, "trades-10m.csv"),
            AuthzDecision::Deny
        );
        assert_eq!(
            authz.authorize_dataset("superhacker", AuthzAction::Query, "equity-000.csv"),
            AuthzDecision::Deny
        );
    }

    #[test]
    fn cedar_enforces_and_deduplicates_rls_in_filter_json() {
        let authz = CedarAuthorizer::load(None).unwrap();
        let merged = authz
            .authorize_filter("iex_trader", "iex_trader", AuthzAction::Query, "trades-10m.csv", "")
            .expect("allowed with RLS");
        let parsed: Value = serde_json::from_str(merged.as_str()).unwrap();
        let preds = parsed["predicates"].as_array().unwrap();
        assert_eq!(preds.len(), 1);
        assert_eq!(preds[0]["col"], "venue");
        assert_eq!(preds[0]["op"], "eq");
        assert_eq!(preds[0]["val"], "IEX");

        let merged2 = authz
            .authorize_filter(
                "iex_trader",
                "iex_trader",
                AuthzAction::Query,
                "trades-10m.csv",
                merged.as_str(),
            )
            .unwrap();
        let parsed2: Value = serde_json::from_str(merged2.as_str()).unwrap();
        assert_eq!(parsed2["predicates"].as_array().unwrap().len(), 1);

        let roc_filter = r#"{"predicates":[{"col":"venue","op":"in","val":"NYSE,BATS"}],"defaultSort":[],"gridQuery":{}}"#;
        let emea_merged = authz
            .authorize_filter(
                "emea_desk",
                "emea_desk",
                AuthzAction::Query,
                "trades-10m.csv",
                roc_filter,
            )
            .unwrap();
        let emea_parsed: Value = serde_json::from_str(emea_merged.as_str()).unwrap();
        assert_eq!(emea_parsed["predicates"].as_array().unwrap().len(), 1);

        assert!(matches!(
            authz.authorize_filter(
                "iex_trader",
                "iex_trader",
                AuthzAction::Export,
                "trades-10m.csv",
                ""
            ),
            Err(AuthzError::Denied { .. })
        ));
    }

    #[test]
    fn cedar_capabilities_and_hot_reload_work_safely() {
        let tmp = std::env::temp_dir().join(format!(
            "roc_cedar_hot_reload_{}.cedar",
            std::process::id()
        ));
        let initial = r#"
permit(principal in Role::"admin", action in [Action::"Query", Action::"Export", Action::"LiveTape"], resource);
permit(principal in Role::"iex_trader", action in [Action::"Query", Action::"LiveTape"], resource is Row) when {
    resource.dataset == "trades-10m.csv" && resource.venue == "IEX"
};
"#;
        std::fs::write(&tmp, initial).unwrap();

        let authz = CedarAuthorizer::load(Some(tmp.to_str().unwrap())).unwrap();
        assert_eq!(authz.reload_count(), 0);
        let caps0 = authz.capabilities_for("iex_trader", "trades-10m.csv");
        assert!(caps0.can_query);
        assert!(!caps0.can_export);
        assert!(caps0.can_live_tape);

        let updated = r#"
permit(principal in Role::"admin", action in [Action::"Query", Action::"Export", Action::"LiveTape"], resource);
permit(principal in Role::"iex_trader", action in [Action::"Query", Action::"Export", Action::"LiveTape"], resource is Row) when {
    resource.dataset == "trades-10m.csv" && resource.venue == "IEX"
};
"#;
        std::fs::write(&tmp, updated).unwrap();
        let caps1 = authz.capabilities_for("iex_trader", "trades-10m.csv");
        assert!(caps1.can_export);
        assert_eq!(authz.reload_count(), 1);

        std::fs::write(&tmp, "permit( BROKEN SYNTAX !!!").unwrap();
        let caps2 = authz.capabilities_for("iex_trader", "trades-10m.csv");
        assert!(caps2.can_export);
        assert_eq!(authz.reload_count(), 1);

        let _ = std::fs::remove_file(&tmp);
    }

    #[test]
    fn cedar_cls_strips_sensitive_columns_by_role_and_dataset() {
        let authz = CedarAuthorizer::load(None).expect("load embedded cedar policies");
        let acct_cols = [
            "account_id",
            "currency_code",
            "external_account_number",
        ];
        assert!(
            authz
                .denied_columns("admin", "admin", "account-000.csv", &acct_cols)
                .is_empty()
        );
        assert_eq!(
            authz.denied_columns("alice", "emea_desk", "account-000.csv", &acct_cols),
            vec!["external_account_number".to_owned()]
        );

        let venue_cols = [
            "trade_id",
            "symbol",
            "venue",
            "price",
            "fee_bps",
            "lit_market",
        ];
        assert!(
            authz
                .denied_columns("admin", "admin", "trades-10m.csv", &venue_cols)
                .is_empty()
        );
        assert_eq!(
            authz.denied_columns("bob", "iex_trader", "trades-10m.csv", &venue_cols),
            vec!["fee_bps".to_owned(), "lit_market".to_owned()]
        );
        assert_eq!(
            authz.cls_badge_for("bob", "iex_trader", "trades-10m.csv", &venue_cols),
            "CLS: fee_bps, lit_market hidden"
        );
    }

    #[test]
    fn cedar_sql_table_scopes_enforce_rls_and_cls_per_role() {
        let authz = CedarAuthorizer::load(None).expect("load embedded cedar policies");

        let admin_scopes = authz.sql_table_scopes("admin", "admin");
        for alias in ["equities", "accounts", "trades", "venues"] {
            let s = admin_scopes.get(alias).expect("scope present");
            assert_eq!(
                s.access,
                TableAccess::Allowed {
                    predicates: vec![],
                    denied_columns: vec![],
                }
            );
        }

        let emea_caps = authz.capabilities_for("emea_desk", "__sql__");
        assert!(emea_caps.can_sql_query);
        assert!(emea_caps.can_export);
        let emea_scopes = authz.sql_table_scopes("alice", "emea_desk");
        match &emea_scopes.get("accounts").unwrap().access {
            TableAccess::Allowed {
                predicates,
                denied_columns,
            } => {
                assert_eq!(predicates.len(), 1);
                assert_eq!(predicates[0].col, "currency_code");
                assert_eq!(denied_columns, &vec!["external_account_number".to_owned()]);
            }
            TableAccess::Denied => panic!("expected accounts allowed"),
        }
        match &emea_scopes.get("trades").unwrap().access {
            TableAccess::Allowed { predicates, .. } => {
                assert_eq!(predicates[0].col, "venue");
            }
            TableAccess::Denied => panic!("expected trades allowed"),
        }
        assert!(emea_scopes.get("venues").unwrap().is_allowed());

        let iex_caps = authz.capabilities_for("iex_trader", "__sql__");
        assert!(!iex_caps.can_sql_query);
        let iex_scopes = authz.sql_table_scopes("bob", "iex_trader");
        for alias in ["trades", "venues"] {
            match &iex_scopes.get(alias).unwrap().access {
                TableAccess::Allowed { denied_columns, .. } => {
                    assert_eq!(
                        denied_columns,
                        &vec!["fee_bps".to_owned(), "lit_market".to_owned()]
                    );
                }
                TableAccess::Denied => panic!("expected {alias} allowed"),
            }
        }
    }

    #[test]
    fn from_policy_str_validates_valid_and_rejects_invalid_cedar() {
        let valid = r#"
            permit (
                principal in Role::"admin",
                action in [Action::"Query", Action::"Export"],
                resource
            );
        "#;
        let parsed = CedarAuthorizer::from_policy_str(valid).expect("valid candidate cedar");
        assert_eq!(parsed.policy_count(), 1);
        assert!(
            parsed
                .authorize_dataset("admin", AuthzAction::Query, "equity-000.csv")
                .is_allowed()
        );
        assert_eq!(
            parsed.authorize_dataset("emea_desk", AuthzAction::Query, "equity-000.csv"),
            AuthzDecision::Deny
        );

        let invalid = r#"permit ( principal in Role::"admin", BROKEN"#;
        assert!(CedarAuthorizer::from_policy_str(invalid).is_err());

        // Static Cedar schema validation catches action typos, unknown attributes, and type mismatches.
        let bad_action = r#"
            permit (principal in Role::"admin", action == Action::"Qury", resource is Row);
        "#;
        assert!(
            CedarAuthorizer::from_policy_str(bad_action).is_err(),
            "unknown action Action::Qury must fail Cedar schema validation"
        );

        let bad_attr = r#"
            permit (principal in Role::"iex_trader", action == Action::"Query", resource is Row)
            when { resource.venu == "IEX" };
        "#;
        assert!(
            CedarAuthorizer::from_policy_str(bad_attr).is_err(),
            "typo attribute resource.venu must fail Cedar schema validation"
        );

        let bad_type = r#"
            permit (principal in Role::"emea_desk", action == Action::"Query", resource is Row)
            when { resource.voting_rights == "yes" };
        "#;
        assert!(
            CedarAuthorizer::from_policy_str(bad_type).is_err(),
            "Bool vs String mismatch on resource.voting_rights must fail Cedar schema validation"
        );
    }

    #[test]
    fn apply_policy_str_validates_atomically_writes_and_rejects_readonly() {
        let embedded = CedarAuthorizer::load(None).unwrap();
        assert!(!embedded.is_file_backed());
        assert!(matches!(
            embedded.apply_policy_str(EMBEDDED_POLICIES),
            Err(PolicyApplyError::ReadOnlySource)
        ));

        let tmp = std::env::temp_dir().join(format!(
            "roc_cedar_apply_{}_{}.cedar",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::write(&tmp, EMBEDDED_POLICIES).unwrap();
        let authz = CedarAuthorizer::load(Some(tmp.to_str().unwrap())).unwrap();
        assert!(authz.is_file_backed());
        let orig_count = authz.policy_count();

        // Schema-invalid update must fail without modifying disk or active policy set.
        let bad = r#"permit (principal in Role::"admin", action == Action::"Query", resource is Row) when { resource.venu == "IEX" };"#;
        assert!(matches!(
            authz.apply_policy_str(bad),
            Err(PolicyApplyError::InvalidPolicy(_))
        ));
        assert_eq!(authz.policy_count(), orig_count);
        assert_eq!(std::fs::read_to_string(&tmp).unwrap(), EMBEDDED_POLICIES);

        // Valid update must atomically persist and hot-swap immediately.
        let minimal = r#"permit (principal in Role::"admin", action == Action::"Query", resource is Row);"#;
        let (count, reload) = authz.apply_policy_str(minimal).unwrap();
        assert_eq!(count, 1);
        assert_eq!(reload, 1);
        assert_eq!(std::fs::read_to_string(&tmp).unwrap(), minimal);
        assert_eq!(authz.policy_count(), 1);

        let _ = std::fs::remove_file(&tmp);
    }
}
