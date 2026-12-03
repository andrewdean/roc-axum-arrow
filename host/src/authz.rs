//! Authoritative AWS Cedar (`cedar-policy` 4.15) Policy Decision Point (PDP)
//! for both RBAC (Action + Dataset) and 10M-row Row-Level Security (RLS).
//!
//! Uses Cedar's **partial evaluation** (`Authorizer::is_authorized_partial`) with
//! unknown row-level attributes (`RestrictedExpression::new_unknown`) to compile
//! residual `.cedar` policies **once per ticket/query** into Arrow/DataFusion
//! predicates pushed straight down into Parquet row-group pruning and vectorized scans.

use crate::audit::{AuditLogger, AuditPredicate, AuditStats};
use anyhow::{Context, Result};
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use cedar_policy::{
    Authorizer, Context as CedarContext, Decision, Effect, Entities, Entity, EntityId,
    EntityTypeName, EntityUid, PolicySet, Request, RestrictedExpression,
};
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, RwLock},
    time::{Instant, SystemTime},
};

const EMBEDDED_POLICIES: &str = include_str!("../../policies/authz.cedar");

/// Row-level attributes treated as Cedar `Unknown`s during partial evaluation so
/// residual policies compile cleanly to Arrow / DataFusion filter predicates.
const UNKNOWN_ROW_ATTRS: &[&str] = &[
    "voting_rights",
    "currency_code",
    "venue",
    "share_class",
    "account_type",
    "symbol",
    "side",
    "region",
    "mic_code",
];

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum AuthzAction {
    Query,
    Export,
    LiveTape,
    SqlQuery,
    ViewAudit,
}

impl AuthzAction {
    fn cedar_id(self) -> &'static str {
        match self {
            AuthzAction::Query => "Query",
            AuthzAction::Export => "Export",
            AuthzAction::LiveTape => "LiveTape",
            AuthzAction::SqlQuery => "SqlQuery",
            AuthzAction::ViewAudit => "ViewAudit",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct RlsPredicate {
    pub col: String,
    pub op: String,
    pub val: String,
}

/// Logical tables exposed inside the Read-Only DataFusion SQL Workbench, mapped to their
/// underlying catalog dataset identifiers so Cedar RLS (`Action::"Query"`) and CLS
/// (`Action::"ViewColumn"`) policies govern ad-hoc SQL identically to structured tabs.
pub const SQL_LOGICAL_TABLES: &[(&str, &str)] = &[
    ("equities", "equity-000.csv"),
    ("accounts", "account-000.csv"),
    ("trades", "trades-10m.csv"),
    ("venues", "venues-000.csv"),
];

/// Compiled per-table Cedar RLS + CLS scope passed to DataFusion (both embedded and remote
/// Arrow Flight `flight-server`) so every SQL Workbench table is registered as an
/// un-bypassable scoped view for the authenticated principal/role.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SqlTableScope {
    #[serde(default)]
    pub source: String,
    pub allowed: bool,
    #[serde(default)]
    pub predicates: Vec<RlsPredicate>,
    #[serde(default)]
    pub denied_columns: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuthzDecision {
    AllowUnrestricted,
    AllowWithRls(Vec<RlsPredicate>),
    Deny,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct ActionCapabilities {
    pub can_query: bool,
    pub can_export: bool,
    pub can_live_tape: bool,
    pub can_sql_query: bool,
}

struct LoadedPolicies {
    policy_set: Arc<PolicySet>,
    policy_count: usize,
    source_label: String,
    file_path: Option<PathBuf>,
    last_stat: Option<(SystemTime, u64)>,
    last_src: String,
    reload_count: u64,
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
    /// Loads Cedar policies from `CEDAR_POLICY_FILE`, or `policies/authz.cedar` if present,
    /// falling back to the embedded `policies/authz.cedar` compiled into the binary.
    #[allow(dead_code)]
    pub fn load(override_path: Option<&str>) -> Result<Self> {
        Self::load_with_audit(override_path, AuditLogger::disabled())
    }

    pub fn load_with_audit(override_path: Option<&str>, audit: AuditLogger) -> Result<Self> {
        let (src, label, file_path) = if let Some(p) = override_path.filter(|s| !s.trim().is_empty())
        {
            let pb = PathBuf::from(p);
            let text = std::fs::read_to_string(&pb)
                .with_context(|| format!("failed to read CEDAR_POLICY_FILE={p}"))?;
            (text, p.to_owned(), Some(pb))
        } else if let Ok(text) = std::fs::read_to_string("policies/authz.cedar") {
            (
                text,
                "policies/authz.cedar".to_owned(),
                Some(PathBuf::from("policies/authz.cedar")),
            )
        } else {
            (
                EMBEDDED_POLICIES.to_owned(),
                "embedded:policies/authz.cedar".to_owned(),
                None,
            )
        };

        let policy_set = PolicySet::from_str(&src)
            .with_context(|| format!("failed to parse Cedar policy set ({label})"))?;
        let policy_count = policy_set.policies().count();
        let last_stat = file_path.as_deref().and_then(file_stat_sig);

        Ok(Self {
            inner: Arc::new(RwLock::new(LoadedPolicies {
                policy_set: Arc::new(policy_set),
                policy_count,
                source_label: label,
                file_path,
                last_stat,
                last_src: src,
                reload_count: 0,
            })),
            audit,
        })
    }

    /// Compiles a candidate `.cedar` policy string in-memory without touching disk or audit logs
    /// (used by Admin-only `POST /api/cedar/validate` dry-run linter).
    pub fn from_policy_str(src: &str) -> Result<Self> {
        let policy_set =
            PolicySet::from_str(src).context("failed to parse candidate Cedar policy set")?;
        let policy_count = policy_set.policies().count();
        Ok(Self {
            inner: Arc::new(RwLock::new(LoadedPolicies {
                policy_set: Arc::new(policy_set),
                policy_count,
                source_label: "candidate:inline".to_owned(),
                file_path: None,
                last_stat: None,
                last_src: src.to_owned(),
                reload_count: 0,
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

    pub fn audit_record_batch(&self) -> Result<(Arc<Schema>, RecordBatch)> {
        self.audit.to_record_batch()
    }

    pub fn can_view_audit(&self, principal: &str, role: &str) -> bool {
        !matches!(
            self.authorize_principal(principal, role, AuthzAction::ViewAudit, "__audit__", false),
            AuthzDecision::Deny
        )
    }

    pub fn policy_count(&self) -> usize {
        self.inner.read().map(|g| g.policy_count).unwrap_or(0)
    }

    pub fn source_label(&self) -> String {
        self.inner
            .read()
            .map(|g| g.source_label.clone())
            .unwrap_or_default()
    }

    pub fn reload_count(&self) -> u64 {
        self.inner.read().map(|g| g.reload_count).unwrap_or(0)
    }

    pub fn policy_source_text(&self) -> String {
        self.inner
            .read()
            .map(|g| g.last_src.clone())
            .unwrap_or_default()
    }

    /// Checks whether the backing `.cedar` policy file changed on disk and atomically
    /// hot-reloads it. On syntax/IO errors, logs a warning and retains the last valid
    /// policy set so authorization stays fail-safe and uninterrupted.
    pub fn reload_if_changed(&self) -> bool {
        let (path, prev_stat) = {
            let Ok(g) = self.inner.read() else {
                return false;
            };
            let Some(p) = g.file_path.clone() else {
                return false;
            };
            (p, g.last_stat)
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
        g.last_stat = Some(curr_stat);
        if src == g.last_src {
            return false;
        }

        match PolicySet::from_str(&src) {
            Ok(next_set) => {
                let count = next_set.policies().count();
                g.policy_set = Arc::new(next_set);
                g.policy_count = count;
                g.last_src = src;
                g.reload_count += 1;
                println!(
                    "[cedar] hot-reloaded {count} policies from {} (reload #{})",
                    g.source_label, g.reload_count
                );
                true
            }
            Err(err) => {
                eprintln!(
                    "[cedar] hot-reload failed for {} ({err}); keeping previous valid policy set",
                    g.source_label
                );
                false
            }
        }
    }

    /// Normalizes role aliases (`""`/`"admin"`, `"emea"`/`"emea_desk"`, `"iex"`/`"iex_trader"`).
    /// Unknown role names are preserved as-is so Cedar fails closed (`Deny`).
    pub fn normalize_role(raw: &str) -> String {
        match raw.trim().to_ascii_lowercase().as_str() {
            "" | "admin" => "admin".to_owned(),
            "emea" | "emea_desk" => "emea_desk".to_owned(),
            "iex" | "iex_trader" => "iex_trader".to_owned(),
            other => other.to_owned(),
        }
    }

    /// Evaluates Cedar policies for `(role, action, dataset)` using partial evaluation.
    #[allow(dead_code)]
    pub fn authorize_dataset(
        &self,
        role: &str,
        action: AuthzAction,
        dataset: &str,
    ) -> AuthzDecision {
        self.authorize_principal(role, role, action, dataset, false)
    }

    /// Evaluates Cedar policies for `(User::<principal> in Role::<role>, action, dataset)`
    /// using partial evaluation, optionally emitting a structured JSONL audit log entry.
    pub fn authorize_principal(
        &self,
        principal: &str,
        role: &str,
        action: AuthzAction,
        dataset: &str,
        record_audit: bool,
    ) -> AuthzDecision {
        let t0 = Instant::now();
        let _ = self.reload_if_changed();
        let norm_role = Self::normalize_role(role);
        let eff_principal = if principal.trim().is_empty() {
            norm_role.as_str()
        } else {
            principal.trim()
        };

        let decision = self.eval_partial(eff_principal, &norm_role, action, dataset);

        if record_audit {
            let latency_us = t0.elapsed().as_micros().min(u64::MAX as u128) as u64;
            match &decision {
                AuthzDecision::AllowUnrestricted => {
                    self.audit.record(
                        eff_principal,
                        &norm_role,
                        action.cedar_id(),
                        dataset,
                        "allow",
                        &[],
                        latency_us,
                    );
                }
                AuthzDecision::AllowWithRls(preds) => {
                    let audit_preds: Vec<AuditPredicate<'_>> = preds
                        .iter()
                        .map(|p| AuditPredicate {
                            col: &p.col,
                            op: &p.op,
                            val: &p.val,
                        })
                        .collect();
                    self.audit.record(
                        eff_principal,
                        &norm_role,
                        action.cedar_id(),
                        dataset,
                        "allow_rls",
                        &audit_preds,
                        latency_us,
                    );
                }
                AuthzDecision::Deny => {
                    self.audit.record(
                        eff_principal,
                        &norm_role,
                        action.cedar_id(),
                        dataset,
                        "deny",
                        &[],
                        latency_us,
                    );
                }
            }
        }

        decision
    }

    fn eval_partial(
        &self,
        principal: &str,
        norm_role: &str,
        action: AuthzAction,
        dataset: &str,
    ) -> AuthzDecision {
        let policy_set = match self.inner.read() {
            Ok(g) => g.policy_set.clone(),
            Err(_) => return AuthzDecision::Deny,
        };

        let Ok((request, entities)) = build_partial_request(principal, norm_role, action, dataset)
        else {
            return AuthzDecision::Deny;
        };

        let authorizer = Authorizer::new();
        let partial = authorizer.is_authorized_partial(&request, &policy_set, &entities);

        match partial.decision() {
            Some(Decision::Allow) => AuthzDecision::AllowUnrestricted,
            Some(Decision::Deny) => AuthzDecision::Deny,
            None => {
                // Fail closed if any residual `forbid` policy remains un-eliminated.
                let mut permit_preds: Vec<Vec<RlsPredicate>> = Vec::new();
                for residual in partial.nontrivial_residuals() {
                    if residual.effect() == Effect::Forbid {
                        return AuthzDecision::Deny;
                    }
                    let Ok(json) = residual.to_json() else {
                        return AuthzDecision::Deny;
                    };
                    match compile_residual_policy_json(&json) {
                        Some(preds) if !preds.is_empty() => permit_preds.push(preds),
                        _ => return AuthzDecision::Deny,
                    }
                }

                // Single residual permit policy (conjunction of predicates) -> direct pushdown.
                // Multiple residual permit policies for the same dataset would require OR across
                // policies; our policy set partitions by dataset so each dataset yields <= 1.
                if permit_preds.len() == 1 {
                    AuthzDecision::AllowWithRls(permit_preds.remove(0))
                } else {
                    AuthzDecision::Deny
                }
            }
        }
    }

    /// Computes live action-level UI capabilities (`Query`, `Export`, `LiveTape`) for
    /// `(role, dataset)` directly from the active Cedar policy set (without polluting audit logs).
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
        ActionCapabilities {
            can_query: !matches!(
                self.authorize_principal(principal, role, AuthzAction::Query, dataset, false),
                AuthzDecision::Deny
            ),
            can_export: !matches!(
                self.authorize_principal(principal, role, AuthzAction::Export, dataset, false),
                AuthzDecision::Deny
            ),
            can_live_tape: !matches!(
                self.authorize_principal(principal, role, AuthzAction::LiveTape, dataset, false),
                AuthzDecision::Deny
            ),
            can_sql_query: !matches!(
                self.authorize_principal(principal, role, AuthzAction::SqlQuery, "__sql__", false),
                AuthzDecision::Deny
            ),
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
        let policy_set = match self.inner.read() {
            Ok(g) => g.policy_set.clone(),
            Err(_) => return false,
        };
        let norm_role = Self::normalize_role(role);
        let eff_principal = if principal.trim().is_empty() {
            norm_role.as_str()
        } else {
            principal.trim()
        };
        let Ok((request, entities)) =
            build_column_request(eff_principal, &norm_role, dataset, column)
        else {
            return false;
        };
        let authorizer = Authorizer::new();
        authorizer.is_authorized(&request, &policy_set, &entities).decision() == Decision::Allow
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
    /// to extract the exact set of forbidden column names for `(principal, role, dataset)` without
    /// requiring local table schemas. Returns `None` (fail-closed) if all columns are denied or an
    /// unrepresentable `forbid` residual remains.
    pub fn denied_columns_partial(
        &self,
        principal: &str,
        role: &str,
        dataset: &str,
    ) -> Option<Vec<String>> {
        let _ = self.reload_if_changed();
        let policy_set = self.inner.read().ok()?.policy_set.clone();
        let norm_role = Self::normalize_role(role);
        let eff_principal = if principal.trim().is_empty() {
            norm_role.as_str()
        } else {
            principal.trim()
        };
        let (request, entities) =
            build_partial_column_request(eff_principal, &norm_role, dataset).ok()?;
        let authorizer = Authorizer::new();
        let partial = authorizer.is_authorized_partial(&request, &policy_set, &entities);

        match partial.decision() {
            Some(Decision::Allow) => Some(Vec::new()),
            Some(Decision::Deny) => None,
            None => {
                let mut denied: Vec<String> = Vec::new();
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
                        match pred.op.as_str() {
                            "eq" => {
                                if !denied.contains(&pred.val) {
                                    denied.push(pred.val);
                                }
                            }
                            "in" => {
                                for item in pred.val.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                                    if !denied.iter().any(|d| d == item) {
                                        denied.push(item.to_owned());
                                    }
                                }
                            }
                            _ => return None,
                        }
                    }
                }
                denied.sort();
                Some(denied)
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
        let mut scopes = HashMap::with_capacity(tables.len());
        for (alias, source) in tables {
            let decision =
                self.authorize_principal(principal, role, AuthzAction::Query, source, false);
            let scope = match decision {
                AuthzDecision::Deny => SqlTableScope {
                    source: source.clone(),
                    ..SqlTableScope::default()
                },
                AuthzDecision::AllowUnrestricted => match self.denied_columns_partial(principal, role, source) {
                    Some(denied_columns) => SqlTableScope {
                        source: source.clone(),
                        allowed: true,
                        predicates: Vec::new(),
                        denied_columns,
                    },
                    None => SqlTableScope {
                        source: source.clone(),
                        ..SqlTableScope::default()
                    },
                },
                AuthzDecision::AllowWithRls(predicates) => {
                    match self.denied_columns_partial(principal, role, source) {
                        Some(denied_columns) => SqlTableScope {
                            source: source.clone(),
                            allowed: true,
                            predicates,
                            denied_columns,
                        },
                        None => SqlTableScope {
                            source: source.clone(),
                            ..SqlTableScope::default()
                        },
                    }
                }
            };
            scopes.insert(alias.clone(), scope);
        }
        scopes
    }

    /// Projects an Arrow `Schema` against Cedar Column-Level Security (`Action::"ViewColumn"`).
    /// Returns `(projected_schema, Some(keep_indices))` when at least one column is denied, or
    /// `(schema.clone(), None)` when all columns are visible (zero overhead).
    pub fn project_schema_cls(
        &self,
        schema: &Arc<Schema>,
        principal: &str,
        role: &str,
        dataset: &str,
    ) -> (Arc<Schema>, Option<Vec<usize>>) {
        let mut keep = Vec::with_capacity(schema.fields().len());
        let mut any_denied = false;
        for (i, field) in schema.fields().iter().enumerate() {
            if self.can_view_column(principal, role, dataset, field.name()) {
                keep.push(i);
            } else {
                any_denied = true;
            }
        }
        if !any_denied {
            return (schema.clone(), None);
        }
        if let Ok(proj) = schema.project(&keep) {
            (Arc::new(proj), Some(keep))
        } else {
            (schema.clone(), None)
        }
    }

    /// Zero-copy projects a `RecordBatch` to the allowed column indices (or clones if unrestricted).
    pub fn project_batch_cls(
        batch: &RecordBatch,
        keep: Option<&[usize]>,
    ) -> Result<RecordBatch> {
        match keep {
            Some(indices) => Ok(batch.project(indices)?),
            None => Ok(batch.clone()),
        }
    }

    /// Authorizes `(role, action, dataset)` via Cedar and injects any required RLS
    /// predicates into `filter_json` before HMAC ticket signing (fail-closed on `Deny`).
    #[allow(dead_code)]
    pub fn enforce_filter_json(
        &self,
        role: &str,
        action: AuthzAction,
        dataset: &str,
        filter_json: &str,
    ) -> std::result::Result<String, ()> {
        self.enforce_filter_json_for_principal(role, role, action, dataset, filter_json)
    }

    /// Authorizes `(User::<principal> in Role::<role>, action, dataset)` via Cedar, emits a
    /// structured audit record, and injects any required RLS predicates into `filter_json`.
    pub fn enforce_filter_json_for_principal(
        &self,
        principal: &str,
        role: &str,
        action: AuthzAction,
        dataset: &str,
        filter_json: &str,
    ) -> std::result::Result<String, ()> {
        match self.authorize_principal(principal, role, action, dataset, true) {
            AuthzDecision::Deny => Err(()),
            AuthzDecision::AllowUnrestricted => Ok(filter_json.to_owned()),
            AuthzDecision::AllowWithRls(rls_preds) => Ok(merge_rls_into_filter_json(
                filter_json,
                &rls_preds,
            )),
        }
    }
}

fn build_partial_request(
    principal: &str,
    role: &str,
    action: AuthzAction,
    dataset: &str,
) -> Result<(Request, Entities)> {
    let role_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("Role")?,
        EntityId::from_str(role)?,
    );
    let user_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("User")?,
        EntityId::from_str(principal)?,
    );
    let action_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("Action")?,
        EntityId::from_str(action.cedar_id())?,
    );
    let row_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("Row")?,
        EntityId::from_str("row")?,
    );

    let role_entity = Entity::new(role_uid.clone(), HashMap::new(), HashSet::new())?;
    let user_entity = Entity::new(
        user_uid.clone(),
        HashMap::new(),
        HashSet::from([role_uid]),
    )?;

    let mut row_attrs: HashMap<String, RestrictedExpression> = HashMap::new();
    row_attrs.insert(
        "dataset".to_owned(),
        RestrictedExpression::new_string(dataset.to_owned()),
    );
    for &attr in UNKNOWN_ROW_ATTRS {
        row_attrs.insert(attr.to_owned(), RestrictedExpression::new_unknown(attr));
    }
    let row_entity = Entity::new(row_uid.clone(), row_attrs, HashSet::new())?;

    let entities = Entities::from_entities([role_entity, user_entity, row_entity], None)?;
    let request = Request::new(
        user_uid,
        action_uid,
        row_uid,
        CedarContext::empty(),
        None,
    )?;
    Ok((request, entities))
}

fn build_column_request(
    principal: &str,
    role: &str,
    dataset: &str,
    column: &str,
) -> Result<(Request, Entities)> {
    let role_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("Role")?,
        EntityId::from_str(role)?,
    );
    let user_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("User")?,
        EntityId::from_str(principal)?,
    );
    let action_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("Action")?,
        EntityId::from_str("ViewColumn")?,
    );
    let col_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("Column")?,
        EntityId::from_str(&format!("{dataset}:{column}"))?,
    );

    let role_entity = Entity::new(role_uid.clone(), HashMap::new(), HashSet::new())?;
    let user_entity = Entity::new(
        user_uid.clone(),
        HashMap::new(),
        HashSet::from([role_uid]),
    )?;
    let mut col_attrs: HashMap<String, RestrictedExpression> = HashMap::new();
    col_attrs.insert(
        "dataset".to_owned(),
        RestrictedExpression::new_string(dataset.to_owned()),
    );
    col_attrs.insert(
        "column".to_owned(),
        RestrictedExpression::new_string(column.to_owned()),
    );
    let col_entity = Entity::new(col_uid.clone(), col_attrs, HashSet::new())?;

    let entities = Entities::from_entities([role_entity, user_entity, col_entity], None)?;
    let request = Request::new(
        user_uid,
        action_uid,
        col_uid,
        CedarContext::empty(),
        None,
    )?;
    Ok((request, entities))
}

fn build_partial_column_request(
    principal: &str,
    role: &str,
    dataset: &str,
) -> Result<(Request, Entities)> {
    let role_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("Role")?,
        EntityId::from_str(role)?,
    );
    let user_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("User")?,
        EntityId::from_str(principal)?,
    );
    let action_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("Action")?,
        EntityId::from_str("ViewColumn")?,
    );
    let col_uid = EntityUid::from_type_name_and_id(
        EntityTypeName::from_str("Column")?,
        EntityId::from_str(&format!("{dataset}:*"))?,
    );

    let role_entity = Entity::new(role_uid.clone(), HashMap::new(), HashSet::new())?;
    let user_entity = Entity::new(
        user_uid.clone(),
        HashMap::new(),
        HashSet::from([role_uid]),
    )?;
    let mut col_attrs: HashMap<String, RestrictedExpression> = HashMap::new();
    col_attrs.insert(
        "dataset".to_owned(),
        RestrictedExpression::new_string(dataset.to_owned()),
    );
    col_attrs.insert(
        "column".to_owned(),
        RestrictedExpression::new_unknown("column"),
    );
    let col_entity = Entity::new(col_uid.clone(), col_attrs, HashSet::new())?;

    let entities = Entities::from_entities([role_entity, user_entity, col_entity], None)?;
    let request = Request::new(
        user_uid,
        action_uid,
        col_uid,
        CedarContext::empty(),
        None,
    )?;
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
        let body = cond.get("body")?;
        extract_expr_predicates(body, &mut out)?;
    }
    Some(out)
}

fn extract_expr_predicates(expr: &Value, out: &mut Vec<RlsPredicate>) -> Option<()> {
    let obj = expr.as_object()?;

    // Literal `true` (eliminated sub-clause)
    if let Some(v) = obj.get("Value") {
        return if v.as_bool() == Some(true) {
            Some(())
        } else {
            None
        };
    }

    // Conjunction `left && right`
    if let Some(and_node) = obj.get("&&").and_then(Value::as_object) {
        extract_expr_predicates(and_node.get("left")?, out)?;
        extract_expr_predicates(and_node.get("right")?, out)?;
        return Some(());
    }

    // Binary comparison (`==`, `!=`, `<`, `<=`, `>`, `>=`) between Unknown(col) and literal Value
    for (cedar_op, ir_op) in [
        ("==", "eq"),
        ("!=", "ne"),
        ("<", "lt"),
        ("<=", "lte"),
        (">", "gt"),
        (">=", "gte"),
    ] {
        if let Some(bin) = obj.get(cedar_op).and_then(Value::as_object) {
            let left = bin.get("left")?;
            let right = bin.get("right")?;
            if let (Some(col), Some(val)) = (extract_unknown_name(left), extract_scalar_str(right))
            {
                out.push(RlsPredicate {
                    col,
                    op: ir_op.to_owned(),
                    val,
                });
                return Some(());
            }
            if let (Some(val), Some(col)) = (extract_scalar_str(left), extract_unknown_name(right))
            {
                let flipped = match ir_op {
                    "lt" => "gt",
                    "lte" => "gte",
                    "gt" => "lt",
                    "gte" => "lte",
                    other => other,
                };
                out.push(RlsPredicate {
                    col,
                    op: flipped.to_owned(),
                    val,
                });
                return Some(());
            }
            return None;
        }
    }

    // Set membership: `["EUR", "GBP"].contains(unknown("currency_code"))`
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
            op: "in".to_owned(),
            val: vals.join(","),
        });
        return Some(());
    }

    None
}

fn extract_unknown_name(node: &Value) -> Option<String> {
    let obj = node.as_object()?;
    // Cedar 4.x JSON AST: `{"unknown": [{"Value": "voting_rights"}]}`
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
    // Also handle `GetAttr { left: Var("resource"), attr: "col" }` in case an attr wasn't substituted
    if let Some(ga) = obj.get(".") {
        let attr = ga.get("attr").and_then(Value::as_str)?;
        return Some(attr.to_owned());
    }
    None
}

fn extract_scalar_str(node: &Value) -> Option<String> {
    let v = node.as_object()?.get("Value")?;
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn extract_string_set(node: &Value) -> Option<Vec<String>> {
    let arr = node.as_object()?.get("Set")?.as_array()?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        out.push(extract_scalar_str(item)?);
    }
    out.sort();
    Some(out)
}

fn predicate_val_matches(op: &str, existing_val: &str, rls_val: &str) -> bool {
    if existing_val == rls_val {
        return true;
    }
    if op == "in" {
        let mut a: Vec<&str> = existing_val.split(',').map(str::trim).filter(|s| !s.is_empty()).collect();
        let mut b: Vec<&str> = rls_val.split(',').map(str::trim).filter(|s| !s.is_empty()).collect();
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
        serde_json::from_str(filter_json)
            .unwrap_or_else(|_| serde_json::json!({ "predicates": [], "defaultSort": [], "gridQuery": {} }))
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

    // Prepend Cedar RLS predicates if not already present (order-insensitive for `"in"` sets).
    let mut to_prepend = Vec::new();
    for p in rls_preds {
        let exists = arr.iter().any(|existing| {
            existing.get("col").and_then(Value::as_str) == Some(p.col.as_str())
                && existing.get("op").and_then(Value::as_str) == Some(p.op.as_str())
                && existing
                    .get("val")
                    .and_then(Value::as_str)
                    .is_some_and(|v| predicate_val_matches(&p.op, v, &p.val))
        });
        if !exists {
            to_prepend.push(serde_json::json!({
                "col": p.col,
                "op": p.op,
                "val": p.val,
            }));
        }
    }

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
        let authz = CedarAuthorizer::load(None).expect("load embedded Cedar policies");
        assert!(authz.policy_count() >= 7);

        // Admin: unrestricted across Query, Export, LiveTape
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

        // EMEA Desk: Query & Export allowed with Cedar partial-eval RLS; LiveTape DENIED!
        assert_eq!(
            authz.authorize_dataset("emea_desk", AuthzAction::Query, "equity-000.csv"),
            AuthzDecision::AllowWithRls(vec![RlsPredicate {
                col: "voting_rights".into(),
                op: "eq".into(),
                val: "true".into(),
            }])
        );
        assert_eq!(
            authz.authorize_dataset("emea_desk", AuthzAction::Query, "account-000.csv"),
            AuthzDecision::AllowWithRls(vec![RlsPredicate {
                col: "currency_code".into(),
                op: "in".into(),
                val: "EUR,GBP".into(),
            }])
        );
        assert_eq!(
            authz.authorize_dataset("emea_desk", AuthzAction::Export, "trades-10m.csv"),
            AuthzDecision::AllowWithRls(vec![RlsPredicate {
                col: "venue".into(),
                op: "in".into(),
                val: "BATS,NYSE".into(),
            }])
        );
        assert_eq!(
            authz.authorize_dataset("emea_desk", AuthzAction::LiveTape, "trades-10m.csv"),
            AuthzDecision::Deny
        );

        // IEX Trader: Equities unrestricted; Accounts USD-only; Trades IEX-only for Query/LiveTape,
        // and Export DENIED on 10M trade tape!
        assert_eq!(
            authz.authorize_dataset("iex_trader", AuthzAction::Query, "equity-000.csv"),
            AuthzDecision::AllowUnrestricted
        );
        assert_eq!(
            authz.authorize_dataset("iex_trader", AuthzAction::Export, "account-000.csv"),
            AuthzDecision::AllowWithRls(vec![RlsPredicate {
                col: "currency_code".into(),
                op: "eq".into(),
                val: "USD".into(),
            }])
        );
        assert_eq!(
            authz.authorize_dataset("iex_trader", AuthzAction::LiveTape, "trades-10m.csv"),
            AuthzDecision::AllowWithRls(vec![RlsPredicate {
                col: "venue".into(),
                op: "eq".into(),
                val: "IEX".into(),
            }])
        );
        assert_eq!(
            authz.authorize_dataset("iex_trader", AuthzAction::Export, "trades-10m.csv"),
            AuthzDecision::Deny
        );

        // Unknown / tampered role fails closed!
        assert_eq!(
            authz.authorize_dataset("superhacker", AuthzAction::Query, "equity-000.csv"),
            AuthzDecision::Deny
        );
    }

    #[test]
    fn cedar_enforces_and_deduplicates_rls_in_filter_json() {
        let authz = CedarAuthorizer::load(None).unwrap();
        let merged = authz
            .enforce_filter_json("iex_trader", AuthzAction::Query, "trades-10m.csv", "")
            .expect("allowed with RLS");
        let parsed: Value = serde_json::from_str(&merged).unwrap();
        let preds = parsed["predicates"].as_array().unwrap();
        assert_eq!(preds.len(), 1);
        assert_eq!(preds[0]["col"], "venue");
        assert_eq!(preds[0]["op"], "eq");
        assert_eq!(preds[0]["val"], "IEX");

        // Re-running on already-hardened filter JSON does not duplicate the predicate
        let merged2 = authz
            .enforce_filter_json("iex_trader", AuthzAction::Query, "trades-10m.csv", &merged)
            .unwrap();
        let parsed2: Value = serde_json::from_str(&merged2).unwrap();
        assert_eq!(parsed2["predicates"].as_array().unwrap().len(), 1);

        // Set-order-insensitive deduplication: Roc's "NYSE,BATS" matches Cedar's "BATS,NYSE"
        let roc_filter = r#"{"predicates":[{"col":"venue","op":"in","val":"NYSE,BATS"}],"defaultSort":[],"gridQuery":{}}"#;
        let emea_merged = authz
            .enforce_filter_json("emea_desk", AuthzAction::Query, "trades-10m.csv", roc_filter)
            .unwrap();
        let emea_parsed: Value = serde_json::from_str(&emea_merged).unwrap();
        assert_eq!(emea_parsed["predicates"].as_array().unwrap().len(), 1);

        // Denied action returns Err(())
        assert!(
            authz
                .enforce_filter_json("iex_trader", AuthzAction::Export, "trades-10m.csv", "")
                .is_err()
        );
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

        // Edit file on disk to grant Export to iex_trader (different byte length guarantees stat change)
        let updated = r#"
permit(principal in Role::"admin", action in [Action::"Query", Action::"Export", Action::"LiveTape"], resource);
permit(principal in Role::"iex_trader", action in [Action::"Query", Action::"Export", Action::"LiveTape"], resource is Row) when {
    resource.dataset == "trades-10m.csv" && resource.venue == "IEX"
};
"#;
        std::fs::write(&tmp, updated).unwrap();
        let caps1 = authz.capabilities_for("iex_trader", "trades-10m.csv");
        assert!(caps1.can_export, "expected hot-reloaded Cedar policy to grant Export");
        assert_eq!(authz.reload_count(), 1);

        // Write invalid Cedar syntax: hot-reload must fail safely and keep the last valid policy set!
        std::fs::write(&tmp, "permit( BROKEN SYNTAX !!!").unwrap();
        let caps2 = authz.capabilities_for("iex_trader", "trades-10m.csv");
        assert!(caps2.can_export, "previous valid policy must stay active on syntax error");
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
        assert!(authz.denied_columns("admin", "admin", "account-000.csv", &acct_cols).is_empty());
        assert_eq!(
            authz.denied_columns("alice", "emea_desk", "account-000.csv", &acct_cols),
            vec!["external_account_number".to_owned()]
        );

        let venue_cols = ["trade_id", "symbol", "venue", "price", "fee_bps", "lit_market"];
        assert!(authz.denied_columns("admin", "admin", "trades-10m.csv", &venue_cols).is_empty());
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

        // Admin: unrestricted across all 4 logical tables with zero denied columns
        let admin_scopes = authz.sql_table_scopes("admin", "admin");
        for alias in ["equities", "accounts", "trades", "venues"] {
            let s = admin_scopes.get(alias).expect("scope present");
            assert!(s.allowed);
            assert!(s.predicates.is_empty());
            assert!(s.denied_columns.is_empty());
        }

        // EMEA Desk: permitted SqlQuery; accounts scoped to EUR/GBP + hides external_account_number;
        // trades scoped to NYSE/BATS; equities scoped to voting_rights=true; venues allowed.
        let emea_caps = authz.capabilities_for("emea_desk", "__sql__");
        assert!(emea_caps.can_sql_query);
        assert!(emea_caps.can_export);
        let emea_scopes = authz.sql_table_scopes("alice", "emea_desk");
        let emea_acct = emea_scopes.get("accounts").unwrap();
        assert!(emea_acct.allowed);
        assert_eq!(emea_acct.predicates.len(), 1);
        assert_eq!(emea_acct.predicates[0].col, "currency_code");
        assert_eq!(emea_acct.denied_columns, vec!["external_account_number".to_owned()]);
        let emea_trades = emea_scopes.get("trades").unwrap();
        assert!(emea_trades.allowed);
        assert_eq!(emea_trades.predicates[0].col, "venue");
        assert!(emea_scopes.get("venues").unwrap().allowed);

        // IEX Trader: SqlQuery denied by default; even if hot-reloaded, trades & venues hide fee_bps & lit_market!
        let iex_caps = authz.capabilities_for("iex_trader", "__sql__");
        assert!(!iex_caps.can_sql_query);
        let iex_scopes = authz.sql_table_scopes("bob", "iex_trader");
        assert_eq!(
            iex_scopes.get("trades").unwrap().denied_columns,
            vec!["fee_bps".to_owned(), "lit_market".to_owned()]
        );
        assert_eq!(
            iex_scopes.get("venues").unwrap().denied_columns,
            vec!["fee_bps".to_owned(), "lit_market".to_owned()]
        );
    }

    #[test]
    fn from_policy_str_validates_valid_and_rejects_invalid_cedar() {
        let valid = r#"
            permit (
                principal in Role::"admin",
                action in [Action::"Query", Action::"Export"],
                resource is Row
            );
        "#;
        let authz = CedarAuthorizer::from_policy_str(valid).expect("valid policy parses");
        assert_eq!(authz.policy_count(), 1);
        assert_eq!(
            authz.authorize_principal("alice", "admin", AuthzAction::Query, "equity-000.csv", false),
            AuthzDecision::AllowUnrestricted
        );
        assert_eq!(
            authz.authorize_principal("bob", "iex_trader", AuthzAction::Query, "equity-000.csv", false),
            AuthzDecision::Deny
        );

        assert!(CedarAuthorizer::from_policy_str("permit ( broken syntax").is_err());
    }
}
