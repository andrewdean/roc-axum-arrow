//! Parse-don't-validate newtypes and Algebraic Data Types (ADTs) shared across
//! `host` and `flight-server`.

use crate::error::QueryError;
use serde::{Deserialize, Deserializer, Serialize};
use std::{
    collections::HashMap,
    fmt,
    num::NonZeroUsize,
    path::{Path, PathBuf},
    str::FromStr,
};

/// Sentinel dataset name used by the DataFusion read-only SQL Workbench.
pub const SQL_WORKBENCH_DATASET: &str = "__sql__";

/// Upper bound on streaming Arrow IPC batch rows.
pub const MAX_STREAM_CHUNK_SIZE: usize = 65_536;

/// Default streaming Arrow IPC batch rows.
pub const DEFAULT_STREAM_CHUNK_SIZE: usize = 4_096;

/// Upper bound on a single paged viewport request.
pub const MAX_PAGE_ROWS: usize = 2_000;

// ---------------------------------------------------------------------------
// DatasetSource & Format ADTs (Parse-Don't-Validate path safety boundary)
// ---------------------------------------------------------------------------

/// On-disk storage format of a dataset source.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DatasetFormat {
    Parquet,
    Csv,
}

impl DatasetFormat {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Parquet => "parquet",
            Self::Csv => "csv",
        }
    }
}

/// Validated, path-traversal-safe dataset filename (`.csv` or `.parquet`).
///
/// Construction enforces no path separators, no `..`, no null bytes, and a
/// valid dataset extension. Downstream callers never re-check path safety.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[serde(transparent)]
pub struct DatasetSource(String);

impl DatasetSource {
    pub fn parse(raw: impl AsRef<str>) -> Result<Self, QueryError> {
        let s = raw.as_ref().trim();
        let safe_chars = !s.is_empty()
            && !s.contains('/')
            && !s.contains('\\')
            && !s.contains("..")
            && !s.contains('\0');
        let valid_ext = s.ends_with(".csv") || s.ends_with(".parquet");
        if safe_chars && valid_ext {
            Ok(Self(s.to_owned()))
        } else {
            Err(QueryError::InvalidDatasetName(s.to_owned()))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn format(&self) -> DatasetFormat {
        if self.0.ends_with(".parquet") {
            DatasetFormat::Parquet
        } else {
            DatasetFormat::Csv
        }
    }

    pub fn stem(&self) -> &str {
        self.0
            .strip_suffix(".parquet")
            .or_else(|| self.0.strip_suffix(".csv"))
            .unwrap_or(&self.0)
    }

    /// Resolves this validated dataset inside `data_dir`, automatically preferring
    /// a companion `.parquet` file when a `.csv` name is requested.
    pub fn resolve_in(&self, data_dir: &Path) -> Result<ResolvedSource, QueryError> {
        let parquet_candidate = data_dir.join(format!("{}.parquet", self.stem()));
        if parquet_candidate.exists() {
            return Ok(ResolvedSource::Parquet(parquet_candidate));
        }
        let direct = data_dir.join(&self.0);
        if direct.exists() {
            return match self.format() {
                DatasetFormat::Parquet => Ok(ResolvedSource::Parquet(direct)),
                DatasetFormat::Csv => Ok(ResolvedSource::Csv(direct)),
            };
        }
        Err(QueryError::DatasetNotFound(self.0.clone()))
    }
}

impl fmt::Display for DatasetSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for DatasetSource {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl FromStr for DatasetSource {
    type Err = QueryError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl TryFrom<&str> for DatasetSource {
    type Error = QueryError;
    fn try_from(value: &str) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl TryFrom<String> for DatasetSource {
    type Error = QueryError;
    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(value)
    }
}

impl<'de> Deserialize<'de> for DatasetSource {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Self::parse(s).map_err(serde::de::Error::custom)
    }
}

/// Resolved concrete file on disk (eliminates `(PathBuf, bool)` boolean blindness).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResolvedSource {
    Parquet(PathBuf),
    Csv(PathBuf),
}

impl ResolvedSource {
    pub fn path(&self) -> &Path {
        match self {
            Self::Parquet(p) | Self::Csv(p) => p,
        }
    }

    pub const fn format(&self) -> DatasetFormat {
        match self {
            Self::Parquet(_) => DatasetFormat::Parquet,
            Self::Csv(_) => DatasetFormat::Csv,
        }
    }
}

// ---------------------------------------------------------------------------
// Identifier & Numeric Newtypes
// ---------------------------------------------------------------------------

/// SQL table alias (e.g., `equities`, `accounts`, `trades`, `venues`).
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TableAlias(String);

impl TableAlias {
    pub fn new(raw: impl Into<String>) -> Self {
        Self(raw.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TableAlias {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Column identifier with safe SQL double-quote escaping.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ColumnName(String);

impl ColumnName {
    pub fn new(raw: impl Into<String>) -> Self {
        Self(raw.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Escapes embedded `"` for safe SQL / DataFusion identifier referencing.
    pub fn to_quoted_ident(&self) -> String {
        format!("\"{}\"", self.0.replace('"', "\"\""))
    }
}

impl fmt::Display for ColumnName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for ColumnName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Column selection replacing the magic `"__auto__"` string sentinel.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ColumnSelector {
    Auto,
    Named(ColumnName),
}

impl ColumnSelector {
    pub fn parse(raw: &str) -> Option<Self> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            None
        } else if trimmed == "__auto__" {
            Some(Self::Auto)
        } else {
            Some(Self::Named(ColumnName::new(trimmed)))
        }
    }

    pub fn as_wire_str(&self) -> &str {
        match self {
            Self::Auto => "__auto__",
            Self::Named(c) => c.as_str(),
        }
    }
}

impl Serialize for ColumnSelector {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_wire_str())
    }
}

impl<'de> Deserialize<'de> for ColumnSelector {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Ok(Self::parse(&raw).unwrap_or(Self::Auto))
    }
}

/// Positive row limit (`>= 1`); `None` represents unlimited rows (never `Some(0)`).
#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct RowLimit(NonZeroUsize);

impl RowLimit {
    pub fn new(n: usize) -> Option<Self> {
        NonZeroUsize::new(n).map(Self)
    }

    pub const fn get(self) -> usize {
        self.0.get()
    }
}

fn deserialize_opt_row_limit<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<RowLimit>, D::Error> {
    let raw = Option::<usize>::deserialize(deserializer)?;
    Ok(raw.and_then(RowLimit::new))
}

/// Clamped streaming batch size (`1..=MAX_STREAM_CHUNK_SIZE`).
#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(transparent)]
pub struct BatchSize(usize);

impl BatchSize {
    pub const DEFAULT: Self = Self(DEFAULT_STREAM_CHUNK_SIZE);

    pub fn clamped(raw: usize) -> Self {
        Self(raw.clamp(1, MAX_STREAM_CHUNK_SIZE))
    }

    pub fn from_opt(raw: Option<usize>) -> Self {
        raw.filter(|&n| n > 0)
            .map(Self::clamped)
            .unwrap_or(Self::DEFAULT)
    }

    pub const fn get(self) -> usize {
        self.0
    }
}

/// Validated bounded page range (`len <= MAX_PAGE_ROWS`).
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct PageRange {
    start: usize,
    len: usize,
}

impl PageRange {
    pub fn from_bounds(start: usize, end: usize) -> Self {
        let len = end.saturating_sub(start).min(MAX_PAGE_ROWS);
        Self { start, len }
    }

    pub fn from_offset_limit(offset: usize, limit: usize) -> Self {
        Self {
            start: offset,
            len: limit.clamp(1, MAX_PAGE_ROWS),
        }
    }

    pub const fn start(self) -> usize {
        self.start
    }

    pub const fn len(self) -> usize {
        self.len
    }

    pub const fn is_empty(self) -> bool {
        self.len == 0
    }

    pub const fn end(self) -> usize {
        self.start.saturating_add(self.len)
    }
}

// ---------------------------------------------------------------------------
// Query IR ADTs (100% wire-compatible with Roc Query.roc + AG Grid + Flight)
// ---------------------------------------------------------------------------

/// Typed predicate operator accepting both snake_case (`catalog`) and camelCase
/// (`AG Grid` / `DataFusion`) wire spellings, eliminating cross-crate drift.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PredicateOp {
    #[serde(alias = "equals")]
    Eq,
    #[serde(alias = "notEqual", alias = "not_equal")]
    Ne,
    #[serde(alias = "lessThan", alias = "less_than")]
    Lt,
    #[serde(alias = "lessThanOrEqual", alias = "less_than_or_equal")]
    Lte,
    #[serde(alias = "greaterThan", alias = "greater_than")]
    Gt,
    #[serde(alias = "greaterThanOrEqual", alias = "greater_than_or_equal")]
    Gte,
    In,
    Contains,
    #[serde(alias = "notContains")]
    NotContains,
    #[serde(alias = "startsWith")]
    StartsWith,
    #[serde(alias = "endsWith")]
    EndsWith,
    #[serde(alias = "blank")]
    IsNull,
    #[serde(alias = "notBlank")]
    IsNotNull,
}

impl PredicateOp {
    /// Parses a Cedar binary operator token (`"=="`, `"!="`, `"<"`, etc.).
    pub fn from_cedar(op: &str) -> Option<Self> {
        match op {
            "==" => Some(Self::Eq),
            "!=" => Some(Self::Ne),
            "<" => Some(Self::Lt),
            "<=" => Some(Self::Lte),
            ">" => Some(Self::Gt),
            ">=" => Some(Self::Gte),
            _ => None,
        }
    }

    /// Reverses relational comparison direction when swapping operands (`lit < col` -> `col > lit`).
    pub const fn flip(self) -> Self {
        match self {
            Self::Lt => Self::Gt,
            Self::Lte => Self::Gte,
            Self::Gt => Self::Lt,
            Self::Gte => Self::Lte,
            other => other,
        }
    }

    /// Parses an AG Grid or wire operator string into a typed [`PredicateOp`].
    pub fn parse_wire(raw: &str) -> Option<Self> {
        match raw {
            "eq" | "equals" => Some(Self::Eq),
            "ne" | "notEqual" | "not_equal" => Some(Self::Ne),
            "lt" | "lessThan" | "less_than" => Some(Self::Lt),
            "lte" | "lessThanOrEqual" | "less_than_or_equal" => Some(Self::Lte),
            "gt" | "greaterThan" | "greater_than" => Some(Self::Gt),
            "gte" | "greaterThanOrEqual" | "greater_than_or_equal" => Some(Self::Gte),
            "in" => Some(Self::In),
            "contains" => Some(Self::Contains),
            "notContains" | "not_contains" => Some(Self::NotContains),
            "startsWith" | "starts_with" => Some(Self::StartsWith),
            "endsWith" | "ends_with" => Some(Self::EndsWith),
            "is_null" | "blank" => Some(Self::IsNull),
            "is_not_null" | "notBlank" => Some(Self::IsNotNull),
            _ => None,
        }
    }

    pub const fn as_wire_str(self) -> &'static str {
        match self {
            Self::Eq => "eq",
            Self::Ne => "ne",
            Self::Lt => "lt",
            Self::Lte => "lte",
            Self::Gt => "gt",
            Self::Gte => "gte",
            Self::In => "in",
            Self::Contains => "contains",
            Self::NotContains => "not_contains",
            Self::StartsWith => "starts_with",
            Self::EndsWith => "ends_with",
            Self::IsNull => "is_null",
            Self::IsNotNull => "is_not_null",
        }
    }
}

/// Canonical single-column predicate shared by Roc `Query.roc`, Cedar RLS,
/// `DataCatalog`, `DataFusionEngine`, and `flight-server`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Predicate {
    pub col: String,
    pub op: PredicateOp,
    #[serde(default)]
    pub val: String,
}

/// Sort direction ADT replacing stringly-typed `"asc"`/`"desc"` and `reverse: bool`.
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SortDir {
    #[default]
    Asc,
    Desc,
}

impl SortDir {
    pub const fn is_desc(self) -> bool {
        matches!(self, Self::Desc)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SortSpec {
    pub col: String,
    #[serde(default)]
    pub dir: SortDir,
}

/// Join kind ADT replacing `Option<String>` (rejects typos instead of silent fallback).
#[derive(Debug, Copy, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum JoinKind {
    #[default]
    Inner,
    Left,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JoinSpec {
    #[serde(rename = "rightDataset")]
    pub right_dataset: String,
    #[serde(rename = "leftKey")]
    pub left_key: String,
    #[serde(rename = "rightKey")]
    pub right_key: String,
    #[serde(default, rename = "joinType")]
    pub join_type: JoinKind,
}

/// Logical combinator for compound AG Grid column filters.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum LogicalOp {
    And,
    Or,
}

/// Typed leaf AG Grid column filter condition.
#[derive(Debug, Clone, PartialEq)]
pub enum AgGridCondition {
    IsNull,
    IsNotNull,
    InRange { from: f64, to: f64 },
    Predicate { op: PredicateOp, val: String },
}

/// Typed AG Grid column filter AST (parsed once from JSON `Value`).
#[derive(Debug, Clone, PartialEq)]
pub enum AgGridFilter {
    Condition(AgGridCondition),
    Compound {
        op: LogicalOp,
        condition1: Box<AgGridFilter>,
        condition2: Box<AgGridFilter>,
    },
}

impl AgGridFilter {
    pub fn from_json_value(spec: &serde_json::Value) -> Option<Self> {
        if let Some(op_str) = spec.get("operator").and_then(|v| v.as_str()) {
            let op = if op_str.eq_ignore_ascii_case("OR") {
                LogicalOp::Or
            } else {
                LogicalOp::And
            };
            let c1 = spec.get("condition1").and_then(Self::from_json_value);
            let c2 = spec.get("condition2").and_then(Self::from_json_value);
            return match (c1, c2) {
                (Some(a), Some(b)) => Some(Self::Compound {
                    op,
                    condition1: Box::new(a),
                    condition2: Box::new(b),
                }),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            };
        }

        let filter_type = spec.get("type").and_then(|v| v.as_str())?;
        match filter_type {
            "blank" => Some(Self::Condition(AgGridCondition::IsNull)),
            "notBlank" => Some(Self::Condition(AgGridCondition::IsNotNull)),
            "inRange" => {
                let from = spec.get("filter").and_then(|v| v.as_f64())?;
                let to = spec.get("filterTo").and_then(|v| v.as_f64())?;
                Some(Self::Condition(AgGridCondition::InRange { from, to }))
            }
            other => {
                let op = PredicateOp::parse_wire(other)?;
                let val = match spec.get("filter")? {
                    serde_json::Value::String(s) => s.clone(),
                    serde_json::Value::Number(n) => n.to_string(),
                    serde_json::Value::Bool(b) => b.to_string(),
                    _ => return None,
                };
                Some(Self::Condition(AgGridCondition::Predicate { op, val }))
            }
        }
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct GridQueryPayload {
    #[serde(default)]
    pub sort: Vec<SortSpec>,
    #[serde(default)]
    pub filter: HashMap<String, serde_json::Value>,
}

impl GridQueryPayload {
    /// Lazily yields parsed `(column_name, AgGridFilter)` entries.
    pub fn parsed_filters(&self) -> impl Iterator<Item = (&str, AgGridFilter)> + '_ {
        self.filter
            .iter()
            .filter_map(|(col, spec)| AgGridFilter::from_json_value(spec).map(|f| (col.as_str(), f)))
    }
}

/// Canonical parsed Query IR envelope (replaces repeated `serde_json::from_str().unwrap_or_default()`).
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct QuerySpec {
    #[serde(default)]
    pub predicates: Vec<Predicate>,
    #[serde(default)]
    pub join: Option<JoinSpec>,
    #[serde(default, rename = "defaultSort")]
    pub default_sort: Vec<SortSpec>,
    #[serde(default, rename = "gridQuery")]
    pub grid_query: Option<GridQueryPayload>,
    #[serde(default, deserialize_with = "deserialize_opt_row_limit")]
    pub limit: Option<RowLimit>,
    #[serde(default, rename = "batchSize")]
    pub batch_size: Option<usize>,
    #[serde(default)]
    pub sql: Option<String>,
}

impl QuerySpec {
    /// Parses a filter JSON string. Empty/whitespace input maps to the default
    /// unrestricted query; malformed non-empty JSON fails loudly instead of
    /// silently dropping predicates.
    pub fn parse_json(raw: &str) -> Result<Self, QueryError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Ok(Self::default());
        }
        Ok(serde_json::from_str(trimmed)?)
    }

    pub fn has_join(&self) -> bool {
        self.join.is_some()
    }

    pub fn effective_sort(&self) -> &[SortSpec] {
        match &self.grid_query {
            Some(gq) if !gq.sort.is_empty() => &gq.sort,
            _ => &self.default_sort,
        }
    }

    pub fn grid_filters(&self) -> impl Iterator<Item = (&str, AgGridFilter)> + '_ {
        self.grid_query
            .iter()
            .flat_map(GridQueryPayload::parsed_filters)
    }

    pub fn resolved_batch_size(&self) -> BatchSize {
        BatchSize::from_opt(self.batch_size)
    }

    /// Returns a cloned spec with `limit` cleared (e.g., for CDC sampling).
    pub fn without_limit(&self) -> Self {
        Self {
            limit: None,
            ..self.clone()
        }
    }
}

// ---------------------------------------------------------------------------
// CDC, Cedar SQL Scopes & Arrow Flight Ticket Wire ADTs
// ---------------------------------------------------------------------------

/// Live CDC operation ADT replacing `"upsert"`/`"remove"` strings and `sign: i64`.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CdcOp {
    Upsert,
    Remove,
}

impl CdcOp {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Upsert => "upsert",
            Self::Remove => "remove",
        }
    }

    pub const fn sign(self) -> i64 {
        match self {
            Self::Upsert => 1,
            Self::Remove => -1,
        }
    }

    pub fn parse_wire(raw: &str) -> Self {
        if raw.eq_ignore_ascii_case("remove") {
            Self::Remove
        } else {
            Self::Upsert
        }
    }
}

/// Cedar table-level access decision for SQL Workbench views.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableAccess {
    Denied,
    Allowed {
        predicates: Vec<Predicate>,
        denied_columns: Vec<String>,
    },
}

/// Cedar RLS+CLS scope for a single SQL table alias.
///
/// Serializes to/from the existing flat JSON contract
/// `{ source, allowed, predicates, denied_columns }` for 100% Flight wire parity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "SqlTableScopeWire", into = "SqlTableScopeWire")]
pub struct SqlTableScope {
    pub source: String,
    pub access: TableAccess,
}

impl SqlTableScope {
    pub fn denied(source: impl Into<String>) -> Self {
        Self {
            source: source.into(),
            access: TableAccess::Denied,
        }
    }

    pub fn allowed(
        source: impl Into<String>,
        predicates: Vec<Predicate>,
        denied_columns: Vec<String>,
    ) -> Self {
        Self {
            source: source.into(),
            access: TableAccess::Allowed {
                predicates,
                denied_columns,
            },
        }
    }

    pub const fn is_allowed(&self) -> bool {
        matches!(self.access, TableAccess::Allowed { .. })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct SqlTableScopeWire {
    #[serde(default)]
    source: String,
    allowed: bool,
    #[serde(default)]
    predicates: Vec<Predicate>,
    #[serde(default)]
    denied_columns: Vec<String>,
}

impl From<SqlTableScopeWire> for SqlTableScope {
    fn from(w: SqlTableScopeWire) -> Self {
        let access = if w.allowed {
            TableAccess::Allowed {
                predicates: w.predicates,
                denied_columns: w.denied_columns,
            }
        } else {
            TableAccess::Denied
        };
        Self {
            source: w.source,
            access,
        }
    }
}

impl From<SqlTableScope> for SqlTableScopeWire {
    fn from(s: SqlTableScope) -> Self {
        match s.access {
            TableAccess::Denied => Self {
                source: s.source,
                allowed: false,
                predicates: Vec::new(),
                denied_columns: Vec::new(),
            },
            TableAccess::Allowed {
                predicates,
                denied_columns,
            } => Self {
                source: s.source,
                allowed: true,
                predicates,
                denied_columns,
            },
        }
    }
}

/// Tagged Arrow Flight pushdown RPC ADT (eliminates `op: String` + 5 unrelated `Option`s).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum FlightRpc {
    Stream,
    Summary {
        #[serde(default)]
        price_col: Option<String>,
        #[serde(default)]
        value_col: Option<String>,
    },
    Aggregate {
        group_by: ColumnSelector,
        #[serde(default)]
        value_col: Option<ColumnSelector>,
    },
    PageMeta,
    Page {
        #[serde(default)]
        offset: usize,
        limit: usize,
    },
    LiveCdc,
}

/// Shared Arrow Flight ticket claims exchanged between `host` and `flight-server`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FlightTicketClaims {
    pub session_id: String,
    #[serde(default)]
    pub principal: String,
    #[serde(default = "default_role")]
    pub role: String,
    pub dataset: String,
    pub filter: String,
    pub exp_unix: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rpc: Option<FlightRpc>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub denied_columns: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql_scopes: Option<HashMap<String, SqlTableScope>>,
}

fn default_role() -> String {
    "admin".to_owned()
}

impl FlightTicketClaims {
    pub fn with_rpc(&self, rpc: FlightRpc) -> Self {
        Self {
            rpc: Some(rpc),
            ..self.clone()
        }
    }

    pub fn with_denied_columns(&self, denied_columns: Vec<String>) -> Self {
        Self {
            denied_columns,
            ..self.clone()
        }
    }

    pub fn with_sql_scopes(&self, sql_scopes: HashMap<String, SqlTableScope>) -> Self {
        Self {
            sql_scopes: Some(sql_scopes),
            ..self.clone()
        }
    }
}

// ---------------------------------------------------------------------------
// Shared Group-By Aggregation Rollup (Deduplicates 4x Top-19 + "Other")
// ---------------------------------------------------------------------------

/// Single grouped aggregation bucket `(group, count, total)`.
#[derive(Debug, Clone, PartialEq)]
pub struct GroupRow {
    pub group: String,
    pub count: i64,
    pub total: f64,
}

/// Deterministically sorts group rows by `(count DESC, total DESC, group ASC)`
/// and rolls any tail beyond `max_groups` into a single `"Other"` bucket.
pub fn cap_top_groups(mut entries: Vec<GroupRow>, max_groups: usize) -> Vec<GroupRow> {
    entries.sort_by(|a, b| {
        b.count
            .cmp(&a.count)
            .then_with(|| b.total.total_cmp(&a.total))
            .then_with(|| a.group.cmp(&b.group))
    });
    if max_groups > 1 && entries.len() > max_groups {
        let tail = entries.split_off(max_groups - 1);
        let (tail_count, tail_total) = tail
            .iter()
            .fold((0i64, 0.0f64), |(c, t), e| (c + e.count, t + e.total));
        entries.push(GroupRow {
            group: "Other".to_owned(),
            count: tail_count,
            total: tail_total,
        });
    }
    entries
}

/// Arrow Flight `DoAction` type for validated remote `.csv` / `.parquet` dataset uploads.
pub const ACTION_UPLOAD_DATASET: &str = "upload_dataset";

/// Maximum accepted dataset upload payload size (32 MiB).
pub const MAX_UPLOAD_BYTES: usize = 32 * 1024 * 1024;

/// Encodes `(DatasetSource, raw_bytes)` into a zero-overhead length-prefixed binary
/// Arrow Flight `Action.body` (`u32 LE name_len || utf8 name || payload`).
pub fn encode_upload_action_body(source: &DatasetSource, payload: &[u8]) -> Vec<u8> {
    let name_bytes = source.as_str().as_bytes();
    let mut out = Vec::with_capacity(4 + name_bytes.len() + payload.len());
    out.extend_from_slice(&(name_bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(name_bytes);
    out.extend_from_slice(payload);
    out
}

/// Decodes and validates a binary `ACTION_UPLOAD_DATASET` body into `(DatasetSource, payload)`.
pub fn decode_upload_action_body(body: &[u8]) -> Result<(DatasetSource, &[u8]), QueryError> {
    let Some((len_hdr, rest)) = body.split_at_checked(4) else {
        return Err(QueryError::InvalidDatasetName(
            "upload action body truncated before filename length".into(),
        ));
    };
    let name_len = u32::from_le_bytes([len_hdr[0], len_hdr[1], len_hdr[2], len_hdr[3]]) as usize;
    if name_len == 0 || name_len > 255 {
        return Err(QueryError::InvalidDatasetName(
            "upload action filename length out of bounds".into(),
        ));
    }
    let Some((name_bytes, payload)) = rest.split_at_checked(name_len) else {
        return Err(QueryError::InvalidDatasetName(
            "upload action body truncated inside filename".into(),
        ));
    };
    let raw_name = std::str::from_utf8(name_bytes)
        .map_err(|e| QueryError::InvalidDatasetName(format!("non-UTF-8 upload filename: {e}")))?;
    let source = DatasetSource::parse(raw_name)?;
    if payload.is_empty() {
        return Err(QueryError::InvalidDatasetName(
            "upload payload cannot be empty".into(),
        ));
    }
    if payload.len() > MAX_UPLOAD_BYTES {
        return Err(QueryError::InvalidDatasetName(format!(
            "upload payload exceeds {} MiB limit",
            MAX_UPLOAD_BYTES / (1024 * 1024)
        )));
    }
    Ok((source, payload))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dataset_source_rejects_path_traversal_and_invalid_ext() {
        assert!(DatasetSource::parse("equity-000.csv").is_ok());
        assert!(DatasetSource::parse("trades-10m.parquet").is_ok());
        assert!(DatasetSource::parse("../etc/passwd").is_err());
        assert!(DatasetSource::parse("dir/file.csv").is_err());
        assert!(DatasetSource::parse("notes.txt").is_err());
        assert!(DatasetSource::parse("").is_err());
    }

    #[test]
    fn predicate_op_accepts_both_snake_and_camel_case() {
        let p1: Predicate =
            serde_json::from_str(r#"{"col":"a","op":"not_contains","val":"x"}"#).unwrap();
        let p2: Predicate =
            serde_json::from_str(r#"{"col":"a","op":"notContains","val":"x"}"#).unwrap();
        assert_eq!(p1.op, PredicateOp::NotContains);
        assert_eq!(p1, p2);

        let p3: Predicate =
            serde_json::from_str(r#"{"col":"a","op":"startsWith","val":"x"}"#).unwrap();
        assert_eq!(p3.op, PredicateOp::StartsWith);
    }

    #[test]
    fn query_spec_rejects_malformed_json_and_scrubs_zero_limit() {
        assert!(QuerySpec::parse_json("").is_ok());
        assert!(QuerySpec::parse_json("{not valid").is_err());

        let q = QuerySpec::parse_json(r#"{"limit":0,"batchSize":999999}"#).unwrap();
        assert_eq!(q.limit, None);
        assert_eq!(q.resolved_batch_size().get(), MAX_STREAM_CHUNK_SIZE);
    }

    #[test]
    fn sql_table_scope_preserves_flat_wire_json() {
        let allowed = SqlTableScope::allowed(
            "account-000.csv",
            vec![Predicate {
                col: "currency_code".into(),
                op: PredicateOp::In,
                val: "EUR,GBP".into(),
            }],
            vec!["external_account_number".into()],
        );
        let json = serde_json::to_string(&allowed).unwrap();
        assert!(json.contains(r#""allowed":true"#));
        let roundtrip: SqlTableScope = serde_json::from_str(&json).unwrap();
        assert_eq!(roundtrip, allowed);

        let denied = SqlTableScope::denied("trades-10m.csv");
        let denied_json = serde_json::to_string(&denied).unwrap();
        assert!(denied_json.contains(r#""allowed":false"#));
        assert_eq!(
            serde_json::from_str::<SqlTableScope>(&denied_json).unwrap(),
            denied
        );
    }

    #[test]
    fn flight_rpc_roundtrips_tagged_variants() {
        let rpc = FlightRpc::Aggregate {
            group_by: ColumnSelector::Auto,
            value_col: Some(ColumnSelector::Named(ColumnName::new("volume"))),
        };
        let raw = serde_json::to_string(&rpc).unwrap();
        assert!(raw.contains(r#""op":"aggregate""#));
        assert!(raw.contains(r#""group_by":"__auto__""#));
        assert_eq!(serde_json::from_str::<FlightRpc>(&raw).unwrap(), rpc);
    }

    #[test]
    fn cap_top_groups_sorts_and_rolls_up_tail() {
        let rows: Vec<GroupRow> = (1..=25)
            .map(|i| GroupRow {
                group: format!("g{i:02}"),
                count: i,
                total: i as f64 * 10.0,
            })
            .collect();
        let capped = cap_top_groups(rows, 20);
        assert_eq!(capped.len(), 20);
        assert_eq!(capped[0].group, "g25");
        assert_eq!(capped[19].group, "Other");
        assert_eq!(capped[19].count, 1 + 2 + 3 + 4 + 5 + 6);
    }

    #[test]
    fn upload_action_body_roundtrips_and_rejects_malformed() {
        let src = DatasetSource::parse("fx_ticks.csv").unwrap();
        let raw = b"pair,rate\nEURUSD,1.08\n";
        let encoded = encode_upload_action_body(&src, raw);
        let (decoded_src, decoded_bytes) = decode_upload_action_body(&encoded).unwrap();
        assert_eq!(decoded_src, src);
        assert_eq!(decoded_bytes, raw);

        // Truncated header / empty payload / path traversal all rejected
        assert!(decode_upload_action_body(&[1, 2]).is_err());
        let empty = encode_upload_action_body(&src, &[]);
        assert!(decode_upload_action_body(&empty).is_err());
        let mut traversal = Vec::new();
        traversal.extend_from_slice(&(11u32).to_le_bytes());
        traversal.extend_from_slice(b"../evil.csv");
        traversal.extend_from_slice(b"a\n1\n");
        assert!(decode_upload_action_body(&traversal).is_err());
    }
}
