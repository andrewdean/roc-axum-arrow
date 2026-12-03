//! Typed domain errors for query parsing, SQL validation, dataset resolution,
//! and DataFusion execution.

use thiserror::Error;

/// Fallible validation errors returned when parsing raw SQL into [`crate::ReadOnlySql`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SqlValidationError {
    #[error("SQL query cannot be empty")]
    Empty,
    #[error("only a single read-only SQL statement is permitted (found {count})")]
    MultipleStatements { count: usize },
    #[error("SQL syntax error: {0}")]
    Syntax(String),
    #[error("EXPLAIN only permits read-only SELECT / WITH queries")]
    NonReadOnlyExplain,
    #[error("only read-only SELECT / WITH / EXPLAIN queries are permitted")]
    WriteOrDdlStatement,
}

/// Unified domain error across `query-core`, `host`, and `flight-server`.
#[derive(Debug, Error)]
pub enum QueryError {
    #[error("disallowed dataset name: '{0}'")]
    InvalidDatasetName(String),

    #[error("dataset not found: '{0}'")]
    DatasetNotFound(String),

    #[error("invalid filter JSON: {0}")]
    InvalidFilterJson(#[from] serde_json::Error),

    #[error("missing required 'sql' field in SQL Workbench filter")]
    MissingSqlQuery,

    #[error("invalid SQL: {0}")]
    InvalidSql(#[from] SqlValidationError),

    #[error("write/DDL SQL statements are strictly forbidden")]
    ForbiddenSql,

    #[error("unknown column '{column}'")]
    UnknownColumn { column: String },

    #[error("column '{column}' is forbidden by Column-Level Security")]
    DeniedColumn { column: String },

    #[error("invalid ticket payload: {0}")]
    InvalidTicket(String),

    #[cfg(feature = "datafusion")]
    #[error("datafusion error: {0}")]
    DataFusion(#[from] datafusion::error::DataFusionError),

    #[cfg(feature = "datafusion")]
    #[error("arrow error: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}
