//! Shared pure functional domain types, validated newtypes, query IR ADTs,
//! typed errors, and DataFusion query execution helpers for `roc-axum-arrow`.

pub mod error;
#[cfg(feature = "datafusion")]
pub mod sql;
#[cfg(feature = "telemetry")]
pub mod telemetry;
pub mod types;

pub use error::{QueryError, SqlValidationError};
#[cfg(feature = "datafusion")]
pub use sql::{
    ClsApplied, DataFrameStage, Filtered, ReadOnlySql, ScopedSession, SqlKind, VerifiedPlan,
    aggregate_schema, apply_query_spec, compile_ag_grid_filter, compile_predicate_expr,
    ensure_readonly_logical_plan, execute_group_aggregate, execute_kpi_aggregate, extract_f64,
    extract_i64, infer_csv_schema_no_nulls, is_numeric_dtype, kpi_summary_schema,
    register_csv_safe, typed_col,
};
pub use types::{
    ACTION_UPLOAD_DATASET, AgGridCondition, AgGridFilter, BatchSize, CdcOp, ColumnName,
    ColumnSelector, DEFAULT_STREAM_CHUNK_SIZE, DatasetFormat, DatasetSource, FlightRpc,
    FlightTicketClaims, GroupRow, GridQueryPayload, JoinKind, JoinSpec, LogicalOp, MAX_PAGE_ROWS,
    MAX_STREAM_CHUNK_SIZE, MAX_UPLOAD_BYTES, PageRange, Predicate, PredicateOp, QuerySpec,
    ResolvedSource, RowLimit, SQL_WORKBENCH_DATASET, SortDir, SortSpec, SqlTableScope, TableAccess,
    TableAlias, cap_top_groups, decode_upload_action_body, encode_upload_action_body,
};
