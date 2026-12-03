//! Shared Apache DataFusion SQL validation, compile-time security typestates
//! (`ReadOnlySql`, `ScopedSession`, `VerifiedPlan`, `DataFrameStage`),
//! predicate/filter expression compilation, and KPI/group-by execution.

use crate::{
    error::{QueryError, SqlValidationError},
    types::{
        AgGridCondition, AgGridFilter, ColumnName, ColumnSelector, GroupRow, Predicate,
        PredicateOp, QuerySpec, cap_top_groups,
    },
};
use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use datafusion::{
    functions_aggregate::expr_fn::{avg, count, max, min, sum},
    logical_expr::{Expr, LogicalPlan, Operator, binary_expr, col, lit},
    prelude::{CsvReadOptions, DataFrame, SessionContext, cast, lower},
    sql::sqlparser::{ast::Statement, dialect::PostgreSqlDialect, parser::Parser},
};
use std::{collections::HashMap, fs::File, marker::PhantomData, path::Path, sync::Arc};

// ---------------------------------------------------------------------------
// ReadOnlySql (AST-parsed at boundary via sqlparser)
// ---------------------------------------------------------------------------

/// Distinguishes a regular `SELECT`/`WITH` query from an `EXPLAIN` plan query.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum SqlKind {
    Query,
    Explain,
}

/// Validated single-statement read-only SQL query (`SELECT`, `WITH`, or
/// `EXPLAIN SELECT/WITH`), AST-parsed at construction time.
///
/// Inner fields are private; downstream DataFusion execution accepts `&ReadOnlySql`
/// knowing empty, multi-statement, and DDL/DML queries are impossible.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadOnlySql {
    sql: String,
    kind: SqlKind,
}

impl ReadOnlySql {
    pub fn parse(raw: &str) -> Result<Self, SqlValidationError> {
        let trimmed = raw.trim().trim_end_matches(';').trim();
        if trimmed.is_empty() {
            return Err(SqlValidationError::Empty);
        }

        let dialect = PostgreSqlDialect {};
        let stmts = Parser::parse_sql(&dialect, trimmed)
            .map_err(|e| SqlValidationError::Syntax(e.to_string()))?;

        match stmts.as_slice() {
            [] => Err(SqlValidationError::Empty),
            [stmt] => {
                let kind = match stmt {
                    Statement::Query(_) => SqlKind::Query,
                    Statement::Explain { statement, .. } => {
                        if matches!(statement.as_ref(), Statement::Query(_)) {
                            SqlKind::Explain
                        } else {
                            return Err(SqlValidationError::NonReadOnlyExplain);
                        }
                    }
                    _ => return Err(SqlValidationError::WriteOrDdlStatement),
                };
                Ok(Self {
                    sql: trimmed.to_owned(),
                    kind,
                })
            }
            many => Err(SqlValidationError::MultipleStatements { count: many.len() }),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.sql
    }

    pub const fn kind(&self) -> SqlKind {
        self.kind
    }

    pub const fn is_explain(&self) -> bool {
        matches!(self.kind, SqlKind::Explain)
    }
}

// ---------------------------------------------------------------------------
// Compile-Time SQL & CLS Security Typestates
// ---------------------------------------------------------------------------

/// A DataFusion [`SessionContext`] that has been registered exclusively with
/// Cedar RLS+CLS-scoped views. Only constructible via [`ScopedSession::from_registered`].
pub struct ScopedSession {
    ctx: SessionContext,
}

impl ScopedSession {
    /// Wraps a `SessionContext` after all Cedar RLS+CLS views have been registered.
    pub fn from_registered(ctx: SessionContext) -> Self {
        Self { ctx }
    }

    pub fn context(&self) -> &SessionContext {
        &self.ctx
    }

    /// Plans a validated [`ReadOnlySql`] query and recursively verifies the
    /// resulting [`LogicalPlan`] contains zero DDL/DML/Copy nodes before
    /// returning a [`VerifiedPlan`].
    pub async fn plan(&self, query: &ReadOnlySql) -> Result<VerifiedPlan, QueryError> {
        let df = self.ctx.sql(query.as_str()).await?;
        ensure_readonly_logical_plan(df.logical_plan())?;
        Ok(VerifiedPlan {
            df,
            kind: query.kind(),
        })
    }
}

/// A DataFusion [`DataFrame`] whose logical plan has been recursively verified
/// to contain zero DDL/DML/Copy statements inside a [`ScopedSession`].
pub struct VerifiedPlan {
    df: DataFrame,
    kind: SqlKind,
}

impl VerifiedPlan {
    pub const fn kind(&self) -> SqlKind {
        self.kind
    }

    pub const fn is_explain(&self) -> bool {
        matches!(self.kind, SqlKind::Explain)
    }

    pub fn arrow_schema(&self) -> Arc<Schema> {
        Arc::new(self.df.schema().as_arrow().clone())
    }

    pub fn into_dataframe(self) -> DataFrame {
        self.df
    }

    pub async fn collect_limited(self, max_rows: usize) -> Result<Vec<RecordBatch>, QueryError> {
        let df = if self.is_explain() {
            self.df
        } else {
            self.df.limit(0, Some(max_rows))?
        };
        Ok(df.collect().await?)
    }
}

/// Typestate marker: `DataFrame` has filters/sorts applied, CLS not yet enforced.
pub struct Filtered;
/// Typestate marker: `DataFrame` has Cedar CLS `denied_columns` projected out.
pub struct ClsApplied;

/// Two-state `DataFrame` wrapper enforcing that Cedar Column-Level Security
/// (`denied_columns`) is stripped *before* any RPC (`stream`, `page`, `summary`,
/// `aggregate`) materializes rows or aggregates.
pub struct DataFrameStage<S> {
    df: DataFrame,
    _state: PhantomData<S>,
}

impl DataFrameStage<Filtered> {
    pub fn new(df: DataFrame) -> Self {
        Self {
            df,
            _state: PhantomData,
        }
    }

    /// Strips Cedar CLS-denied columns from the DataFrame projection, transitioning
    /// into [`DataFrameStage<ClsApplied>`].
    pub fn enforce_cls(self, denied_columns: &[String]) -> Result<DataFrameStage<ClsApplied>, QueryError> {
        if denied_columns.is_empty() {
            return Ok(DataFrameStage {
                df: self.df,
                _state: PhantomData,
            });
        }
        let keep_exprs: Vec<Expr> = self
            .df
            .schema()
            .fields()
            .iter()
            .filter(|f| !denied_columns.iter().any(|d| d.eq_ignore_ascii_case(f.name())))
            .map(|f| typed_col(f.name()))
            .collect();
        let projected = if keep_exprs.len() == self.df.schema().fields().len() {
            self.df
        } else {
            self.df.select(keep_exprs)?
        };
        Ok(DataFrameStage {
            df: projected,
            _state: PhantomData,
        })
    }
}

impl DataFrameStage<ClsApplied> {
    pub fn arrow_schema(&self) -> Arc<Schema> {
        Arc::new(self.df.schema().as_arrow().clone())
    }

    pub fn into_dataframe(self) -> DataFrame {
        self.df
    }
}

// ---------------------------------------------------------------------------
// Shared Logical Plan Guard & Canonical Arrow Schemas
// ---------------------------------------------------------------------------

/// Recursively walks a DataFusion [`LogicalPlan`] and rejects any write, DDL,
/// `COPY`, or statement node.
pub fn ensure_readonly_logical_plan(plan: &LogicalPlan) -> Result<(), QueryError> {
    match plan {
        LogicalPlan::Dml(_)
        | LogicalPlan::Ddl(_)
        | LogicalPlan::Copy(_)
        | LogicalPlan::Statement(_) => return Err(QueryError::ForbiddenSql),
        LogicalPlan::Explain(e) => ensure_readonly_logical_plan(e.plan.as_ref())?,
        LogicalPlan::Analyze(a) => ensure_readonly_logical_plan(a.input.as_ref())?,
        _ => {}
    }
    for child in plan.inputs() {
        ensure_readonly_logical_plan(child)?;
    }
    Ok(())
}

/// Canonical 1-row Arrow schema returned by `mode=summary` (`<arrow-kpi>` island).
///
/// Unified across `host` and `flight-server` (fixing `avg_val`/`min_val`/`max_val`
/// vs `avg`/`min`/`max` schema drift).
pub fn kpi_summary_schema(metadata: Option<HashMap<String, String>>) -> Arc<Schema> {
    let fields = vec![
        Field::new("row_count", DataType::Int64, false),
        Field::new("total_qty", DataType::Float64, false),
        Field::new("avg_val", DataType::Float64, false),
        Field::new("min_val", DataType::Float64, false),
        Field::new("max_val", DataType::Float64, false),
        Field::new("vwap", DataType::Float64, false),
        Field::new("notional", DataType::Float64, false),
    ];
    match metadata {
        Some(meta) => Arc::new(Schema::new_with_metadata(fields, meta)),
        None => Arc::new(Schema::new(fields)),
    }
}

/// Canonical 3-column Arrow schema returned by `mode=aggregate` (`<arrow-chart>` island).
pub fn aggregate_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("group", DataType::Utf8, false),
        Field::new("count", DataType::Int64, false),
        Field::new("total", DataType::Float64, false),
    ]))
}

// ---------------------------------------------------------------------------
// Shared Expression Compilation (Single Source of Truth)
// ---------------------------------------------------------------------------

/// Safely quotes a column identifier for DataFusion expressions.
pub fn typed_col(name: &str) -> Expr {
    col(ColumnName::new(name).to_quoted_ident())
}

pub fn is_numeric_dtype(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal128(_, _)
    )
}

/// Compiles a typed [`Predicate`] into a DataFusion [`Expr`].
pub fn compile_predicate_expr(schema: &Schema, pred: &Predicate) -> Option<Expr> {
    let idx = schema.index_of(&pred.col).ok()?;
    let dt = schema.field(idx).data_type();
    let c = typed_col(&pred.col);

    match pred.op {
        PredicateOp::IsNull => return Some(c.is_null()),
        PredicateOp::IsNotNull => return Some(c.is_not_null()),
        PredicateOp::In => {
            let lhs = lower(cast(c, DataType::Utf8));
            let items: Vec<Expr> = pred
                .val
                .split(',')
                .map(|s| s.trim().to_lowercase())
                .filter(|s| !s.is_empty())
                .map(lit)
                .collect();
            return Some(if items.is_empty() {
                lit(false)
            } else {
                lhs.in_list(items, false)
            });
        }
        _ => {}
    }

    match dt {
        dt if is_numeric_dtype(dt) => {
            let n: f64 = pred.val.trim().parse().ok()?;
            numeric_op_expr(cast(c, DataType::Float64), pred.op, n)
        }
        DataType::Boolean => {
            let target = match pred.val.trim().to_ascii_lowercase().as_str() {
                "true" | "1" | "yes" => true,
                "false" | "0" | "no" => false,
                _ => return None,
            };
            match pred.op {
                PredicateOp::Eq => Some(c.eq(lit(target))),
                PredicateOp::Ne => Some(c.not_eq(lit(target))),
                _ => None,
            }
        }
        _ => {
            let lhs = lower(cast(c, DataType::Utf8));
            let needle = pred.val.to_lowercase();
            match pred.op {
                PredicateOp::Eq => Some(lhs.eq(lit(needle))),
                PredicateOp::Ne => Some(lhs.not_eq(lit(needle))),
                PredicateOp::Contains => Some(lhs.like(lit(format!("%{}%", escape_like(&needle))))),
                PredicateOp::NotContains => {
                    Some(lhs.not_like(lit(format!("%{}%", escape_like(&needle)))))
                }
                PredicateOp::StartsWith => {
                    Some(lhs.like(lit(format!("{}%", escape_like(&needle)))))
                }
                PredicateOp::EndsWith => Some(lhs.like(lit(format!("%{}", escape_like(&needle))))),
                _ => None,
            }
        }
    }
}

/// Compiles a parsed [`AgGridFilter`] AST into a DataFusion [`Expr`].
pub fn compile_ag_grid_filter(schema: &Schema, col_name: &str, filter: &AgGridFilter) -> Option<Expr> {
    if schema.index_of(col_name).is_err() {
        return None;
    }
    match filter {
        AgGridFilter::Compound {
            op,
            condition1,
            condition2,
        } => {
            let c1 = compile_ag_grid_filter(schema, col_name, condition1);
            let c2 = compile_ag_grid_filter(schema, col_name, condition2);
            match (c1, c2) {
                (Some(a), Some(b)) => Some(match op {
                    crate::types::LogicalOp::Or => a.or(b),
                    crate::types::LogicalOp::And => a.and(b),
                }),
                (Some(a), None) => Some(a),
                (None, Some(b)) => Some(b),
                (None, None) => None,
            }
        }
        AgGridFilter::Condition(cond) => {
            let c = typed_col(col_name);
            match cond {
                AgGridCondition::IsNull => Some(c.is_null()),
                AgGridCondition::IsNotNull => Some(c.is_not_null()),
                AgGridCondition::InRange { from, to } => {
                    let lhs = cast(c, DataType::Float64);
                    Some(lhs.clone().gt_eq(lit(*from)).and(lhs.lt_eq(lit(*to))))
                }
                AgGridCondition::Predicate { op, val } => compile_predicate_expr(
                    schema,
                    &Predicate {
                        col: col_name.to_owned(),
                        op: *op,
                        val: val.clone(),
                    },
                ),
            }
        }
    }
}

/// Combines all domain predicates and AG Grid column filters from a [`QuerySpec`]
/// into a single conjunctive filter on `df`, plus optional sort and row limit.
pub fn apply_query_spec(df: DataFrame, spec: &QuerySpec) -> Result<DataFrame, QueryError> {
    let arrow_schema = df.schema().as_arrow().clone();
    let combined_filter = spec
        .predicates
        .iter()
        .filter_map(|p| compile_predicate_expr(&arrow_schema, p))
        .chain(
            spec.grid_filters()
                .filter_map(|(c, f)| compile_ag_grid_filter(&arrow_schema, c, &f)),
        )
        .reduce(Expr::and);

    let df = match combined_filter {
        Some(expr) => df.filter(expr)?,
        None => df,
    };

    let sort_exprs: Vec<datafusion::logical_expr::SortExpr> = spec
        .effective_sort()
        .iter()
        .filter(|s| arrow_schema.index_of(&s.col).is_ok())
        .map(|s| typed_col(&s.col).sort(!s.dir.is_desc(), false))
        .collect();

    let df = if sort_exprs.is_empty() {
        df
    } else {
        df.sort(sort_exprs)?
    };

    let df = match spec.limit {
        Some(lim) => df.limit(0, Some(lim.get()))?,
        None => df,
    };

    Ok(df)
}

fn numeric_op_expr(lhs: Expr, op: PredicateOp, n: f64) -> Option<Expr> {
    match op {
        PredicateOp::Eq => Some(lhs.eq(lit(n))),
        PredicateOp::Ne => Some(lhs.not_eq(lit(n))),
        PredicateOp::Lt => Some(lhs.lt(lit(n))),
        PredicateOp::Lte => Some(lhs.lt_eq(lit(n))),
        PredicateOp::Gt => Some(lhs.gt(lit(n))),
        PredicateOp::Gte => Some(lhs.gt_eq(lit(n))),
        _ => None,
    }
}

fn escape_like(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

// ---------------------------------------------------------------------------
// Shared Group-By & KPI Summary Execution (Fixes Drifts B1 & B2)
// ---------------------------------------------------------------------------

/// Executes a DataFusion group-by aggregation supporting [`ColumnSelector::Auto`]
/// and deterministic Top-19 + `"Other"` rollup.
pub async fn execute_group_aggregate(
    df: DataFrame,
    schema: &Schema,
    group_by: &ColumnSelector,
    value_col: Option<&ColumnSelector>,
) -> Result<(Arc<Schema>, Option<RecordBatch>, usize), QueryError> {
    let agg_schema = aggregate_schema();
    let resolved_group = match group_by {
        ColumnSelector::Auto => schema
            .fields()
            .iter()
            .find(|f| !is_numeric_dtype(f.data_type()))
            .or_else(|| schema.fields().first())
            .map(|f| f.name().as_str()),
        ColumnSelector::Named(name) if schema.index_of(name.as_str()).is_ok() => {
            Some(name.as_str())
        }
        ColumnSelector::Named(_) => None,
    };
    let Some(resolved_group) = resolved_group else {
        return Ok((agg_schema, None, 0));
    };

    let g_expr = cast(typed_col(resolved_group), DataType::Utf8).alias("group");
    let valid_val = match value_col {
        Some(ColumnSelector::Auto) => schema
            .fields()
            .iter()
            .find(|f| f.name() != resolved_group && is_numeric_dtype(f.data_type()))
            .map(|f| f.name().as_str()),
        Some(ColumnSelector::Named(v)) if schema.index_of(v.as_str()).is_ok() => Some(v.as_str()),
        _ => None,
    };

    let aggs: Vec<Expr> = std::iter::once(count(lit(1i64)).alias("count"))
        .chain(valid_val.map(|v| sum(cast(typed_col(v), DataType::Float64)).alias("total")))
        .collect();

    let batches = df.aggregate(vec![g_expr], aggs)?.collect().await?;
    let entries: Vec<GroupRow> = batches
        .iter()
        .flat_map(|b| {
            (0..b.num_rows()).map(move |r| {
                let group = if b.column(0).is_null(r) {
                    "(null)".to_owned()
                } else if let Some(sa) = b.column(0).as_any().downcast_ref::<StringArray>() {
                    sa.value(r).to_owned()
                } else {
                    "(other)".to_owned()
                };
                let c = extract_i64(b.column(1).as_ref(), r);
                let total = if valid_val.is_some() {
                    extract_f64(b.column(2).as_ref(), r)
                } else {
                    c as f64
                };
                GroupRow {
                    group,
                    count: c,
                    total,
                }
            })
        })
        .collect();

    if entries.is_empty() {
        return Ok((agg_schema, None, 0));
    }

    let total_rows: usize = entries.iter().map(|e| e.count.max(0) as usize).sum();
    let entries = cap_top_groups(entries, 20);

    let groups = StringArray::from_iter_values(entries.iter().map(|e| e.group.as_str()));
    let counts = Int64Array::from_iter_values(entries.iter().map(|e| e.count));
    let totals = Float64Array::from_iter_values(entries.iter().map(|e| e.total));

    let out = RecordBatch::try_new(
        agg_schema.clone(),
        vec![Arc::new(groups), Arc::new(counts), Arc::new(totals)],
    )?;
    Ok((agg_schema, Some(out), total_rows))
}

#[derive(Default)]
struct KpiValues {
    row_count: i64,
    total_qty: f64,
    avg_val: f64,
    min_val: f64,
    max_val: f64,
    notional: f64,
}

/// Executes a DataFusion single-row KPI / VWAP / Notional summary aggregation.
pub async fn execute_kpi_aggregate(
    df: DataFrame,
    schema: &Schema,
    price_col: Option<&str>,
    qty_col: Option<&str>,
    schema_metadata: Option<HashMap<String, String>>,
) -> Result<RecordBatch, QueryError> {
    let valid_price = price_col
        .map(str::trim)
        .filter(|s| !s.is_empty() && schema.index_of(s).is_ok());
    let valid_qty = qty_col
        .map(str::trim)
        .filter(|s| !s.is_empty() && schema.index_of(s).is_ok());

    let mut agg_exprs = vec![count(lit(1i64)).alias("row_count")];

    let qty_out_idx = valid_qty.map(|q| {
        let idx = agg_exprs.len();
        agg_exprs.push(sum(cast(typed_col(q), DataType::Float64)).alias("total_qty"));
        idx
    });

    let metric_out_base = valid_price.or(valid_qty).map(|m| {
        let idx = agg_exprs.len();
        let mf = cast(typed_col(m), DataType::Float64);
        agg_exprs.push(avg(mf.clone()).alias("avg_val"));
        agg_exprs.push(min(mf.clone()).alias("min_val"));
        agg_exprs.push(max(mf).alias("max_val"));
        idx
    });

    let notional_out_idx = match (valid_price, valid_qty) {
        (Some(p), Some(q)) => {
            let idx = agg_exprs.len();
            let prod = binary_expr(
                cast(typed_col(p), DataType::Float64),
                Operator::Multiply,
                cast(typed_col(q), DataType::Float64),
            );
            agg_exprs.push(sum(prod).alias("notional"));
            Some(idx)
        }
        _ => None,
    };

    let batches = df.aggregate(vec![], agg_exprs)?.collect().await?;
    let kpi = batches
        .first()
        .filter(|b| b.num_rows() > 0)
        .map(|b| KpiValues {
            row_count: extract_i64(b.column(0).as_ref(), 0),
            total_qty: qty_out_idx.map_or(0.0, |i| extract_f64(b.column(i).as_ref(), 0)),
            avg_val: metric_out_base.map_or(0.0, |i| extract_f64(b.column(i).as_ref(), 0)),
            min_val: metric_out_base.map_or(0.0, |i| extract_f64(b.column(i + 1).as_ref(), 0)),
            max_val: metric_out_base.map_or(0.0, |i| extract_f64(b.column(i + 2).as_ref(), 0)),
            notional: notional_out_idx.map_or(0.0, |i| extract_f64(b.column(i).as_ref(), 0)),
        })
        .unwrap_or_default();

    let vwap = if kpi.total_qty > 0.0 && kpi.notional > 0.0 {
        kpi.notional / kpi.total_qty
    } else {
        0.0
    };

    Ok(RecordBatch::try_new(
        kpi_summary_schema(schema_metadata),
        vec![
            Arc::new(Int64Array::from(vec![kpi.row_count])),
            Arc::new(Float64Array::from(vec![kpi.total_qty])),
            Arc::new(Float64Array::from(vec![kpi.avg_val])),
            Arc::new(Float64Array::from(vec![kpi.min_val])),
            Arc::new(Float64Array::from(vec![kpi.max_val])),
            Arc::new(Float64Array::from(vec![vwap])),
            Arc::new(Float64Array::from(vec![kpi.notional])),
        ],
    )?)
}

/// Infers a CSV schema and upgrades all-null columns (`DataType::Null`) to `Utf8`
/// so Arrow IPC / DataFusion never hit unsupported Null-type projections.
pub fn infer_csv_schema_no_nulls(path: &Path) -> Result<Schema, QueryError> {
    let mut file = File::open(path)?;
    let (inferred, _) = arrow_csv::reader::Format::default()
        .with_header(true)
        .infer_schema(&mut file, Some(2_048))?;
    let fields: Vec<Field> = inferred
        .fields()
        .iter()
        .map(|f| match f.data_type() {
            DataType::Null => Field::new(f.name(), DataType::Utf8, true),
            _ => f.as_ref().clone(),
        })
        .collect();
    Ok(Schema::new(fields))
}

/// Registers a CSV file with null-to-Utf8 schema coercion in `ctx`.
pub async fn register_csv_safe(
    ctx: &SessionContext,
    table_name: &str,
    path: &Path,
) -> Result<(), QueryError> {
    let schema = infer_csv_schema_no_nulls(path)?;
    let opts = CsvReadOptions::new().has_header(true).schema(&schema);
    ctx.register_csv(table_name, &path.to_string_lossy(), opts)
        .await?;
    Ok(())
}

pub fn extract_i64(arr: &dyn Array, row: usize) -> i64 {
    if arr.is_null(row) {
        return 0;
    }
    arr.as_any()
        .downcast_ref::<Int64Array>()
        .map_or(0, |a| a.value(row))
}

pub fn extract_f64(arr: &dyn Array, row: usize) -> f64 {
    if arr.is_null(row) {
        return 0.0;
    }
    if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
        let v = a.value(row);
        if v.is_finite() { v } else { 0.0 }
    } else if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
        a.value(row) as f64
    } else {
        0.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn readonly_sql_parses_select_with_explain_and_semicolon_in_string() {
        let q1 = ReadOnlySql::parse("SELECT 'a;b' AS s FROM venues;").unwrap();
        assert_eq!(q1.kind(), SqlKind::Query);
        assert_eq!(q1.as_str(), "SELECT 'a;b' AS s FROM venues");

        let q2 = ReadOnlySql::parse("/* comment */ WITH x AS (SELECT 1) SELECT * FROM x").unwrap();
        assert_eq!(q2.kind(), SqlKind::Query);

        let q3 = ReadOnlySql::parse("EXPLAIN SELECT * FROM accounts").unwrap();
        assert!(q3.is_explain());
    }

    #[test]
    fn readonly_sql_rejects_writes_ddl_and_multi_statements() {
        assert!(matches!(
            ReadOnlySql::parse(""),
            Err(SqlValidationError::Empty)
        ));
        assert!(matches!(
            ReadOnlySql::parse("DROP TABLE trades"),
            Err(SqlValidationError::WriteOrDdlStatement)
        ));
        assert!(matches!(
            ReadOnlySql::parse("EXPLAIN DELETE FROM trades"),
            Err(SqlValidationError::NonReadOnlyExplain)
        ));
        assert!(matches!(
            ReadOnlySql::parse("SELECT 1; SELECT 2"),
            Err(SqlValidationError::MultipleStatements { count: 2 })
        ));
    }

    #[tokio::test]
    async fn dataframe_stage_enforces_cls_before_aggregate() {
        let ctx = SessionContext::new();
        let schema = Arc::new(Schema::new(vec![
            Field::new("venue", DataType::Utf8, false),
            Field::new("fee_bps", DataType::Float64, false),
            Field::new("quantity", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(StringArray::from(vec!["IEX", "NYSE"])),
                Arc::new(Float64Array::from(vec![0.5, 1.2])),
                Arc::new(Int64Array::from(vec![100, 200])),
            ],
        )
        .unwrap();
        let df = ctx.read_batch(batch).unwrap();
        let stage = DataFrameStage::new(df)
            .enforce_cls(&["fee_bps".to_owned()])
            .unwrap();
        let out_schema = stage.arrow_schema();
        assert!(out_schema.index_of("fee_bps").is_err());
        assert!(out_schema.index_of("venue").is_ok());

        // Attempting to aggregate on CLS-denied column fails gracefully (no leakage)
        let (_, agg, _) = execute_group_aggregate(
            stage.into_dataframe(),
            &out_schema,
            &ColumnSelector::Named(ColumnName::new("fee_bps")),
            None,
        )
        .await
        .unwrap();
        assert!(agg.is_none());
    }
}
