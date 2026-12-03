//! Apache DataFusion 46 query engine for out-of-core Parquet scans, multi-table
//! joins, SQL-grade filter/sort/limit execution, group-by aggregation, and KPI /
//! VWAP / Notional summaries (`mode=summary`, `mode=aggregate`, `mode=paged`).

use crate::{
    authz::{SQL_LOGICAL_TABLES, SqlTableScope},
    catalog::{DataCatalog, QueryEnvelope},
};
use anyhow::{Context, Result};
use arrow_array::{Array, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use datafusion::{
    datasource::{MemTable, ViewTable},
    functions_aggregate::expr_fn::{avg, count, max, min, sum},
    logical_expr::{JoinType, Operator, binary_expr, col, lit},
    prelude::{ParquetReadOptions, SessionConfig, SessionContext, cast, lower},
};
use std::{collections::HashMap, path::PathBuf, sync::Arc};

/// Fixed 1-row Arrow schema returned by `mode=summary` (`<arrow-kpi>` island).
pub fn kpi_summary_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("row_count", DataType::Int64, false),
        Field::new("total_qty", DataType::Float64, false),
        Field::new("avg_val", DataType::Float64, false),
        Field::new("min_val", DataType::Float64, false),
        Field::new("max_val", DataType::Float64, false),
        Field::new("vwap", DataType::Float64, false),
        Field::new("notional", DataType::Float64, false),
    ]))
}

pub fn aggregate_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("group", DataType::Utf8, false),
        Field::new("count", DataType::Int64, false),
        Field::new("total", DataType::Float64, false),
    ]))
}

/// Returns true if the filter JSON requests a multi-table DataFusion join.
pub fn filter_has_join(filter_json: &str) -> bool {
    parse_envelope(filter_json).join.is_some()
}

#[derive(Clone)]
pub struct DataFusionEngine {
    data_dir: PathBuf,
}

impl DataFusionEngine {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
        }
    }

    fn new_context(&self) -> SessionContext {
        let mut cfg = SessionConfig::new()
            .with_batch_size(65_536)
            .with_information_schema(true);
        // Emit standard Arrow Utf8 (not Utf8View / IPC type 24) for full browser Arrow JS compatibility.
        cfg.options_mut().execution.parquet.schema_force_view_types = false;
        SessionContext::new_with_config(cfg)
    }

    async fn register_named_source(
        &self,
        ctx: &SessionContext,
        catalog: &DataCatalog,
        table_name: &str,
        source: &str,
    ) -> Result<Arc<Schema>> {
        if let Some(pq_path) = catalog.resolve_parquet_path(source)? {
            let path_str = pq_path
                .to_str()
                .with_context(|| format!("non-UTF8 parquet path: {}", pq_path.display()))?;
            ctx.register_parquet(table_name, path_str, ParquetReadOptions::default())
                .await
                .with_context(|| {
                    format!("DataFusion failed to register Parquet {}", pq_path.display())
                })?;
            let df = ctx.table(table_name).await?;
            return Ok(Arc::new(df.schema().as_arrow().clone()));
        }

        let cat = catalog.clone();
        let src = source.to_owned();
        let (schema, batches) =
            tokio::task::spawn_blocking(move || cat.cached_schema_and_batches(&src)).await??;
        let mem = MemTable::try_new(schema.clone(), vec![batches])?;
        ctx.register_table(table_name, Arc::new(mem))?;
        Ok(schema)
    }

    /// Builds a DataFrame for `source`, applying any declarative multi-table `join`
    /// first (dropping duplicate right join key columns cleanly so column names stay unique).
    async fn open_base_df(
        &self,
        ctx: &SessionContext,
        catalog: &DataCatalog,
        source: &str,
        envelope: &QueryEnvelope,
    ) -> Result<(datafusion::prelude::DataFrame, Arc<Schema>)> {
        let left_schema = self
            .register_named_source(ctx, catalog, "left_tbl", source)
            .await?;
        let left_df = ctx.table("left_tbl").await?;

        let Some(join_spec) = &envelope.join else {
            return Ok((left_df, left_schema));
        };

        let right_schema = self
            .register_named_source(ctx, catalog, "right_tbl", &join_spec.right_dataset)
            .await?;
        let mut right_df = ctx.table("right_tbl").await?;

        let join_type = match join_spec.join_type.as_deref() {
            Some("left") => JoinType::Left,
            _ => JoinType::Inner,
        };

        // Prefix colliding right-table columns (or drop right join key when identical to left key)
        // so downstream filters, sorts, and AG Grid columns have unambiguous names.
        let same_key_name = join_spec.left_key == join_spec.right_key;
        let right_key_alias = if same_key_name {
            format!("__r_{}", join_spec.right_key)
        } else {
            join_spec.right_key.clone()
        };

        if same_key_name {
            let right_exprs: Vec<datafusion::logical_expr::Expr> = right_schema
                .fields()
                .iter()
                .map(|f| {
                    let name = f.name();
                    if name == &join_spec.right_key {
                        typed_col(name).alias(&right_key_alias)
                    } else if left_schema.index_of(name).is_ok() {
                        typed_col(name).alias(format!("right_{name}"))
                    } else {
                        typed_col(name)
                    }
                })
                .collect();
            right_df = right_df.select(right_exprs)?;
        }

        let joined = left_df.join(
            right_df,
            join_type,
            &[join_spec.left_key.as_str()],
            &[right_key_alias.as_str()],
            None,
        )?;

        let final_df = if same_key_name {
            let keep: Vec<datafusion::logical_expr::Expr> = joined
                .schema()
                .fields()
                .iter()
                .filter(|f| f.name() != &right_key_alias)
                .map(|f| typed_col(f.name()))
                .collect();
            joined.select(keep)?
        } else {
            joined
        };

        let out_schema = Arc::new(final_df.schema().as_arrow().clone());
        Ok((final_df, out_schema))
    }

    /// Executes Roc's generic Query IR (`predicates`, `gridQuery.filter`, `join`, `sort`, `limit`)
    /// directly inside Apache DataFusion (Parquet pushdown or zero-copy Arrow MemTable).
    pub async fn query_batches(
        &self,
        catalog: &DataCatalog,
        source: &str,
        filter_json: &str,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>)> {
        let ctx = self.new_context();
        let envelope = parse_envelope(filter_json);
        let (base_df, schema) = self.open_base_df(&ctx, catalog, source, &envelope).await?;
        let df = apply_envelope_to_df(base_df, &schema, envelope, true)?;
        let out_schema = Arc::new(df.schema().as_arrow().clone());
        let batches = df.collect().await?;
        Ok((out_schema, batches))
    }

    /// Computes KPI / VWAP / Notional summary metrics using Apache DataFusion's vectorized
    /// aggregate engine over the exact filtered (and optionally joined / top-K limited) slice.
    pub async fn summarize_kpi(
        &self,
        catalog: &DataCatalog,
        source: &str,
        filter_json: &str,
        price_col: Option<&str>,
        qty_col: Option<&str>,
    ) -> Result<RecordBatch> {
        let ctx = self.new_context();
        let envelope = parse_envelope(filter_json);
        let has_limit = envelope.limit.is_some_and(|l| l > 0);
        let (base_df, schema) = self.open_base_df(&ctx, catalog, source, &envelope).await?;
        let df = apply_envelope_to_df(base_df, &schema, envelope, has_limit)?;
        execute_kpi_aggregate(df, &schema, price_col, qty_col).await
    }

    /// Computes group-by `(group: Utf8, count: Int64, total: Float64)` via DataFusion
    /// (used for joined queries and Parquet out-of-core group-by).
    pub async fn aggregate_by(
        &self,
        catalog: &DataCatalog,
        source: &str,
        filter_json: &str,
        group_by: &str,
        value_col: Option<&str>,
    ) -> Result<(Arc<Schema>, Option<RecordBatch>, usize)> {
        let ctx = self.new_context();
        let envelope = parse_envelope(filter_json);
        let has_limit = envelope.limit.is_some_and(|l| l > 0);
        let (base_df, schema) = self.open_base_df(&ctx, catalog, source, &envelope).await?;
        let df = apply_envelope_to_df(base_df, &schema, envelope, has_limit)?;
        execute_group_aggregate(df, &schema, group_by, value_col).await
    }

    /// Runs the exact same DataFusion KPI aggregation on an in-memory batch stream
    /// (used for `FLIGHT_ADDR` external Arrow Flight parity).
    pub async fn summarize_batches(
        &self,
        schema: Arc<Schema>,
        batches: Vec<RecordBatch>,
        price_col: Option<&str>,
        qty_col: Option<&str>,
    ) -> Result<RecordBatch> {
        let ctx = self.new_context();
        let mem = MemTable::try_new(schema.clone(), vec![batches])?;
        ctx.register_table("dataset", Arc::new(mem))?;
        let df = ctx.table("dataset").await?;
        execute_kpi_aggregate(df, &schema, price_col, qty_col).await
    }

    /// Runs group-by `(group, count, total)` on an in-memory batch stream
    /// (used for `FLIGHT_ADDR` `mode=aggregate` parity).
    pub async fn aggregate_batches(
        &self,
        schema: Arc<Schema>,
        batches: Vec<RecordBatch>,
        group_by: &str,
        value_col: Option<&str>,
    ) -> Result<(Arc<Schema>, Option<RecordBatch>, usize)> {
        let ctx = self.new_context();
        let mem = MemTable::try_new(schema.clone(), vec![batches])?;
        ctx.register_table("dataset", Arc::new(mem))?;
        let df = ctx.table("dataset").await?;
        execute_group_aggregate(df, &schema, group_by, value_col).await
    }

    #[allow(dead_code)]
    pub fn data_dir(&self) -> &std::path::Path {
        &self.data_dir
    }
}

pub const SQL_WORKBENCH_DATASET: &str = "__sql__";
const MAX_SQL_ROWS: usize = 50_000;

/// Strict read-only SQL validation guard: accepts a single `SELECT`, `WITH`, or
/// `EXPLAIN SELECT` / `EXPLAIN WITH` statement (stripping a single optional trailing semicolon)
/// and rejects empty/multi-statement/DDL/DML text.
pub fn validate_readonly_sql(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        anyhow::bail!("SQL query cannot be empty");
    }
    let without_trailing = trimmed.trim_end_matches(';').trim();
    if without_trailing.is_empty() {
        anyhow::bail!("SQL query cannot be empty");
    }
    if without_trailing.contains(';') {
        anyhow::bail!("Only a single read-only SQL statement is permitted");
    }
    // Skip leading `-- line comments` to inspect the first keyword.
    let mut rest = without_trailing;
    loop {
        let s = rest.trim_start();
        if let Some(after_dash) = s.strip_prefix("--") {
            rest = after_dash.split_once('\n').map_or("", |(_, tail)| tail);
            continue;
        }
        rest = s;
        break;
    }
    let first_word = rest
        .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    if first_word == "EXPLAIN" {
        let after_explain = rest[first_word.len()..].trim_start();
        let next_word = after_explain
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .next()
            .unwrap_or("")
            .to_ascii_uppercase();
        if next_word != "SELECT" && next_word != "WITH" {
            anyhow::bail!(
                "EXPLAIN only permits read-only SELECT / WITH queries (got '{next_word}')"
            );
        }
        return Ok(without_trailing.to_owned());
    }
    if first_word != "SELECT" && first_word != "WITH" {
        anyhow::bail!(
            "Only read-only SELECT / WITH / EXPLAIN queries are permitted (got '{first_word}')"
        );
    }
    Ok(without_trailing.to_owned())
}

fn ensure_readonly_logical_plan(plan: &datafusion::logical_expr::LogicalPlan) -> Result<()> {
    use datafusion::logical_expr::LogicalPlan;
    match plan {
        LogicalPlan::Dml(_)
        | LogicalPlan::Ddl(_)
        | LogicalPlan::Copy(_)
        | LogicalPlan::Statement(_) => {
            anyhow::bail!("Write/DDL SQL statements are strictly forbidden");
        }
        LogicalPlan::Explain(e) => {
            ensure_readonly_logical_plan(e.plan.as_ref())?;
        }
        LogicalPlan::Analyze(a) => {
            ensure_readonly_logical_plan(a.input.as_ref())?;
        }
        _ => {}
    }
    for child in plan.inputs() {
        ensure_readonly_logical_plan(child)?;
    }
    Ok(())
}

/// Extracts the raw SQL query from a `__sql__` ticket's filter JSON (`{"sql": "..."}`).
pub fn extract_sql_from_filter(filter_json: &str) -> Option<String> {
    let v: serde_json::Value = serde_json::from_str(filter_json).ok()?;
    v.get("sql")
        .and_then(|s| s.as_str())
        .map(str::to_owned)
}

impl DataFusionEngine {
    async fn register_sql_catalog_scoped(
        &self,
        ctx: &SessionContext,
        catalog: &DataCatalog,
        scopes: &HashMap<String, SqlTableScope>,
    ) -> Result<()> {
        let mut entries: Vec<(&String, &SqlTableScope)> = scopes.iter().collect();
        entries.sort_by(|a, b| a.0.cmp(b.0));

        for (alias, scope) in entries {
            if !scope.allowed {
                continue;
            }
            let source: &str = if !scope.source.is_empty() {
                scope.source.as_str()
            } else if let Some(&(_, default_src)) =
                SQL_LOGICAL_TABLES.iter().find(|&&(a, _)| a == alias.as_str())
            {
                default_src
            } else {
                continue;
            };
            if scope.predicates.is_empty() && scope.denied_columns.is_empty() {
                let _ = self.register_named_source(ctx, catalog, alias, source).await;
                continue;
            }

            // Register under a temporary raw name, wrap RLS predicates + CLS column projection
            // into a DataFusion `ViewTable`, register under `alias`, and deregister the raw table
            // so user SQL can never bypass Cedar RLS or CLS!
            let raw_name = format!("__raw_{alias}");
            let Ok(raw_schema) = self
                .register_named_source(ctx, catalog, &raw_name, source)
                .await
            else {
                continue;
            };
            let mut df = match ctx.table(&raw_name).await {
                Ok(d) => d,
                Err(_) => {
                    let _ = ctx.deregister_table(&raw_name);
                    continue;
                }
            };
            let mut filter_exprs = Vec::new();
            for p in &scope.predicates {
                if let Some(expr) = compile_predicate_expr(&raw_schema, &p.col, &p.op, &p.val) {
                    filter_exprs.push(expr);
                }
            }
            if let Some(combined) = filter_exprs.into_iter().reduce(|a, b| a.and(b)) {
                df = df.filter(combined)?;
            }
            if !scope.denied_columns.is_empty() {
                let keep_exprs: Vec<datafusion::logical_expr::Expr> = raw_schema
                    .fields()
                    .iter()
                    .filter(|f| !scope.denied_columns.iter().any(|d| d == f.name()))
                    .map(|f| typed_col(f.name()))
                    .collect();
                if keep_exprs.is_empty() {
                    let _ = ctx.deregister_table(&raw_name);
                    continue;
                }
                df = df.select(keep_exprs)?;
            }
            let view = ViewTable::try_new(df.into_unoptimized_plan(), None)?;
            let _ = ctx.deregister_table(&raw_name);
            ctx.register_table(alias.as_str(), Arc::new(view))?;
        }
        Ok(())
    }

    /// Executes a validated read-only SQL query across the logical catalog tables
    /// (`equities`, `accounts`, `trades`, `venues`), each scoped via Cedar RLS + CLS views,
    /// plus an optional Admin-only `audit_events` virtual table, capped at `MAX_SQL_ROWS`.
    pub async fn execute_readonly_sql(
        &self,
        catalog: &DataCatalog,
        raw_sql: &str,
        scopes: &HashMap<String, SqlTableScope>,
        audit_table: Option<(Arc<Schema>, RecordBatch)>,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>)> {
        let cleaned = validate_readonly_sql(raw_sql)?;
        let ctx = self.new_context();
        self.register_sql_catalog_scoped(&ctx, catalog, scopes)
            .await?;
        if let Some((audit_schema, audit_batch)) = audit_table {
            let mem = MemTable::try_new(audit_schema, vec![vec![audit_batch]])?;
            ctx.register_table("audit_events", Arc::new(mem))?;
        }
        let df = ctx.sql(&cleaned).await?;
        ensure_readonly_logical_plan(df.logical_plan())?;
        let is_explain = matches!(
            df.logical_plan(),
            datafusion::logical_expr::LogicalPlan::Explain(_)
        );
        let df = if is_explain {
            df
        } else {
            df.limit(0, Some(MAX_SQL_ROWS))?
        };
        let out_schema = Arc::new(df.schema().as_arrow().clone());
        let batches = df.collect().await?;
        Ok((out_schema, batches))
    }

    /// Summarizes a read-only SQL query result (row_count + timing) for `<arrow-kpi>`.
    pub async fn summarize_readonly_sql(
        &self,
        catalog: &DataCatalog,
        raw_sql: &str,
        scopes: &HashMap<String, SqlTableScope>,
        audit_table: Option<(Arc<Schema>, RecordBatch)>,
    ) -> Result<RecordBatch> {
        let (schema, batches) = self
            .execute_readonly_sql(catalog, raw_sql, scopes, audit_table)
            .await?;
        self.summarize_batches(schema, batches, None, None).await
    }

    /// Returns Cedar-scoped table & column schema metadata for `GET /api/schema`,
    /// strictly honoring per-table RLS visibility and CLS column redactions.
    pub async fn introspect_scoped_schema(
        &self,
        catalog: &DataCatalog,
        scopes: &HashMap<String, SqlTableScope>,
        audit_table: Option<(Arc<Schema>, RecordBatch)>,
    ) -> Result<Vec<serde_json::Value>> {
        let ctx = self.new_context();
        self.register_sql_catalog_scoped(&ctx, catalog, scopes)
            .await?;
        let has_audit = if let Some((audit_schema, audit_batch)) = audit_table {
            let mem = MemTable::try_new(audit_schema, vec![vec![audit_batch]])?;
            ctx.register_table("audit_events", Arc::new(mem))?;
            true
        } else {
            false
        };

        let mut tables = Vec::new();
        for &(alias, _) in SQL_LOGICAL_TABLES {
            let Some(scope) = scopes.get(alias) else {
                continue;
            };
            if !scope.allowed {
                continue;
            }
            let Ok(df) = ctx.table(alias).await else {
                continue;
            };
            let arrow_schema = df.schema().as_arrow();
            let cols: Vec<serde_json::Value> = arrow_schema
                .fields()
                .iter()
                .map(|f| {
                    serde_json::json!({
                        "name": f.name(),
                        "data_type": format!("{}", f.data_type()),
                        "nullable": f.is_nullable(),
                    })
                })
                .collect();
            tables.push(serde_json::json!({
                "name": alias,
                "rls_enforced": !scope.predicates.is_empty(),
                "cls_hidden_count": scope.denied_columns.len(),
                "columns": cols,
            }));
        }
        if has_audit && let Ok(df) = ctx.table("audit_events").await {
            let arrow_schema = df.schema().as_arrow();
            let cols: Vec<serde_json::Value> = arrow_schema
                .fields()
                .iter()
                .map(|f| {
                    serde_json::json!({
                        "name": f.name(),
                        "data_type": format!("{}", f.data_type()),
                        "nullable": f.is_nullable(),
                    })
                })
                .collect();
            tables.push(serde_json::json!({
                "name": "audit_events",
                "rls_enforced": false,
                "cls_hidden_count": 0,
                "columns": cols,
            }));
        }
        Ok(tables)
    }
}

fn parse_envelope(filter_json: &str) -> QueryEnvelope {
    if filter_json.trim().is_empty() {
        QueryEnvelope::default()
    } else {
        serde_json::from_str(filter_json).unwrap_or_default()
    }
}

fn apply_envelope_to_df(
    mut df: datafusion::prelude::DataFrame,
    schema: &Schema,
    envelope: QueryEnvelope,
    apply_sort_and_limit: bool,
) -> Result<datafusion::prelude::DataFrame> {
    let mut filter_exprs = Vec::new();
    for p in &envelope.predicates {
        if let Some(expr) = compile_predicate_expr(schema, &p.col, &p.op, &p.val) {
            filter_exprs.push(expr);
        }
    }

    let grid_query = envelope.grid_query.unwrap_or_default();
    for (col_name, spec) in &grid_query.filter {
        if let Some(expr) = compile_ag_grid_filter(schema, col_name, spec) {
            filter_exprs.push(expr);
        }
    }

    if let Some(combined) = filter_exprs.into_iter().reduce(|a, b| a.and(b)) {
        df = df.filter(combined)?;
    }

    if apply_sort_and_limit {
        let active_sort = if !grid_query.sort.is_empty() {
            grid_query.sort
        } else {
            envelope.default_sort
        };
        let sort_exprs: Vec<datafusion::logical_expr::SortExpr> = active_sort
            .iter()
            .filter(|s| schema.index_of(&s.col).is_ok())
            .map(|s| {
                let asc = !s.dir.eq_ignore_ascii_case("desc");
                typed_col(&s.col).sort(asc, false)
            })
            .collect();
        if !sort_exprs.is_empty() {
            df = df.sort(sort_exprs)?;
        }
        if let Some(lim) = envelope.limit.filter(|&l| l > 0) {
            df = df.limit(0, Some(lim))?;
        }
    }

    Ok(df)
}

fn is_numeric_dtype(dt: &DataType) -> bool {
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

async fn execute_group_aggregate(
    df: datafusion::prelude::DataFrame,
    schema: &Schema,
    group_by: &str,
    value_col: Option<&str>,
) -> Result<(Arc<Schema>, Option<RecordBatch>, usize)> {
    let agg_schema = aggregate_schema();
    let resolved_group = if group_by == "__auto__" {
        schema
            .fields()
            .iter()
            .find(|f| !is_numeric_dtype(f.data_type()))
            .or_else(|| schema.fields().first())
            .map(|f| f.name().as_str())
    } else if schema.index_of(group_by).is_ok() {
        Some(group_by)
    } else {
        None
    };
    let Some(resolved_group) = resolved_group else {
        return Ok((agg_schema, None, 0));
    };

    let g_expr = cast(typed_col(resolved_group), DataType::Utf8).alias("group");
    let valid_val = match value_col.map(str::trim).filter(|s| !s.is_empty()) {
        Some("__auto__") => schema
            .fields()
            .iter()
            .find(|f| f.name() != resolved_group && is_numeric_dtype(f.data_type()))
            .map(|f| f.name().as_str()),
        Some(v) if schema.index_of(v).is_ok() => Some(v),
        _ => None,
    };

    let mut aggs = vec![count(lit(1i64)).alias("count")];
    if let Some(v) = valid_val {
        aggs.push(sum(cast(typed_col(v), DataType::Float64)).alias("total"));
    }

    let batches = df.aggregate(vec![g_expr], aggs)?.collect().await?;
    let mut entries: Vec<(String, i64, f64)> = Vec::new();
    let mut total_rows = 0usize;

    for b in batches {
        for r in 0..b.num_rows() {
            let g = if b.column(0).is_null(r) {
                "(null)".to_owned()
            } else if let Some(sa) = b.column(0).as_any().downcast_ref::<StringArray>() {
                sa.value(r).to_owned()
            } else {
                "(other)".to_owned()
            };
            let c = extract_i64(b.column(1).as_ref(), r);
            let t = if valid_val.is_some() {
                extract_f64(b.column(2).as_ref(), r)
            } else {
                c as f64
            };
            total_rows += c.max(0) as usize;
            entries.push((g, c, t));
        }
    }

    if entries.is_empty() {
        return Ok((agg_schema, None, 0));
    }

    entries.sort_by(|a, b| {
        b.1.cmp(&a.1)
            .then_with(|| b.2.total_cmp(&a.2))
            .then_with(|| a.0.cmp(&b.0))
    });
    if entries.len() > 20 {
        let tail = entries.split_off(19);
        let tail_c: i64 = tail.iter().map(|e| e.1).sum();
        let tail_s: f64 = tail.iter().map(|e| e.2).sum();
        entries.push(("Other".to_owned(), tail_c, tail_s));
    }

    let groups = StringArray::from_iter_values(entries.iter().map(|e| e.0.as_str()));
    let counts = Int64Array::from_iter_values(entries.iter().map(|e| e.1));
    let totals = Float64Array::from_iter_values(entries.iter().map(|e| e.2));

    let out = RecordBatch::try_new(
        agg_schema.clone(),
        vec![Arc::new(groups), Arc::new(counts), Arc::new(totals)],
    )?;
    Ok((agg_schema, Some(out), total_rows))
}

async fn execute_kpi_aggregate(
    df: datafusion::prelude::DataFrame,
    schema: &Schema,
    price_col: Option<&str>,
    qty_col: Option<&str>,
) -> Result<RecordBatch> {
    let valid_price = price_col
        .map(str::trim)
        .filter(|s| !s.is_empty() && schema.index_of(s).is_ok());
    let valid_qty = qty_col
        .map(str::trim)
        .filter(|s| !s.is_empty() && schema.index_of(s).is_ok());

    let mut agg_exprs = vec![count(lit(1i64)).alias("row_count")];

    let qty_out_idx = if let Some(q) = valid_qty {
        let idx = agg_exprs.len();
        let qf = cast(typed_col(q), DataType::Float64);
        agg_exprs.push(sum(qf).alias("total_qty"));
        Some(idx)
    } else {
        None
    };

    let primary_metric = valid_price.or(valid_qty);
    let metric_out_base = if let Some(m) = primary_metric {
        let idx = agg_exprs.len();
        let mf = cast(typed_col(m), DataType::Float64);
        agg_exprs.push(avg(mf.clone()).alias("avg_val"));
        agg_exprs.push(min(mf.clone()).alias("min_val"));
        agg_exprs.push(max(mf).alias("max_val"));
        Some(idx)
    } else {
        None
    };

    let notional_out_idx = if let (Some(p), Some(q)) = (valid_price, valid_qty) {
        let idx = agg_exprs.len();
        let pf = cast(typed_col(p), DataType::Float64);
        let qf = cast(typed_col(q), DataType::Float64);
        let prod = binary_expr(pf, Operator::Multiply, qf);
        agg_exprs.push(sum(prod).alias("notional"));
        Some(idx)
    } else {
        None
    };

    let batches = df.aggregate(vec![], agg_exprs)?.collect().await?;
    let mut row_count = 0i64;
    let mut total_qty = 0.0f64;
    let mut avg_val = 0.0f64;
    let mut min_val = 0.0f64;
    let mut max_val = 0.0f64;
    let mut notional = 0.0f64;

    if let Some(b) = batches.first()
        && b.num_rows() > 0
    {
        row_count = extract_i64(b.column(0).as_ref(), 0);
        if let Some(i) = qty_out_idx {
            total_qty = extract_f64(b.column(i).as_ref(), 0);
        }
        if let Some(base) = metric_out_base {
            avg_val = extract_f64(b.column(base).as_ref(), 0);
            min_val = extract_f64(b.column(base + 1).as_ref(), 0);
            max_val = extract_f64(b.column(base + 2).as_ref(), 0);
        }
        if let Some(i) = notional_out_idx {
            notional = extract_f64(b.column(i).as_ref(), 0);
        }
    }

    let vwap = if total_qty > 0.0 && notional > 0.0 {
        notional / total_qty
    } else {
        0.0
    };

    let out = RecordBatch::try_new(
        kpi_summary_schema(),
        vec![
            Arc::new(Int64Array::from(vec![row_count])),
            Arc::new(Float64Array::from(vec![total_qty])),
            Arc::new(Float64Array::from(vec![avg_val])),
            Arc::new(Float64Array::from(vec![min_val])),
            Arc::new(Float64Array::from(vec![max_val])),
            Arc::new(Float64Array::from(vec![vwap])),
            Arc::new(Float64Array::from(vec![notional])),
        ],
    )?;
    Ok(out)
}

fn extract_i64(arr: &dyn Array, row: usize) -> i64 {
    if arr.is_null(row) {
        return 0;
    }
    if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
        a.value(row)
    } else {
        0
    }
}

fn extract_f64(arr: &dyn Array, row: usize) -> f64 {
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

fn typed_col(name: &str) -> datafusion::logical_expr::Expr {
    col(format!("\"{name}\""))
}

fn compile_predicate_expr(
    schema: &Schema,
    col_name: &str,
    op: &str,
    val: &str,
) -> Option<datafusion::logical_expr::Expr> {
    let idx = schema.index_of(col_name).ok()?;
    let dt = schema.field(idx).data_type();
    let c = typed_col(col_name);

    match op {
        "is_null" => return Some(c.is_null()),
        "is_not_null" => return Some(c.is_not_null()),
        "in" => {
            let lhs = lower(cast(c, DataType::Utf8));
            let items: Vec<datafusion::logical_expr::Expr> = val
                .split(',')
                .map(|s| s.trim().to_lowercase())
                .filter(|s| !s.is_empty())
                .map(lit)
                .collect();
            if items.is_empty() {
                return Some(lit(false));
            }
            return Some(lhs.in_list(items, false));
        }
        _ => {}
    }

    match dt {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64
        | DataType::Float32
        | DataType::Float64 => {
            let n: f64 = val.trim().parse().ok()?;
            let lhs = cast(c, DataType::Float64);
            numeric_op_expr(lhs, op, n)
        }
        DataType::Boolean => {
            let target = match val.trim().to_ascii_lowercase().as_str() {
                "true" | "1" | "yes" => true,
                "false" | "0" | "no" => false,
                _ => return None,
            };
            match op {
                "eq" | "equals" => Some(c.eq(lit(target))),
                "ne" | "notEqual" => Some(c.not_eq(lit(target))),
                _ => None,
            }
        }
        _ => {
            let lhs = lower(cast(c, DataType::Utf8));
            let needle = val.to_lowercase();
            match op {
                "eq" | "equals" => Some(lhs.eq(lit(needle))),
                "ne" | "notEqual" => Some(lhs.not_eq(lit(needle))),
                "contains" => Some(lhs.like(lit(format!("%{}%", escape_like(&needle))))),
                "notContains" => Some(lhs.not_like(lit(format!("%{}%", escape_like(&needle))))),
                "startsWith" => Some(lhs.like(lit(format!("{}%", escape_like(&needle))))),
                "endsWith" => Some(lhs.like(lit(format!("%{}", escape_like(&needle))))),
                _ => None,
            }
        }
    }
}

fn compile_ag_grid_filter(
    schema: &Schema,
    col_name: &str,
    spec: &serde_json::Value,
) -> Option<datafusion::logical_expr::Expr> {
    if let Some(op_str) = spec.get("operator").and_then(|v| v.as_str()) {
        let c1 = spec
            .get("condition1")
            .and_then(|s| compile_ag_grid_filter(schema, col_name, s));
        let c2 = spec
            .get("condition2")
            .and_then(|s| compile_ag_grid_filter(schema, col_name, s));
        return match (c1, c2) {
            (Some(a), Some(b)) => {
                if op_str.eq_ignore_ascii_case("OR") {
                    Some(a.or(b))
                } else {
                    Some(a.and(b))
                }
            }
            (Some(a), None) => Some(a),
            (None, Some(b)) => Some(b),
            (None, None) => None,
        };
    }

    let filter_type = spec.get("type").and_then(|v| v.as_str())?;
    let c = typed_col(col_name);
    if schema.index_of(col_name).is_err() {
        return None;
    }

    match filter_type {
        "blank" => return Some(c.is_null()),
        "notBlank" => return Some(c.is_not_null()),
        "inRange" => {
            let from = spec.get("filter").and_then(|v| v.as_f64())?;
            let to = spec.get("filterTo").and_then(|v| v.as_f64())?;
            let lhs = cast(c, DataType::Float64);
            return Some(lhs.clone().gt_eq(lit(from)).and(lhs.lt_eq(lit(to))));
        }
        _ => {}
    }

    let raw_val = spec.get("filter")?;
    let val_str = match raw_val {
        serde_json::Value::String(s) => s.clone(),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::Bool(b) => b.to_string(),
        _ => return None,
    };

    compile_predicate_expr(schema, col_name, filter_type, &val_str)
}

fn numeric_op_expr(
    lhs: datafusion::logical_expr::Expr,
    op: &str,
    n: f64,
) -> Option<datafusion::logical_expr::Expr> {
    match op {
        "eq" | "equals" => Some(lhs.eq(lit(n))),
        "ne" | "notEqual" => Some(lhs.not_eq(lit(n))),
        "lt" | "lessThan" => Some(lhs.lt(lit(n))),
        "lte" | "lessThanOrEqual" => Some(lhs.lt_eq(lit(n))),
        "gt" | "greaterThan" => Some(lhs.gt(lit(n))),
        "gte" | "greaterThanOrEqual" => Some(lhs.gt_eq(lit(n))),
        _ => None,
    }
}

fn escape_like(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('%', "\\%")
        .replace('_', "\\_")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn datafusion_summarizes_equities_and_supports_parquet_roundtrip() {
        let catalog = DataCatalog::new("..");
        let engine = DataFusionEngine::new("..");

        // 1. Summarize Equity CSV via DataFusion MemTable + IN predicate
        let filter = r#"{"predicates":[{"col":"share_class","op":"in","val":"PREFERRED,A"}]}"#;
        let kpi = engine
            .summarize_kpi(&catalog, "equity-000.csv", filter, None, Some("shares_outstanding"))
            .await
            .expect("datafusion kpi");
        assert_eq!(kpi.num_rows(), 1);
        let row_count = kpi
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(row_count, 10); // 6 PREFERRED + 4 Class A

        // 2. Group-by aggregation via DataFusion
        let (_, agg_opt, agg_total) = engine
            .aggregate_by(&catalog, "equity-000.csv", filter, "share_class", Some("shares_outstanding"))
            .await
            .expect("datafusion aggregate_by");
        assert_eq!(agg_total, 10);
        assert_eq!(agg_opt.unwrap().num_rows(), 2);

        // 3. Export filtered slice to Parquet & query back out-of-core via DataFusion register_parquet!
        let pq_bytes = catalog
            .export_filtered_parquet("equity-000.csv", filter)
            .expect("export parquet");
        assert!(!pq_bytes.is_empty());

        let tmp_dir = std::env::temp_dir().join(format!("roc_df_pq_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&tmp_dir);
        let pq_file = tmp_dir.join("pref-sample.parquet");
        std::fs::write(&pq_file, &pq_bytes).expect("write temp parquet");

        let pq_catalog = DataCatalog::new(&tmp_dir);
        let pq_engine = DataFusionEngine::new(&tmp_dir);
        let (_, batches) = pq_engine
            .query_batches(&pq_catalog, "pref-sample.parquet", "")
            .await
            .expect("query parquet with datafusion");
        let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total, 10);

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }

    #[tokio::test]
    async fn readonly_sql_workbench_executes_joins_and_rejects_writes() {
        assert!(validate_readonly_sql("DROP TABLE equities").is_err());
        assert!(validate_readonly_sql("DELETE FROM accounts").is_err());
        assert!(validate_readonly_sql("SELECT 1; DROP TABLE equities").is_err());
        assert!(validate_readonly_sql("   ").is_err());
        assert!(validate_readonly_sql("SELECT * FROM equities;").is_ok());

        let authz = crate::authz::CedarAuthorizer::load(None).expect("load cedar");
        let catalog = DataCatalog::new("..");
        let engine = DataFusionEngine::new("..");

        // 1. Admin: unscoped query across equities
        let admin_scopes = authz.sql_table_scopes("admin", "admin");
        let (schema, batches) = engine
            .execute_readonly_sql(
                &catalog,
                "SELECT share_class, COUNT(*) AS cnt FROM equities GROUP BY share_class ORDER BY cnt DESC",
                &admin_scopes,
                None,
            )
            .await
            .expect("readonly sql");
        assert!(schema.index_of("share_class").is_ok());
        assert!(schema.index_of("cnt").is_ok());
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert!(rows >= 2);

        // 2. EMEA Desk: scoped SQL views enforce BOTH Cedar RLS (EUR/GBP only) AND CLS (no external_account_number)!
        let emea_scopes = authz.sql_table_scopes("alice", "emea_desk");
        let (acct_schema, acct_batches) = engine
            .execute_readonly_sql(&catalog, "SELECT * FROM accounts", &emea_scopes, None)
            .await
            .expect("emea accounts sql");
        assert!(
            acct_schema.index_of("external_account_number").is_err(),
            "Cedar CLS must omit external_account_number from EMEA Desk SQL view"
        );
        let cur_idx = acct_schema.index_of("currency_code").unwrap();
        let mut acct_rows = 0usize;
        for b in &acct_batches {
            let col = b
                .column(cur_idx)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for i in 0..b.num_rows() {
                let c = col.value(i);
                assert!(
                    c == "EUR" || c == "GBP",
                    "Cedar RLS must restrict EMEA Desk SQL accounts to EUR/GBP, got {c}"
                );
                acct_rows += 1;
            }
        }
        assert!(acct_rows > 0, "expected EUR/GBP accounts for EMEA Desk");

        // Direct reference to CLS-denied column or internal raw table must fail cleanly!
        assert!(
            engine
                .execute_readonly_sql(
                    &catalog,
                    "SELECT external_account_number FROM accounts",
                    &emea_scopes,
                    None,
                )
                .await
                .is_err()
        );
        assert!(
            engine
                .execute_readonly_sql(&catalog, "SELECT * FROM __raw_accounts", &emea_scopes, None)
                .await
                .is_err()
        );

        // 3. Read-only EXPLAIN reveals pushed-down Cedar RLS filter & omits CLS column;
        //    EXPLAIN of write/DDL statements is rejected!
        assert!(validate_readonly_sql("EXPLAIN DROP TABLE equities").is_err());
        let (exp_schema, exp_batches) = engine
            .execute_readonly_sql(&catalog, "EXPLAIN SELECT * FROM accounts", &emea_scopes, None)
            .await
            .expect("readonly explain");
        assert!(exp_schema.index_of("plan_type").is_ok());
        assert!(exp_schema.index_of("plan").is_ok());
        let mut plan_text = String::new();
        for b in &exp_batches {
            let col = b
                .column(exp_schema.index_of("plan").unwrap())
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            for i in 0..b.num_rows() {
                plan_text.push_str(col.value(i));
                plan_text.push('\n');
            }
        }
        assert!(
            plan_text.contains("currency_code"),
            "EXPLAIN plan must show pushed-down Cedar RLS currency_code filter, got:\n{plan_text}"
        );
        assert!(
            !plan_text.contains("external_account_number"),
            "EXPLAIN projection must omit CLS-denied external_account_number"
        );

        // 4. Admin-only `audit_events` virtual SQL table works when registered & fails when omitted
        let _ = authz.authorize_principal("bob", "iex_trader", crate::authz::AuthzAction::Export, "trades-10m.csv", true);
        assert!(authz.can_view_audit("admin", "admin"));
        assert!(!authz.can_view_audit("alice", "emea_desk"));
        let audit_tbl = authz.audit_record_batch().ok();
        let (aud_schema, aud_batches) = engine
            .execute_readonly_sql(
                &catalog,
                "SELECT role, action, decision FROM audit_events",
                &admin_scopes,
                audit_tbl,
            )
            .await
            .expect("admin audit_events sql");
        assert!(aud_schema.index_of("decision").is_ok());
        assert_eq!(aud_batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert!(
            engine
                .execute_readonly_sql(&catalog, "SELECT * FROM audit_events", &emea_scopes, None)
                .await
                .is_err()
        );

        // 5. Cedar-scoped `information_schema.columns` & `introspect_scoped_schema` omit CLS columns!
        let (is_schema, is_batches) = engine
            .execute_readonly_sql(
                &catalog,
                "SELECT table_name, column_name FROM information_schema.columns WHERE table_name = 'accounts'",
                &emea_scopes,
                None,
            )
            .await
            .expect("emea information_schema");
        let col_idx = is_schema.index_of("column_name").unwrap();
        let mut emea_info_cols = Vec::new();
        for b in &is_batches {
            let arr = b.column(col_idx).as_any().downcast_ref::<StringArray>().unwrap();
            for i in 0..b.num_rows() {
                emea_info_cols.push(arr.value(i).to_owned());
            }
        }
        assert!(emea_info_cols.contains(&"currency_code".to_owned()));
        assert!(
            !emea_info_cols.contains(&"external_account_number".to_owned()),
            "information_schema.columns must hide CLS-denied column for EMEA Desk"
        );

        let emea_meta = engine
            .introspect_scoped_schema(&catalog, &emea_scopes, None)
            .await
            .expect("introspect emea schema");
        assert!(emea_meta.iter().all(|t| t["name"] != "audit_events"));
    }

    #[tokio::test]
    async fn dynamic_dropped_csv_is_queryable_by_admin_and_denied_by_cedar_for_emea() {
        let dir = std::env::temp_dir().join(format!(
            "roc-arrow-dyn-sql-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("positions.csv"),
            "symbol,qty\nAAPL,500\nNVDA,1200\n",
        )
        .unwrap();

        let catalog = DataCatalog::new(&dir);
        let engine = DataFusionEngine::new(&dir);
        let authz = crate::authz::CedarAuthorizer::load(None).unwrap();
        let tables = catalog.sql_logical_tables();
        assert!(tables.iter().any(|(a, s)| a == "positions" && s == "positions.csv"));

        // Admin can immediately query the newly dropped table with zero Rust changes!
        let admin_scopes = authz.sql_table_scopes_for_tables("admin", "admin", &tables);
        let (_, batches) = engine
            .execute_readonly_sql(
                &catalog,
                "SELECT symbol, qty FROM positions ORDER BY qty DESC",
                &admin_scopes,
                None,
            )
            .await
            .expect("admin dynamic table query");
        let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total, 2);

        // EMEA Desk fails closed on unknown datasets not explicitly permitted by Cedar!
        let emea_scopes = authz.sql_table_scopes_for_tables("alice", "emea_desk", &tables);
        assert!(
            engine
                .execute_readonly_sql(&catalog, "SELECT * FROM positions", &emea_scopes, None)
                .await
                .is_err(),
            "EMEA Desk must fail closed on unpermitted dropped CSV"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
