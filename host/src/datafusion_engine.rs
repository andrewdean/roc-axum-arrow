//! Apache DataFusion 46 query engine for out-of-core Parquet scans, SQL-grade
//! filter/sort/limit execution, and KPI / VWAP / Notional aggregations (`mode=summary`).

use crate::catalog::{DataCatalog, QueryEnvelope};
use anyhow::{Context, Result};
use arrow_array::{Array, Float64Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use datafusion::{
    datasource::MemTable,
    functions_aggregate::expr_fn::{avg, count, max, min, sum},
    logical_expr::{Operator, binary_expr, col, lit},
    prelude::{ParquetReadOptions, SessionConfig, SessionContext, cast, lower},
};
use std::{path::PathBuf, sync::Arc};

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
        let cfg = SessionConfig::new().with_batch_size(65_536);
        SessionContext::new_with_config(cfg)
    }

    /// Registers `source` in a DataFusion `SessionContext` using:
    /// 1. Native out-of-core `register_parquet` when a `.parquet` file (or companion `.parquet`) exists,
    ///    enabling Parquet predicate pushdown, row-group pruning, and column projection;
    /// 2. Zero-copy `MemTable` backed by `DataCatalog`'s cached Arrow `RecordBatch`es otherwise.
    async fn register_source(
        &self,
        ctx: &SessionContext,
        catalog: &DataCatalog,
        source: &str,
    ) -> Result<Arc<Schema>> {
        if let Some(pq_path) = catalog.resolve_parquet_path(source)? {
            let path_str = pq_path
                .to_str()
                .with_context(|| format!("non-UTF8 parquet path: {}", pq_path.display()))?;
            ctx.register_parquet("dataset", path_str, ParquetReadOptions::default())
                .await
                .with_context(|| format!("DataFusion failed to register Parquet {}", pq_path.display()))?;
            let df = ctx.table("dataset").await?;
            return Ok(Arc::new(df.schema().as_arrow().clone()));
        }

        let cat = catalog.clone();
        let src = source.to_owned();
        let (schema, batches) =
            tokio::task::spawn_blocking(move || cat.cached_schema_and_batches(&src)).await??;
        let mem = MemTable::try_new(schema.clone(), vec![batches])?;
        ctx.register_table("dataset", Arc::new(mem))?;
        Ok(schema)
    }

    /// Executes Roc's generic Query IR (`predicates`, `gridQuery.filter`, `sort`, `limit`)
    /// directly inside Apache DataFusion (Parquet pushdown or zero-copy Arrow MemTable).
    pub async fn query_batches(
        &self,
        catalog: &DataCatalog,
        source: &str,
        filter_json: &str,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>)> {
        let ctx = self.new_context();
        let schema = self.register_source(&ctx, catalog, source).await?;
        let df = self.build_filtered_df(&ctx, &schema, filter_json, true).await?;
        let out_schema = Arc::new(df.schema().as_arrow().clone());
        let batches = df.collect().await?;
        Ok((out_schema, batches))
    }

    /// Computes KPI / VWAP / Notional summary metrics using Apache DataFusion's vectorized
    /// aggregate engine over the exact filtered (and optionally top-K limited) slice.
    pub async fn summarize_kpi(
        &self,
        catalog: &DataCatalog,
        source: &str,
        filter_json: &str,
        price_col: Option<&str>,
        qty_col: Option<&str>,
    ) -> Result<RecordBatch> {
        let ctx = self.new_context();
        let schema = self.register_source(&ctx, catalog, source).await?;
        let envelope: QueryEnvelope = parse_envelope(filter_json);
        let has_limit = envelope.limit.is_some_and(|l| l > 0);
        // Only apply sort when a row limit is active (otherwise sorting doesn't change aggregates).
        let df = self
            .build_filtered_df(&ctx, &schema, filter_json, has_limit)
            .await?;

        execute_kpi_aggregate(df, &schema, price_col, qty_col).await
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

    async fn build_filtered_df(
        &self,
        ctx: &SessionContext,
        schema: &Schema,
        filter_json: &str,
        apply_sort_and_limit: bool,
    ) -> Result<datafusion::prelude::DataFrame> {
        let envelope = parse_envelope(filter_json);
        let mut df = ctx.table("dataset").await?;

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
                    col(format!("\"{}\"", s.col)).sort(asc, false)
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

    #[allow(dead_code)]
    pub fn data_dir(&self) -> &std::path::Path {
        &self.data_dir
    }
}

fn parse_envelope(filter_json: &str) -> QueryEnvelope {
    if filter_json.trim().is_empty() {
        QueryEnvelope::default()
    } else {
        serde_json::from_str(filter_json).unwrap_or_default()
    }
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
        let qf = cast(col(format!("\"{q}\"")), DataType::Float64);
        agg_exprs.push(sum(qf).alias("total_qty"));
        Some(idx)
    } else {
        None
    };

    let primary_metric = valid_price.or(valid_qty);
    let metric_out_base = if let Some(m) = primary_metric {
        let idx = agg_exprs.len();
        let mf = cast(col(format!("\"{m}\"")), DataType::Float64);
        agg_exprs.push(avg(mf.clone()).alias("avg_val"));
        agg_exprs.push(min(mf.clone()).alias("min_val"));
        agg_exprs.push(max(mf).alias("max_val"));
        Some(idx)
    } else {
        None
    };

    let notional_out_idx = if let (Some(p), Some(q)) = (valid_price, valid_qty) {
        let idx = agg_exprs.len();
        let pf = cast(col(format!("\"{p}\"")), DataType::Float64);
        let qf = cast(col(format!("\"{q}\"")), DataType::Float64);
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
        | DataType::UInt64 => {
            let n: f64 = val.trim().parse().ok()?;
            let lhs = cast(c, DataType::Float64);
            numeric_op_expr(lhs, op, n)
        }
        DataType::Float32 | DataType::Float64 => {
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
    // Support compound AG Grid filters (`{ operator: "AND" | "OR", condition1, condition2 }`)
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

        // 1. Summarize Equity CSV via DataFusion MemTable
        let filter = r#"{"predicates":[{"col":"share_class","op":"eq","val":"PREFERRED"}]}"#;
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
        assert_eq!(row_count, 6);

        // 2. Export filtered slice to Parquet & query back out-of-core via DataFusion register_parquet!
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
        assert_eq!(total, 6);

        let _ = std::fs::remove_dir_all(&tmp_dir);
    }
}
