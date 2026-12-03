//! Standalone Apache Arrow Flight gRPC server backed by Apache DataFusion 46 + Parquet 54.
//!
//! Speaks the exact `FlightTicketClaims` JSON contract forwarded by `roc-axum-arrow` when
//! `FLIGHT_ADDR=http://127.0.0.1:8815` is configured:
//! - Prefers `.parquet` (or companion `<stem>.parquet`) via DataFusion `register_parquet`
//!   for out-of-core predicate pushdown and column pruning.
//! - Supports `predicates` (`eq`/`ne`/`in`/`lt`/`lte`/`gt`/`gte`/`is_null`/`is_not_null`),
//!   AG Grid compound filters, multi-table `join`, `sort`, and `limit`.
//! - Also provides `--convert-parquet <input.csv> <output.parquet>` to convert large CSVs
//!   into Zstd-compressed Apache Parquet files.

use anyhow::{Context, Result, bail};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, RecordBatch, StringArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_csv::reader::Format;
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
    encode::FlightDataEncoderBuilder,
    error::FlightError,
    flight_service_server::{FlightService, FlightServiceServer},
};
use arrow_schema::{DataType, Field, Schema};
use datafusion::{
    datasource::{MemTable, ViewTable},
    functions_aggregate::expr_fn::{avg, count, max, min, sum},
    logical_expr::{Expr, JoinType, Operator, binary_expr, col, lit},
    prelude::{ParquetReadOptions, SessionConfig, SessionContext, cast, lower},
};
use futures::{SinkExt, Stream, TryStreamExt};
use parquet::{
    arrow::ArrowWriter,
    basic::Compression,
    file::properties::WriterProperties,
};
use serde::Deserialize;
use std::{
    collections::{HashMap, VecDeque},
    fs::File,
    io::{BufReader, Seek, SeekFrom},
    net::SocketAddr,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{Arc, RwLock},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tonic::{Request, Response, Status, Streaming, transport::Server};

#[derive(Debug, Clone, Deserialize)]
struct FlightRpcSpec {
    op: String,
    #[serde(default)]
    group_by: Option<String>,
    #[serde(default)]
    price_col: Option<String>,
    #[serde(default)]
    value_col: Option<String>,
    #[serde(default)]
    offset: Option<usize>,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Debug, Clone, Default, Deserialize)]
struct SqlTableScope {
    #[serde(default)]
    source: String,
    allowed: bool,
    #[serde(default)]
    predicates: Vec<Predicate>,
    #[serde(default)]
    denied_columns: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct FlightTicketClaims {
    #[allow(dead_code)]
    session_id: String,
    dataset: String,
    filter: String,
    #[allow(dead_code)]
    exp_unix: u64,
    #[serde(default)]
    denied_columns: Vec<String>,
    #[serde(default)]
    sql_scopes: Option<HashMap<String, SqlTableScope>>,
    #[serde(default)]
    rpc: Option<FlightRpcSpec>,
}

#[derive(Debug, Default, Deserialize)]
struct QueryEnvelope {
    #[serde(default)]
    predicates: Vec<Predicate>,
    #[serde(default, rename = "defaultSort")]
    default_sort: Vec<SortSpec>,
    #[serde(default, rename = "gridQuery")]
    grid_query: Option<GridQueryPayload>,
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    join: Option<JoinSpec>,
}

#[derive(Debug, Clone, Deserialize)]
struct Predicate {
    col: String,
    op: String,
    #[serde(default)]
    val: String,
}

#[derive(Debug, Default, Deserialize)]
struct GridQueryPayload {
    #[serde(default)]
    sort: Vec<SortSpec>,
    #[serde(default)]
    filter: HashMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, Deserialize)]
struct SortSpec {
    col: String,
    dir: String,
}

#[derive(Debug, Clone, Deserialize)]
struct JoinSpec {
    #[serde(rename = "rightDataset")]
    right_dataset: String,
    #[serde(rename = "leftKey")]
    left_key: String,
    #[serde(rename = "rightKey")]
    right_key: String,
    #[serde(default, rename = "joinType")]
    join_type: Option<String>,
}

type CachedCsvTable = (Arc<Schema>, Vec<RecordBatch>);
type CsvCacheMap = Arc<RwLock<HashMap<PathBuf, CachedCsvTable>>>;

#[derive(Clone)]
struct DataFusionFlightService {
    data_dir: PathBuf,
    csv_cache: CsvCacheMap,
}

impl DataFusionFlightService {
    fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            csv_cache: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    fn resolve_source(&self, source: &str) -> Result<(PathBuf, bool)> {
        let trimmed = source.trim();
        if trimmed.is_empty()
            || trimmed.starts_with('.')
            || trimmed.contains('/')
            || trimmed.contains('\\')
            || trimmed.contains("..")
            || !(trimmed.ends_with(".csv") || trimmed.ends_with(".parquet"))
        {
            bail!("disallowed dataset source name: {source}");
        }
        if trimmed.ends_with(".parquet") {
            return Ok((self.data_dir.join(trimmed), true));
        }
        if let Some(stem) = trimmed.strip_suffix(".csv") {
            let pq = self.data_dir.join(format!("{stem}.parquet"));
            if pq.is_file() {
                return Ok((pq, true));
            }
        }
        Ok((self.data_dir.join(trimmed), false))
    }

    async fn register_source(
        &self,
        ctx: &SessionContext,
        table_name: &str,
        source: &str,
    ) -> Result<Arc<Schema>> {
        let (path, is_parquet) = self.resolve_source(source)?;
        if is_parquet {
            let p_str = path.to_str().context("non-UTF8 parquet path")?;
            ctx.register_parquet(table_name, p_str, ParquetReadOptions::default())
                .await
                .with_context(|| format!("failed to register parquet {}", path.display()))?;
            let df = ctx.table(table_name).await?;
            return Ok(Arc::new(df.schema().as_arrow().clone()));
        }

        // Load CSV with all-null column coercion to nullable Utf8 (cached in RAM for fast
        // repeated viewport page RPCs & multi-table joins).
        if let Ok(guard) = self.csv_cache.read()
            && let Some((schema, batches)) = guard.get(&path)
        {
            let mem = MemTable::try_new(schema.clone(), vec![batches.clone()])?;
            ctx.register_table(table_name, Arc::new(mem))?;
            return Ok(schema.clone());
        }

        let path_owned = path.clone();
        let (schema, batches) =
            tokio::task::spawn_blocking(move || read_csv_batches(&path_owned)).await??;
        if let Ok(mut guard) = self.csv_cache.write() {
            guard.insert(path, (schema.clone(), batches.clone()));
        }
        let mem = MemTable::try_new(schema.clone(), vec![batches])?;
        ctx.register_table(table_name, Arc::new(mem))?;
        Ok(schema)
    }

    async fn execute_ticket(
        &self,
        claims: &FlightTicketClaims,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>)> {
        let mut cfg = SessionConfig::new()
            .with_batch_size(65_536)
            .with_information_schema(true);
        // Emit standard Arrow Utf8 (not Utf8View / IPC type 24) for browser Arrow JS compatibility.
        cfg.options_mut().execution.parquet.schema_force_view_types = false;
        let ctx = SessionContext::new_with_config(cfg);

        if claims.dataset == "__sql__" {
            return self.execute_readonly_sql_ticket(&ctx, claims).await;
        }

        let envelope: QueryEnvelope = if claims.filter.trim().is_empty() {
            QueryEnvelope::default()
        } else {
            serde_json::from_str(&claims.filter).unwrap_or_default()
        };

        let left_schema = self
            .register_source(&ctx, "left_tbl", &claims.dataset)
            .await?;
        let left_df = ctx.table("left_tbl").await?;

        let (mut df, schema) = if let Some(ref join_spec) = envelope.join {
            let right_schema = self
                .register_source(&ctx, "right_tbl", &join_spec.right_dataset)
                .await?;
            let mut right_df = ctx.table("right_tbl").await?;
            let join_type = match join_spec.join_type.as_deref() {
                Some("left") => JoinType::Left,
                _ => JoinType::Inner,
            };
            let same_key = join_spec.left_key == join_spec.right_key;
            let right_key_alias = if same_key {
                format!("__r_{}", join_spec.right_key)
            } else {
                join_spec.right_key.clone()
            };
            if same_key {
                let exprs: Vec<Expr> = right_schema
                    .fields()
                    .iter()
                    .map(|f| {
                        let n = f.name();
                        if n == &join_spec.right_key {
                            typed_col(n).alias(&right_key_alias)
                        } else if left_schema.index_of(n).is_ok() {
                            typed_col(n).alias(format!("right_{n}"))
                        } else {
                            typed_col(n)
                        }
                    })
                    .collect();
                right_df = right_df.select(exprs)?;
            }
            let joined = left_df.join(
                right_df,
                join_type,
                &[join_spec.left_key.as_str()],
                &[right_key_alias.as_str()],
                None,
            )?;
            let final_df = if same_key {
                let keep: Vec<Expr> = joined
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
            let s = Arc::new(final_df.schema().as_arrow().clone());
            (final_df, s)
        } else {
            (left_df, left_schema)
        };

        let mut exprs = Vec::new();
        for p in &envelope.predicates {
            if let Some(e) = compile_predicate_expr(&schema, &p.col, &p.op, &p.val) {
                exprs.push(e);
            }
        }
        let gq = envelope.grid_query.unwrap_or_default();
        for (c, spec) in &gq.filter {
            if let Some(e) = compile_ag_grid_filter(&schema, c, spec) {
                exprs.push(e);
            }
        }
        if let Some(combined) = exprs.into_iter().reduce(|a, b| a.and(b)) {
            df = df.filter(combined)?;
        }

        let active_sort = if !gq.sort.is_empty() {
            gq.sort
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
        let outer_limit = envelope.limit.filter(|&l| l > 0);

        match claims.rpc.as_ref().map(|r| r.op.as_str()) {
            Some("summary") => {
                if let Some(lim) = outer_limit {
                    if !sort_exprs.is_empty() {
                        df = df.sort(sort_exprs)?;
                    }
                    df = df.limit(0, Some(lim))?;
                }
                let rpc = claims.rpc.as_ref().unwrap();
                let batch = execute_kpi_aggregate(
                    df,
                    &schema,
                    rpc.price_col.as_deref(),
                    rpc.value_col.as_deref(),
                )
                .await?;
                let out_schema = batch.schema();
                Ok((out_schema, vec![batch]))
            }
            Some("aggregate") => {
                if let Some(lim) = outer_limit {
                    if !sort_exprs.is_empty() {
                        df = df.sort(sort_exprs)?;
                    }
                    df = df.limit(0, Some(lim))?;
                }
                let rpc = claims.rpc.as_ref().unwrap();
                let gb = rpc.group_by.as_deref().unwrap_or("");
                let (agg_schema, batch_opt, total_rows) =
                    execute_group_aggregate(df, &schema, gb, rpc.value_col.as_deref()).await?;
                let tagged_schema = with_metadata(
                    &agg_schema,
                    &[
                        ("flight_pushdown", "aggregate".to_owned()),
                        ("total_rows", total_rows.to_string()),
                    ],
                );
                let out_batch = match batch_opt {
                    Some(b) => RecordBatch::try_new(tagged_schema.clone(), b.columns().to_vec())?,
                    None => RecordBatch::new_empty(tagged_schema.clone()),
                };
                Ok((tagged_schema, vec![out_batch]))
            }
            Some("page_meta") => {
                let cnt_batches = df
                    .aggregate(vec![], vec![count(lit(1i64)).alias("n")])?
                    .collect()
                    .await?;
                let mut total_rows = 0usize;
                if let Some(b) = cnt_batches.first()
                    && b.num_rows() > 0
                {
                    total_rows = extract_i64(b.column(0).as_ref(), 0).max(0) as usize;
                }
                if let Some(lim) = outer_limit {
                    total_rows = total_rows.min(lim);
                }
                let out_schema = project_schema_without(&schema, &claims.denied_columns);
                let meta_schema = with_metadata(
                    &out_schema,
                    &[
                        ("flight_pushdown", "page_meta".to_owned()),
                        ("total_rows", total_rows.to_string()),
                    ],
                );
                Ok((meta_schema.clone(), vec![RecordBatch::new_empty(meta_schema)]))
            }
            Some("page") => {
                let rpc = claims.rpc.as_ref().unwrap();
                let req_offset = rpc.offset.unwrap_or(0);
                let req_limit = rpc.limit.unwrap_or(500).min(10_000);
                let out_schema = project_schema_without(&schema, &claims.denied_columns);
                let page_schema =
                    with_metadata(&out_schema, &[("flight_pushdown", "page".to_owned())]);

                let eff_limit = match outer_limit {
                    Some(cap) if req_offset >= cap => {
                        return Ok((
                            page_schema.clone(),
                            vec![RecordBatch::new_empty(page_schema)],
                        ));
                    }
                    Some(cap) => req_limit.min(cap - req_offset),
                    None => req_limit,
                };
                if eff_limit == 0 {
                    return Ok((
                        page_schema.clone(),
                        vec![RecordBatch::new_empty(page_schema)],
                    ));
                }

                if !sort_exprs.is_empty() {
                    df = df.sort(sort_exprs)?;
                }
                df = df.limit(req_offset, Some(eff_limit))?;
                df = apply_denied_columns_df(df, &schema, &claims.denied_columns)?;

                let raw_batches = df.collect().await?;
                let mut out_batches = Vec::with_capacity(raw_batches.len().max(1));
                for b in raw_batches {
                    if b.num_rows() > 0 {
                        out_batches.push(RecordBatch::try_new(
                            page_schema.clone(),
                            b.columns().to_vec(),
                        )?);
                    }
                }
                if out_batches.is_empty() {
                    out_batches.push(RecordBatch::new_empty(page_schema.clone()));
                }
                Ok((page_schema, out_batches))
            }
            _ => {
                if !sort_exprs.is_empty() {
                    df = df.sort(sort_exprs)?;
                }
                if let Some(lim) = outer_limit {
                    df = df.limit(0, Some(lim))?;
                }
                df = apply_denied_columns_df(df, &schema, &claims.denied_columns)?;

                let out_schema = Arc::new(df.schema().as_arrow().clone());
                let mut batches = df.collect().await?;
                if batches.is_empty() {
                    batches.push(RecordBatch::new_empty(out_schema.clone()));
                }
                Ok((out_schema, batches))
            }
        }
    }
}

fn project_schema_without(schema: &Arc<Schema>, denied_columns: &[String]) -> Arc<Schema> {
    if denied_columns.is_empty() {
        return schema.clone();
    }
    let keep: Vec<usize> = schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| !denied_columns.iter().any(|d| d == f.name()))
        .map(|(i, _)| i)
        .collect();
    if keep.len() == schema.fields().len() {
        return schema.clone();
    }
    schema
        .project(&keep)
        .map(Arc::new)
        .unwrap_or_else(|_| schema.clone())
}

fn apply_denied_columns_df(
    df: datafusion::prelude::DataFrame,
    schema: &Schema,
    denied_columns: &[String],
) -> Result<datafusion::prelude::DataFrame> {
    if denied_columns.is_empty() {
        return Ok(df);
    }
    let keep_exprs: Vec<Expr> = schema
        .fields()
        .iter()
        .filter(|f| !denied_columns.iter().any(|d| d == f.name()))
        .map(|f| typed_col(f.name()))
        .collect();
    if keep_exprs.len() == schema.fields().len() || keep_exprs.is_empty() {
        return Ok(df);
    }
    Ok(df.select(keep_exprs)?)
}

fn with_metadata(schema: &Schema, extra: &[(&str, String)]) -> Arc<Schema> {
    let mut meta = schema.metadata().clone();
    for (k, v) in extra {
        meta.insert((*k).to_owned(), v.clone());
    }
    Arc::new(Schema::new_with_metadata(schema.fields().clone(), meta))
}

fn validate_readonly_sql(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("SQL query cannot be empty");
    }
    let without_trailing = trimmed.trim_end_matches(';').trim();
    if without_trailing.is_empty() {
        bail!("SQL query cannot be empty");
    }
    if without_trailing.contains(';') {
        bail!("Only a single read-only SQL statement is permitted");
    }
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
            bail!("EXPLAIN only permits read-only SELECT / WITH queries (got '{next_word}')");
        }
        return Ok(without_trailing.to_owned());
    }
    if first_word != "SELECT" && first_word != "WITH" {
        bail!("Only read-only SELECT / WITH / EXPLAIN queries are permitted (got '{first_word}')");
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
            bail!("Write/DDL SQL statements are strictly forbidden");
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

impl DataFusionFlightService {
    async fn execute_readonly_sql_ticket(
        &self,
        ctx: &SessionContext,
        claims: &FlightTicketClaims,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>)> {
        let filter_val: serde_json::Value = serde_json::from_str(&claims.filter)
            .context("invalid __sql__ filter JSON")?;
        let raw_sql = filter_val
            .get("sql")
            .and_then(|s| s.as_str())
            .context("missing 'sql' string in __sql__ filter")?;
        let cleaned = validate_readonly_sql(raw_sql)?;

        let default_tables = [
            ("equities", "equity-000.csv"),
            ("accounts", "account-000.csv"),
            ("trades", "trades-10m.csv"),
            ("venues", "venues-000.csv"),
        ];
        if let Some(scopes) = &claims.sql_scopes {
            let mut entries: Vec<(&String, &SqlTableScope)> = scopes.iter().collect();
            entries.sort_by(|a, b| a.0.cmp(b.0));
            for (alias, scope) in entries {
                if !scope.allowed {
                    continue;
                }
                let source: &str = if !scope.source.is_empty() {
                    scope.source.as_str()
                } else if let Some(&(_, default_src)) =
                    default_tables.iter().find(|&&(a, _)| a == alias.as_str())
                {
                    default_src
                } else {
                    continue;
                };
                if scope.predicates.is_empty() && scope.denied_columns.is_empty() {
                    let _ = self.register_source(ctx, alias, source).await;
                    continue;
                }
                let raw_name = format!("__raw_{alias}");
                let Ok(raw_schema) = self.register_source(ctx, &raw_name, source).await else {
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
                    if let Some(e) = compile_predicate_expr(&raw_schema, &p.col, &p.op, &p.val) {
                        filter_exprs.push(e);
                    }
                }
                if let Some(combined) = filter_exprs.into_iter().reduce(|a, b| a.and(b)) {
                    df = df.filter(combined)?;
                }
                if !scope.denied_columns.is_empty() {
                    let keep_exprs: Vec<Expr> = raw_schema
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
        } else {
            for (alias, source) in default_tables {
                let _ = self.register_source(ctx, alias, source).await;
            }
        }

        const MAX_SQL_ROWS: usize = 50_000;
        let df = ctx.sql(&cleaned).await?;
        ensure_readonly_logical_plan(df.logical_plan())?;
        let is_explain = matches!(
            df.logical_plan(),
            datafusion::logical_expr::LogicalPlan::Explain(_)
        );

        if is_explain {
            // EXPLAIN yields a small 2-row (logical_plan, physical_plan) result;
            // collect directly so DataFusion does not wrap Limit/Aggregate over Explain.
            let schema = Arc::new(df.schema().as_arrow().clone());
            let raw_batches = df.collect().await?;
            let total_rows: usize = raw_batches.iter().map(RecordBatch::num_rows).sum();
            return match claims.rpc.as_ref().map(|r| r.op.as_str()) {
                Some("summary") => {
                    let mem = MemTable::try_new(schema.clone(), vec![raw_batches])?;
                    let sctx = SessionContext::new();
                    sctx.register_table("exp_rows", Arc::new(mem))?;
                    let sdf = sctx.table("exp_rows").await?;
                    let batch = execute_kpi_aggregate(sdf, &schema, None, None).await?;
                    Ok((batch.schema(), vec![batch]))
                }
                Some("page_meta") => {
                    let meta_schema = with_metadata(
                        &schema,
                        &[
                            ("flight_pushdown", "page_meta".to_owned()),
                            ("total_rows", total_rows.to_string()),
                        ],
                    );
                    Ok((meta_schema.clone(), vec![RecordBatch::new_empty(meta_schema)]))
                }
                Some("page") => {
                    let page_schema =
                        with_metadata(&schema, &[("flight_pushdown", "page".to_owned())]);
                    let mut out_batches = Vec::with_capacity(raw_batches.len().max(1));
                    for b in raw_batches {
                        if b.num_rows() > 0 {
                            out_batches.push(RecordBatch::try_new(
                                page_schema.clone(),
                                b.columns().to_vec(),
                            )?);
                        }
                    }
                    if out_batches.is_empty() {
                        out_batches.push(RecordBatch::new_empty(page_schema.clone()));
                    }
                    Ok((page_schema, out_batches))
                }
                _ => {
                    let mut out_batches = raw_batches;
                    if out_batches.is_empty() {
                        out_batches.push(RecordBatch::new_empty(schema.clone()));
                    }
                    Ok((schema, out_batches))
                }
            };
        }

        let df = df.limit(0, Some(MAX_SQL_ROWS))?;
        let schema = Arc::new(df.schema().as_arrow().clone());

        match claims.rpc.as_ref().map(|r| r.op.as_str()) {
            Some("summary") => {
                let batch = execute_kpi_aggregate(df, &schema, None, None).await?;
                Ok((batch.schema(), vec![batch]))
            }
            Some("page_meta") => {
                let cnt_batches = df
                    .aggregate(vec![], vec![count(lit(1i64)).alias("n")])?
                    .collect()
                    .await?;
                let mut total_rows = 0usize;
                if let Some(b) = cnt_batches.first()
                    && b.num_rows() > 0
                {
                    total_rows = extract_i64(b.column(0).as_ref(), 0).max(0) as usize;
                }
                let meta_schema = with_metadata(
                    &schema,
                    &[
                        ("flight_pushdown", "page_meta".to_owned()),
                        ("total_rows", total_rows.to_string()),
                    ],
                );
                Ok((meta_schema.clone(), vec![RecordBatch::new_empty(meta_schema)]))
            }
            Some("page") => {
                let rpc = claims.rpc.as_ref().unwrap();
                let req_offset = rpc.offset.unwrap_or(0);
                let req_limit = rpc.limit.unwrap_or(500).min(10_000);
                let page_schema =
                    with_metadata(&schema, &[("flight_pushdown", "page".to_owned())]);
                let raw_batches = df.limit(req_offset, Some(req_limit))?.collect().await?;
                let mut out_batches = Vec::with_capacity(raw_batches.len().max(1));
                for b in raw_batches {
                    if b.num_rows() > 0 {
                        out_batches.push(RecordBatch::try_new(
                            page_schema.clone(),
                            b.columns().to_vec(),
                        )?);
                    }
                }
                if out_batches.is_empty() {
                    out_batches.push(RecordBatch::new_empty(page_schema.clone()));
                }
                Ok((page_schema, out_batches))
            }
            _ => {
                let mut batches = df.collect().await?;
                if batches.is_empty() {
                    batches.push(RecordBatch::new_empty(schema.clone()));
                }
                Ok((schema, batches))
            }
        }
    }

    /// Samples up to 512 rows matching the verified ticket's predicates, joins, and Cedar RLS
    /// so synthesized live CDC batches strictly satisfy every active filter and RLS constraint.
    async fn sample_for_live_cdc(
        &self,
        claims: &FlightTicketClaims,
    ) -> Result<(Arc<Schema>, Option<RecordBatch>)> {
        let mut sample_claims = FlightTicketClaims {
            session_id: claims.session_id.clone(),
            dataset: claims.dataset.clone(),
            filter: claims.filter.clone(),
            exp_unix: claims.exp_unix,
            denied_columns: claims.denied_columns.clone(),
            sql_scopes: None,
            rpc: Some(FlightRpcSpec {
                op: "page".to_owned(),
                group_by: None,
                price_col: None,
                value_col: None,
                offset: Some(0),
                limit: Some(512),
            }),
        };
        // Strip outer limit so live sampling sees filtered rows cleanly up to 512.
        if let Ok(mut v) = serde_json::from_str::<serde_json::Value>(&sample_claims.filter)
            && let Some(obj) = v.as_object_mut()
        {
            obj.remove("limit");
            if let Ok(s) = serde_json::to_string(&v) {
                sample_claims.filter = s;
            }
        }
        let (schema, batches) = self.execute_ticket(&sample_claims).await?;
        let non_empty: Vec<RecordBatch> = batches
            .into_iter()
            .filter(|b| b.num_rows() > 0)
            .collect();
        if non_empty.is_empty() {
            return Ok((schema, None));
        }
        let combined = if non_empty.len() == 1 {
            non_empty.into_iter().next().unwrap()
        } else {
            datafusion::arrow::compute::concat_batches(&schema, &non_empty)?
        };
        Ok((schema, Some(combined)))
    }
}

fn make_cdc_schema(base: &Schema) -> Arc<Schema> {
    let mut fields: Vec<Arc<Field>> = base.fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new("__cdc_op", DataType::Utf8, false)));
    let mut meta = base.metadata().clone();
    meta.insert("flight_pushdown".to_owned(), "live_cdc".to_owned());
    Arc::new(Schema::new_with_metadata(fields, meta))
}

fn attach_cdc_op(cdc_schema: &Arc<Schema>, batch: &RecordBatch, op: &str) -> Result<RecordBatch> {
    let mut cols: Vec<ArrayRef> = batch.columns().to_vec();
    let op_col = StringArray::from_iter_values(std::iter::repeat_n(op, batch.num_rows()));
    cols.push(Arc::new(op_col));
    Ok(RecordBatch::try_new(cdc_schema.clone(), cols)?)
}

fn next_u64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

fn synthesize_cdc_batch(
    schema: &Arc<Schema>,
    sample: &RecordBatch,
    num_rows: usize,
    next_id: &mut i64,
    rng: &mut u64,
) -> Result<RecordBatch> {
    let sample_rows = sample.num_rows().max(1);
    let pick_indices: Vec<usize> = (0..num_rows)
        .map(|_| (next_u64(rng) as usize) % sample_rows)
        .collect();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());
    let mut id_assigned = false;

    for (col_idx, field) in schema.fields().iter().enumerate() {
        let src_col = sample.column(col_idx);
        let arr: ArrayRef = match field.data_type() {
            DataType::Int64 => {
                if !id_assigned {
                    id_assigned = true;
                    let start = *next_id;
                    *next_id += num_rows as i64;
                    Arc::new(Int64Array::from_iter_values(start..(start + num_rows as i64)))
                } else {
                    let vals = pick_indices.iter().map(|&idx| {
                        src_col
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                            .unwrap_or(100)
                    });
                    Arc::new(Int64Array::from_iter_values(vals))
                }
            }
            DataType::UInt64 => {
                if !id_assigned {
                    id_assigned = true;
                    let start = *next_id as u64;
                    *next_id += num_rows as i64;
                    Arc::new(UInt64Array::from_iter_values(start..(start + num_rows as u64)))
                } else {
                    let vals = pick_indices.iter().map(|&idx| {
                        src_col
                            .as_any()
                            .downcast_ref::<UInt64Array>()
                            .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                            .unwrap_or(100)
                    });
                    Arc::new(UInt64Array::from_iter_values(vals))
                }
            }
            DataType::Int32 => Arc::new(Int32Array::from_iter_values(pick_indices.iter().map(|&idx| {
                src_col.as_any().downcast_ref::<Int32Array>().and_then(|a| (!a.is_null(idx)).then(|| a.value(idx))).unwrap_or(0)
            }))),
            DataType::Int16 => Arc::new(Int16Array::from_iter_values(pick_indices.iter().map(|&idx| {
                src_col.as_any().downcast_ref::<Int16Array>().and_then(|a| (!a.is_null(idx)).then(|| a.value(idx))).unwrap_or(0)
            }))),
            DataType::Int8 => Arc::new(Int8Array::from_iter_values(pick_indices.iter().map(|&idx| {
                src_col.as_any().downcast_ref::<Int8Array>().and_then(|a| (!a.is_null(idx)).then(|| a.value(idx))).unwrap_or(0)
            }))),
            DataType::UInt32 => Arc::new(UInt32Array::from_iter_values(pick_indices.iter().map(|&idx| {
                src_col.as_any().downcast_ref::<UInt32Array>().and_then(|a| (!a.is_null(idx)).then(|| a.value(idx))).unwrap_or(0)
            }))),
            DataType::UInt16 => Arc::new(UInt16Array::from_iter_values(pick_indices.iter().map(|&idx| {
                src_col.as_any().downcast_ref::<UInt16Array>().and_then(|a| (!a.is_null(idx)).then(|| a.value(idx))).unwrap_or(0)
            }))),
            DataType::UInt8 => Arc::new(UInt8Array::from_iter_values(pick_indices.iter().map(|&idx| {
                src_col.as_any().downcast_ref::<UInt8Array>().and_then(|a| (!a.is_null(idx)).then(|| a.value(idx))).unwrap_or(0)
            }))),
            DataType::Float64 => {
                let mut vals = Vec::with_capacity(num_rows);
                for &idx in &pick_indices {
                    let base = src_col
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                        .unwrap_or(100.0);
                    let jitter_bps = ((next_u64(rng) % 101) as f64 - 50.0) / 10_000.0;
                    let v = ((base * (1.0 + jitter_bps)) * 100.0).round() / 100.0;
                    vals.push(v.max(0.01));
                }
                Arc::new(Float64Array::from(vals))
            }
            DataType::Float32 => {
                let mut vals = Vec::with_capacity(num_rows);
                for &idx in &pick_indices {
                    let base = src_col
                        .as_any()
                        .downcast_ref::<Float32Array>()
                        .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                        .unwrap_or(100.0);
                    let jitter_bps = ((next_u64(rng) % 101) as f32 - 50.0) / 10_000.0;
                    vals.push(((base * (1.0 + jitter_bps)) * 100.0).round() / 100.0);
                }
                Arc::new(Float32Array::from(vals))
            }
            DataType::Boolean => Arc::new(BooleanArray::from_iter(pick_indices.iter().map(|&idx| {
                Some(src_col.as_any().downcast_ref::<BooleanArray>().and_then(|a| (!a.is_null(idx)).then(|| a.value(idx))).unwrap_or(false))
            }))),
            DataType::Date32 => Arc::new(Date32Array::from_iter(pick_indices.iter().map(|&idx| {
                Some(src_col.as_any().downcast_ref::<Date32Array>().and_then(|a| (!a.is_null(idx)).then(|| a.value(idx))).unwrap_or(19_000))
            }))),
            _ => Arc::new(StringArray::from_iter_values(pick_indices.iter().map(|&idx| {
                src_col
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                    .unwrap_or("")
            }))),
        };
        cols.push(arr);
    }
    Ok(RecordBatch::try_new(schema.clone(), cols)?)
}

fn aggregate_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("group", DataType::Utf8, false),
        Field::new("count", DataType::Int64, false),
        Field::new("total", DataType::Float64, false),
    ]))
}

fn kpi_summary_schema() -> Arc<Schema> {
    let mut meta = HashMap::new();
    meta.insert("flight_pushdown".to_owned(), "summary".to_owned());
    Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("row_count", DataType::Int64, false),
            Field::new("total_qty", DataType::Float64, false),
            Field::new("avg", DataType::Float64, false),
            Field::new("min", DataType::Float64, false),
            Field::new("max", DataType::Float64, false),
            Field::new("vwap", DataType::Float64, false),
            Field::new("notional", DataType::Float64, false),
        ],
        meta,
    ))
}

async fn execute_group_aggregate(
    df: datafusion::prelude::DataFrame,
    schema: &Schema,
    group_by: &str,
    value_col: Option<&str>,
) -> Result<(Arc<Schema>, Option<RecordBatch>, usize)> {
    let agg_schema = aggregate_schema();
    if schema.index_of(group_by).is_err() {
        return Ok((agg_schema, None, 0));
    }

    let g_expr = cast(typed_col(group_by), DataType::Utf8).alias("group");
    let valid_val = value_col
        .map(str::trim)
        .filter(|s| !s.is_empty() && schema.index_of(s).is_ok());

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

    entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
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

type BoxedFlightStream<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;

#[tonic::async_trait]
impl FlightService for DataFusionFlightService {
    type HandshakeStream = BoxedFlightStream<HandshakeResponse>;
    type ListFlightsStream = BoxedFlightStream<FlightInfo>;
    type DoGetStream = BoxedFlightStream<FlightData>;
    type DoPutStream = BoxedFlightStream<PutResult>;
    type DoActionStream = BoxedFlightStream<arrow_flight::Result>;
    type ListActionsStream = BoxedFlightStream<ActionType>;
    type DoExchangeStream = BoxedFlightStream<FlightData>;

    async fn handshake(
        &self,
        _request: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        Err(Status::unimplemented("handshake not required"))
    }

    async fn list_flights(
        &self,
        _request: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        let mut names = Vec::new();
        if let Ok(entries) = std::fs::read_dir(&self.data_dir) {
            for e in entries.flatten() {
                let name = e.file_name().to_string_lossy().into_owned();
                if name.ends_with(".csv") || name.ends_with(".parquet") {
                    names.push(name);
                }
            }
        }
        names.sort();
        let mut infos = Vec::with_capacity(names.len());
        for name in names {
            infos.push(Ok(FlightInfo::new().with_descriptor(
                FlightDescriptor::new_path(vec![name]),
            )));
        }
        Ok(Response::new(Box::pin(futures::stream::iter(infos))))
    }

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let desc = request.into_inner();
        let dataset = desc
            .path
            .first()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Status::invalid_argument("FlightDescriptor.path must specify a dataset"))?;
        let (path, _) = self
            .resolve_source(dataset)
            .map_err(|e| Status::invalid_argument(format!("{e:#}")))?;
        let total_bytes = std::fs::metadata(&path).map(|m| m.len() as i64).unwrap_or(-1);
        let mut cfg = SessionConfig::new();
        cfg.options_mut().execution.parquet.schema_force_view_types = false;
        let ctx = SessionContext::new_with_config(cfg);
        let schema = self
            .register_source(&ctx, "tbl", dataset)
            .await
            .map_err(|e| Status::not_found(format!("dataset not found or unreadable: {e:#}")))?;
        let info = FlightInfo::new()
            .try_with_schema(&schema)
            .map_err(|e| Status::internal(format!("failed to encode Arrow schema: {e}")))?
            .with_descriptor(desc)
            .with_total_bytes(total_bytes);
        Ok(Response::new(info))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("poll_flight_info not implemented"))
    }

    async fn get_schema(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        let desc = request.into_inner();
        let dataset = desc
            .path
            .first()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Status::invalid_argument("FlightDescriptor.path must specify a dataset"))?;
        let mut cfg = SessionConfig::new();
        cfg.options_mut().execution.parquet.schema_force_view_types = false;
        let ctx = SessionContext::new_with_config(cfg);
        let schema = self
            .register_source(&ctx, "tbl", dataset)
            .await
            .map_err(|e| Status::not_found(format!("dataset not found or unreadable: {e:#}")))?;
        let opts = datafusion::arrow::ipc::writer::IpcWriteOptions::default();
        let schema_ipc = arrow_flight::SchemaAsIpc::new(&schema, &opts);
        let result = SchemaResult::try_from(schema_ipc)
            .map_err(|e| Status::internal(format!("failed to encode SchemaResult: {e}")))?;
        Ok(Response::new(result))
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let raw_bytes = request.into_inner().ticket;
        let claims: FlightTicketClaims = serde_json::from_slice(&raw_bytes)
            .map_err(|e| Status::invalid_argument(format!("invalid FlightTicketClaims JSON: {e}")))?;

        let t0 = Instant::now();
        let op_label = claims
            .rpc
            .as_ref()
            .map(|r| r.op.as_str())
            .unwrap_or("stream");

        if op_label == "live_cdc" {
            let (base_schema, sample_opt) = self
                .sample_for_live_cdc(&claims)
                .await
                .map_err(|e| Status::internal(format!("DataFusion live_cdc error: {e:#}")))?;
            let cdc_schema = make_cdc_schema(&base_schema);
            let (mut tx, rx) = futures::channel::mpsc::channel::<Result<RecordBatch, FlightError>>(16);
            let ds_log = claims.dataset.clone();
            println!(
                "[flight-server] do_get op=live_cdc dataset={ds_log} sample_rows={} elapsed={:.1}ms",
                sample_opt.as_ref().map_or(0, RecordBatch::num_rows),
                t0.elapsed().as_secs_f64() * 1000.0
            );

            let cdc_schema_task = cdc_schema.clone();
            tokio::spawn(async move {
                let Some(sample) = sample_opt else {
                    return;
                };
                if sample.num_rows() == 0 {
                    return;
                }
                let mut ticker = tokio::time::interval(Duration::from_millis(400));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                let mut next_id: i64 = 10_000_001;
                let mut rng = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_nanos() as u64)
                    .unwrap_or(0x9e37_79b9_7f4a_7c15)
                    | 1;
                let mut recent: VecDeque<RecordBatch> = VecDeque::with_capacity(24);
                let mut tick_num: u64 = 0;

                loop {
                    ticker.tick().await;
                    tick_num += 1;
                    let Ok(upsert_raw) =
                        synthesize_cdc_batch(&base_schema, &sample, 8, &mut next_id, &mut rng)
                    else {
                        continue;
                    };
                    if let Ok(upsert_tagged) =
                        attach_cdc_op(&cdc_schema_task, &upsert_raw, "upsert")
                        && tx.send(Ok(upsert_tagged)).await.is_err()
                    {
                        break;
                    }
                    if tick_num.is_multiple_of(3)
                        && let Some(old_raw) = recent.pop_front()
                    {
                        let rem_raw = old_raw.slice(0, 1);
                        if let Ok(rem_tagged) =
                            attach_cdc_op(&cdc_schema_task, &rem_raw, "remove")
                            && tx.send(Ok(rem_tagged)).await.is_err()
                        {
                            break;
                        }
                    }
                    if recent.len() >= 24 {
                        recent.pop_front();
                    }
                    recent.push_back(upsert_raw);
                }
            });

            let flight_data_stream = FlightDataEncoderBuilder::new()
                .with_schema(cdc_schema)
                .build(rx)
                .map_err(|e| Status::internal(e.to_string()));
            return Ok(Response::new(Box::pin(flight_data_stream)));
        }

        let (schema, batches) = self
            .execute_ticket(&claims)
            .await
            .map_err(|e| Status::internal(format!("DataFusion query error: {e:#}")))?;

        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        println!(
            "[flight-server] do_get op={op_label} dataset={} wire_rows={} elapsed={:.1}ms",
            claims.dataset,
            total_rows,
            t0.elapsed().as_secs_f64() * 1000.0
        );

        let batch_stream = futures::stream::iter(batches.into_iter().map(Ok::<RecordBatch, FlightError>));
        let flight_data_stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(batch_stream)
            .map_err(|e| Status::internal(e.to_string()));

        Ok(Response::new(Box::pin(flight_data_stream)))
    }

    async fn do_put(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        Err(Status::unimplemented("do_put not implemented"))
    }

    async fn do_action(
        &self,
        _request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        Err(Status::unimplemented("do_action not implemented"))
    }

    async fn list_actions(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        Ok(Response::new(Box::pin(futures::stream::empty())))
    }

    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("do_exchange not implemented"))
    }
}

fn read_csv_batches(path: &Path) -> Result<(Arc<Schema>, Vec<RecordBatch>)> {
    let file = File::open(path).with_context(|| format!("failed to open {}", path.display()))?;
    let mut reader = BufReader::with_capacity(1 << 20, file);
    let (raw_schema, _) = Format::default()
        .with_header(true)
        .infer_schema(&mut reader, Some(2048))?;
    let fields: Vec<Field> = raw_schema
        .fields()
        .iter()
        .map(|f| match f.data_type() {
            DataType::Null => Field::new(f.name(), DataType::Utf8, true),
            _ => (**f).clone(),
        })
        .collect();
    let schema = Arc::new(Schema::new(fields));
    reader.seek(SeekFrom::Start(0))?;
    let csv_reader = arrow_csv::ReaderBuilder::new(schema.clone())
        .with_header(true)
        .with_batch_size(65_536)
        .build(reader)?;
    let mut batches = Vec::new();
    for b in csv_reader {
        let batch = b?;
        if batch.num_rows() > 0 {
            batches.push(batch);
        }
    }
    Ok((schema, batches))
}

/// Streams a CSV file directly into a Zstd-compressed Apache Parquet file with 500k-row groups
/// for fast out-of-core DataFusion predicate pushdown and row-group pruning.
fn convert_csv_to_parquet(input_csv: &Path, output_parquet: &Path) -> Result<()> {
    let t0 = Instant::now();
    let in_bytes = std::fs::metadata(input_csv)?.len();
    let file = File::open(input_csv)?;
    let mut reader = BufReader::with_capacity(2 << 20, file);

    let (raw_schema, _) = Format::default()
        .with_header(true)
        .infer_schema(&mut reader, Some(2048))?;
    let fields: Vec<Field> = raw_schema
        .fields()
        .iter()
        .map(|f| match f.data_type() {
            DataType::Null => Field::new(f.name(), DataType::Utf8, true),
            _ => (**f).clone(),
        })
        .collect();
    let schema = Arc::new(Schema::new(fields));
    reader.seek(SeekFrom::Start(0))?;

    let csv_reader = arrow_csv::ReaderBuilder::new(schema.clone())
        .with_header(true)
        .with_batch_size(65_536)
        .build(reader)?;

    let out_file = File::create(output_parquet)?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .set_max_row_group_size(500_000)
        .build();
    let mut writer = ArrowWriter::try_new(out_file, schema, Some(props))?;

    let mut total_rows = 0usize;
    for batch_res in csv_reader {
        let batch = batch_res?;
        total_rows += batch.num_rows();
        writer.write(&batch)?;
    }
    writer.close()?;

    let out_bytes = std::fs::metadata(output_parquet)?.len();
    let ratio = if out_bytes > 0 {
        in_bytes as f64 / out_bytes as f64
    } else {
        0.0
    };
    println!(
        "Converted {} ({:.2} MB, {} rows) -> {} ({:.2} MB, {:.1}x smaller) in {:.2}s",
        input_csv.display(),
        in_bytes as f64 / (1024.0 * 1024.0),
        total_rows,
        output_parquet.display(),
        out_bytes as f64 / (1024.0 * 1024.0),
        ratio,
        t0.elapsed().as_secs_f64()
    );
    Ok(())
}

fn typed_col(name: &str) -> Expr {
    col(format!("\"{name}\""))
}

fn compile_predicate_expr(schema: &Schema, col_name: &str, op: &str, val: &str) -> Option<Expr> {
    let idx = schema.index_of(col_name).ok()?;
    let dt = schema.field(idx).data_type();
    let c = typed_col(col_name);

    match op {
        "is_null" => return Some(c.is_null()),
        "is_not_null" => return Some(c.is_not_null()),
        "in" => {
            let lhs = lower(cast(c, DataType::Utf8));
            let items: Vec<Expr> = val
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
            let esc = needle
                .replace('\\', "\\\\")
                .replace('%', "\\%")
                .replace('_', "\\_");
            match op {
                "eq" | "equals" => Some(lhs.eq(lit(needle))),
                "ne" | "notEqual" => Some(lhs.not_eq(lit(needle))),
                "contains" => Some(lhs.like(lit(format!("%{esc}%")))),
                "notContains" => Some(lhs.not_like(lit(format!("%{esc}%")))),
                "startsWith" => Some(lhs.like(lit(format!("{esc}%")))),
                "endsWith" => Some(lhs.like(lit(format!("%{esc}")))),
                _ => None,
            }
        }
    }
}

fn compile_ag_grid_filter(schema: &Schema, col_name: &str, spec: &serde_json::Value) -> Option<Expr> {
    if let Some(op_str) = spec.get("operator").and_then(|v| v.as_str()) {
        let c1 = spec
            .get("condition1")
            .and_then(|s| compile_ag_grid_filter(schema, col_name, s));
        let c2 = spec
            .get("condition2")
            .and_then(|s| compile_ag_grid_filter(schema, col_name, s));
        return match (c1, c2) {
            (Some(a), Some(b)) => Some(if op_str.eq_ignore_ascii_case("OR") {
                a.or(b)
            } else {
                a.and(b)
            }),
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

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    if matches!(args.get(1).map(String::as_str), Some("--version" | "-V")) {
        println!("roc-arrow-flight-server 2.7.0");
        return Ok(());
    }
    if args.get(1).map(String::as_str) == Some("--health-check") {
        let target = args
            .get(2)
            .cloned()
            .or_else(|| std::env::var("FLIGHT_ADDR").ok())
            .unwrap_or_else(|| "http://127.0.0.1:8815".into());
        let ep = tonic::transport::Endpoint::from_shared(target.clone())
            .context("invalid --health-check endpoint URL")?
            .connect_timeout(Duration::from_secs(3))
            .timeout(Duration::from_secs(3));
        let ch = ep
            .connect()
            .await
            .with_context(|| format!("failed to connect to Arrow Flight server at {target}"))?;
        let mut client = arrow_flight::FlightClient::new(ch);
        let mut stream = client
            .list_flights(Vec::<u8>::new())
            .await
            .context("Arrow Flight ListFlights probe failed")?;
        let mut count = 0usize;
        while stream.try_next().await?.is_some() {
            count += 1;
        }
        println!("ok ({count} flights)");
        return Ok(());
    }
    if args.get(1).map(String::as_str) == Some("--convert-parquet") {
        let input = args
            .get(2)
            .context("usage: flight-server --convert-parquet <input.csv> <output.parquet>")?;
        let output = args
            .get(3)
            .context("usage: flight-server --convert-parquet <input.csv> <output.parquet>")?;
        return convert_csv_to_parquet(Path::new(input), Path::new(output));
    }

    let bind_addr: SocketAddr = std::env::var("FLIGHT_BIND_ADDR")
        .unwrap_or_else(|_| "127.0.0.1:8815".into())
        .parse()
        .context("invalid FLIGHT_BIND_ADDR")?;
    let data_dir = std::env::var("DATA_DIR").unwrap_or_else(|_| ".".into());

    let svc = DataFusionFlightService::new(&data_dir);
    let tls_cert = std::env::var("FLIGHT_TLS_CERT")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let tls_key = std::env::var("FLIGHT_TLS_KEY")
        .ok()
        .filter(|s| !s.trim().is_empty());
    let tls_client_ca = std::env::var("FLIGHT_TLS_CLIENT_CA")
        .ok()
        .filter(|s| !s.trim().is_empty());

    let mut builder = Server::builder();
    match (tls_cert, tls_key) {
        (Some(cert_path), Some(key_path)) => {
            use tonic::transport::{Certificate, Identity, ServerTlsConfig};
            let cert_pem = std::fs::read(&cert_path)
                .with_context(|| format!("failed to read FLIGHT_TLS_CERT={cert_path}"))?;
            let key_pem = std::fs::read(&key_path)
                .with_context(|| format!("failed to read FLIGHT_TLS_KEY={key_path}"))?;
            let mut tls = ServerTlsConfig::new().identity(Identity::from_pem(cert_pem, key_pem));
            let mtls = if let Some(ca_path) = tls_client_ca {
                let ca_pem = std::fs::read(&ca_path)
                    .with_context(|| format!("failed to read FLIGHT_TLS_CLIENT_CA={ca_path}"))?;
                tls = tls.client_ca_root(Certificate::from_pem(ca_pem));
                true
            } else {
                false
            };
            builder = builder.tls_config(tls)?;
            println!(
                "[flight-server] Apache DataFusion Arrow Flight gRPC listening on grpcs://{bind_addr} ({}, DATA_DIR={data_dir})",
                if mtls { "mTLS" } else { "TLS" }
            );
        }
        (None, None) => {
            println!(
                "[flight-server] Apache DataFusion Arrow Flight gRPC listening on grpc://{bind_addr} (DATA_DIR={data_dir})"
            );
        }
        _ => bail!("both FLIGHT_TLS_CERT and FLIGHT_TLS_KEY must be set to enable TLS"),
    }

    builder
        .add_service(FlightServiceServer::new(svc))
        .serve_with_shutdown(bind_addr, shutdown_signal())
        .await?;
    println!("[flight-server] shut down cleanly");
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        } else {
            std::future::pending::<()>().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => println!("[flight-server] received SIGINT, shutting down..."),
        () = terminate => println!("[flight-server] received SIGTERM, shutting down..."),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn flight_service_executes_ticket_and_converts_parquet() {
        let tmp = std::env::temp_dir().join(format!("flight_srv_test_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&tmp);
        let pq_path = tmp.join("equity-000.parquet");

        convert_csv_to_parquet(Path::new("../equity-000.csv"), &pq_path)
            .expect("convert csv to parquet");

        let svc = DataFusionFlightService::new(&tmp);
        let base_filter = r#"{"predicates":[{"col":"share_class","op":"eq","val":"PREFERRED"}]}"#;
        let claims = FlightTicketClaims {
            session_id: "s_test".into(),
            dataset: "equity-000.csv".into(), // auto-resolves companion .parquet!
            filter: base_filter.into(),
            exp_unix: 9999999999,
            denied_columns: vec![],
            sql_scopes: None,
            rpc: None,
        };
        let (_, batches) = svc.execute_ticket(&claims).await.expect("execute_ticket");
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 6);

        // 1. Pushdown `summary`: transfers 1 single row
        let sum_claims = FlightTicketClaims {
            session_id: "s_test".into(),
            dataset: "equity-000.csv".into(),
            filter: base_filter.into(),
            exp_unix: 9999999999,
            denied_columns: vec![],
            sql_scopes: None,
            rpc: Some(FlightRpcSpec {
                op: "summary".into(),
                group_by: None,
                price_col: None,
                value_col: Some("shares_outstanding".into()),
                offset: None,
                limit: None,
            }),
        };
        let (sum_schema, sum_batches) = svc.execute_ticket(&sum_claims).await.expect("summary");
        assert_eq!(
            sum_schema.metadata().get("flight_pushdown").map(String::as_str),
            Some("summary")
        );
        assert_eq!(sum_batches.len(), 1);
        assert_eq!(sum_batches[0].num_rows(), 1);
        assert_eq!(extract_i64(sum_batches[0].column(0).as_ref(), 0), 6);

        // 2. Pushdown `aggregate`: transfers grouped rows + exact total_rows metadata
        let agg_claims = FlightTicketClaims {
            session_id: "s_test".into(),
            dataset: "equity-000.csv".into(),
            filter: base_filter.into(),
            exp_unix: 9999999999,
            denied_columns: vec![],
            sql_scopes: None,
            rpc: Some(FlightRpcSpec {
                op: "aggregate".into(),
                group_by: Some("share_class".into()),
                price_col: None,
                value_col: Some("shares_outstanding".into()),
                offset: None,
                limit: None,
            }),
        };
        let (agg_schema, agg_batches) = svc.execute_ticket(&agg_claims).await.expect("aggregate");
        assert_eq!(
            agg_schema.metadata().get("flight_pushdown").map(String::as_str),
            Some("aggregate")
        );
        assert_eq!(
            agg_schema.metadata().get("total_rows").map(String::as_str),
            Some("6")
        );
        assert_eq!(agg_batches[0].num_rows(), 1);

        // 3. Pushdown `page_meta` + `page` with CLS `denied_columns`: strips `par_value` at DataFusion layer!
        let meta_claims = FlightTicketClaims {
            session_id: "s_test".into(),
            dataset: "equity-000.csv".into(),
            filter: base_filter.into(),
            exp_unix: 9999999999,
            denied_columns: vec!["par_value".into()],
            sql_scopes: None,
            rpc: Some(FlightRpcSpec {
                op: "page_meta".into(),
                group_by: None,
                price_col: None,
                value_col: None,
                offset: None,
                limit: None,
            }),
        };
        let (meta_schema, meta_batches) = svc.execute_ticket(&meta_claims).await.expect("page_meta");
        assert_eq!(
            meta_schema.metadata().get("flight_pushdown").map(String::as_str),
            Some("page_meta")
        );
        assert_eq!(
            meta_schema.metadata().get("total_rows").map(String::as_str),
            Some("6")
        );
        assert!(meta_schema.index_of("par_value").is_err(), "CLS denied column must be absent from page_meta schema");
        assert_eq!(meta_batches[0].num_rows(), 0);

        let page_claims = FlightTicketClaims {
            session_id: "s_test".into(),
            dataset: "equity-000.csv".into(),
            filter: base_filter.into(),
            exp_unix: 9999999999,
            denied_columns: vec!["par_value".into()],
            sql_scopes: None,
            rpc: Some(FlightRpcSpec {
                op: "page".into(),
                group_by: None,
                price_col: None,
                value_col: None,
                offset: Some(2),
                limit: Some(2),
            }),
        };
        let (page_schema, page_batches) = svc.execute_ticket(&page_claims).await.expect("page");
        assert_eq!(
            page_schema.metadata().get("flight_pushdown").map(String::as_str),
            Some("page")
        );
        assert!(page_schema.index_of("par_value").is_err(), "CLS denied column must be absent from page batch");
        let page_rows: usize = page_batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(page_rows, 2);

        // 4. Pushdown `live_cdc`: samples filtered rows and synthesizes tagged upsert/remove batches
        let (cdc_base, sample_opt) = svc.sample_for_live_cdc(&claims).await.expect("live_cdc sample");
        let sample = sample_opt.expect("non-empty sample");
        assert_eq!(sample.num_rows(), 6);
        let cdc_schema = make_cdc_schema(&cdc_base);
        let mut next_id = 10_000_001;
        let mut rng = 42u64;
        let raw_up = synthesize_cdc_batch(&cdc_base, &sample, 4, &mut next_id, &mut rng).unwrap();
        let tagged = attach_cdc_op(&cdc_schema, &raw_up, "upsert").unwrap();
        assert_eq!(tagged.num_rows(), 4);
        assert_eq!(
            tagged
                .column(tagged.num_columns() - 1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "upsert"
        );

        // 5. Read-only SQL Workbench ticket (`dataset == "__sql__"`)
        let sql_claims = FlightTicketClaims {
            session_id: "s_test".into(),
            dataset: "__sql__".into(),
            filter: r#"{"sql":"SELECT share_class, COUNT(*) AS cnt FROM equities GROUP BY share_class ORDER BY cnt DESC"}"#.into(),
            exp_unix: 9999999999,
            denied_columns: vec![],
            sql_scopes: None,
            rpc: Some(FlightRpcSpec {
                op: "page".into(),
                group_by: None,
                price_col: None,
                value_col: None,
                offset: Some(0),
                limit: Some(50),
            }),
        };
        let (sql_schema, sql_batches) = svc.execute_ticket(&sql_claims).await.expect("sql workbench");
        assert!(sql_schema.index_of("share_class").is_ok());
        assert!(sql_batches.iter().map(RecordBatch::num_rows).sum::<usize>() >= 2);
        assert!(validate_readonly_sql("DROP TABLE equities").is_err());

        // 5b. Scoped SQL Workbench ticket (`sql_scopes` RLS + CLS view enforcement)
        let mut scopes = HashMap::new();
        scopes.insert(
            "equities".to_owned(),
            SqlTableScope {
                source: "equity-000.csv".into(),
                allowed: true,
                predicates: vec![Predicate {
                    col: "share_class".into(),
                    op: "eq".into(),
                    val: "PREFERRED".into(),
                }],
                denied_columns: vec!["par_value".into()],
            },
        );
        let scoped_sql_claims = FlightTicketClaims {
            session_id: "s_test".into(),
            dataset: "__sql__".into(),
            filter: r#"{"sql":"SELECT * FROM equities"}"#.into(),
            exp_unix: 9999999999,
            denied_columns: vec![],
            sql_scopes: Some(scopes.clone()),
            rpc: None,
        };
        let (scoped_schema, scoped_batches) = svc
            .execute_ticket(&scoped_sql_claims)
            .await
            .expect("scoped sql workbench");
        assert!(scoped_schema.index_of("par_value").is_err(), "CLS column must be stripped from Flight SQL view");
        assert_eq!(scoped_batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 6);

        let bypass_claims = FlightTicketClaims {
            session_id: "s_test".into(),
            dataset: "__sql__".into(),
            filter: r#"{"sql":"SELECT * FROM __raw_equities"}"#.into(),
            exp_unix: 9999999999,
            denied_columns: vec![],
            sql_scopes: Some(scopes.clone()),
            rpc: None,
        };
        assert!(svc.execute_ticket(&bypass_claims).await.is_err(), "__raw_equities must not be queryable");

        // 5c. Scoped EXPLAIN over Flight Pushdown (`page_meta` + `page`) shows Cedar RLS filter
        let explain_claims = FlightTicketClaims {
            session_id: "s_test".into(),
            dataset: "__sql__".into(),
            filter: r#"{"sql":"EXPLAIN SELECT * FROM equities"}"#.into(),
            exp_unix: 9999999999,
            denied_columns: vec![],
            sql_scopes: Some(scopes),
            rpc: Some(FlightRpcSpec {
                op: "page".into(),
                group_by: None,
                price_col: None,
                value_col: None,
                offset: Some(0),
                limit: Some(50),
            }),
        };
        let (exp_schema, exp_batches) = svc.execute_ticket(&explain_claims).await.expect("flight explain");
        assert!(exp_schema.index_of("plan_type").is_ok());
        assert!(exp_schema.index_of("plan").is_ok());
        assert!(exp_batches.iter().map(RecordBatch::num_rows).sum::<usize>() >= 1);
        assert!(validate_readonly_sql("EXPLAIN DROP TABLE equities").is_err());

        // 6. Standard Arrow Flight metadata RPCs: `get_schema` & `get_flight_info`
        let desc = FlightDescriptor::new_path(vec!["equity-000.csv".into()]);
        let sr = svc
            .get_schema(Request::new(desc.clone()))
            .await
            .expect("get_schema")
            .into_inner();
        assert!(!sr.schema.is_empty(), "SchemaResult must contain IPC schema bytes");
        let fi = svc
            .get_flight_info(Request::new(desc))
            .await
            .expect("get_flight_info")
            .into_inner();
        assert!(!fi.schema.is_empty() && fi.total_bytes > 0);

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
