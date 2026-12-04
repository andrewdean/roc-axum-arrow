//! Standalone Apache Arrow Flight gRPC server backed by Apache DataFusion 46 + Parquet 54.
//!
//! Speaks the exact `FlightTicketClaims` JSON contract forwarded by `roc-axum-arrow` when
//! `FLIGHT_ADDR=http://127.0.0.1:8815` is configured:
//! - Prefers `.parquet` (or companion `<stem>.parquet`) via DataFusion `register_parquet`
//!   for out-of-core predicate pushdown and column pruning.
//! - Shares all query IR ADTs, validated newtypes, SQL AST validation, CLS/SQL typestates,
//!   and DataFusion aggregation logic with `host` via `query-core`.
//! - Provides `--convert-parquet <input.csv> <output.parquet>`, `--health-check`, and `--version`.

use anyhow::{Context, Result, bail};
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, BooleanArray, Date32Array, Float32Array, Float64Array,
    Int64Array, PrimitiveArray, RecordBatch, StringArray, UInt64Array, types::*,
};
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
    functions_aggregate::expr_fn::count,
    logical_expr::{Expr, JoinType, lit},
    prelude::{DataFrame, ParquetReadOptions, SessionConfig, SessionContext},
};
use futures::{SinkExt, Stream, TryStreamExt};
use parquet::{
    arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::Compression,
    file::properties::WriterProperties,
};
use query_core::{
    ACTION_UPLOAD_DATASET, CdcOp, ClsApplied, DataFrameStage, DatasetFormat, DatasetSource,
    FlightRpc, FlightTicketClaims, JoinKind, MAX_UPLOAD_BYTES, PageRange, QueryError, QuerySpec,
    ReadOnlySql, ResolvedSource, SQL_WORKBENCH_DATASET, ScopedSession, SqlTableScope, TableAccess,
    VerifiedPlan, compile_ag_grid_filter, compile_predicate_expr, decode_upload_action_body,
    execute_group_aggregate, execute_kpi_aggregate, extract_i64, infer_csv_schema_no_nulls,
    typed_col,
};
use std::{
    collections::{HashMap, VecDeque},
    fs::File,
    io::BufReader,
    net::SocketAddr,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{Arc, RwLock},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tonic::{Request, Response, Status, Streaming, transport::Server};

const MAX_SQL_ROWS: usize = 50_000;
const DEFAULT_SQL_TABLES: [(&str, &str); 4] = [
    ("equities", "equity-000.csv"),
    ("accounts", "account-000.csv"),
    ("trades", "trades-10m.csv"),
    ("venues", "venues-000.csv"),
];

/// Converts domain [`QueryError`] into an accurate gRPC [`tonic::Status`] code
/// instead of collapsing client/policy errors into `INTERNAL`.
fn query_error_to_status(err: QueryError) -> Status {
    match err {
        QueryError::InvalidDatasetName(_)
        | QueryError::InvalidFilterJson(_)
        | QueryError::MissingSqlQuery
        | QueryError::InvalidSql(_)
        | QueryError::UnknownColumn { .. }
        | QueryError::InvalidTicket(_) => Status::invalid_argument(err.to_string()),
        QueryError::ForbiddenSql | QueryError::DeniedColumn { .. } => {
            Status::permission_denied(err.to_string())
        }
        QueryError::DatasetNotFound(_) => Status::not_found(err.to_string()),
        other => Status::internal(other.to_string()),
    }
}

fn rpc_label(rpc: Option<&FlightRpc>) -> &'static str {
    match rpc {
        Some(FlightRpc::Stream) | None => "stream",
        Some(FlightRpc::Summary { .. }) => "summary",
        Some(FlightRpc::Aggregate { .. }) => "aggregate",
        Some(FlightRpc::PageMeta) => "page_meta",
        Some(FlightRpc::Page { .. }) => "page",
        Some(FlightRpc::LiveCdc) => "live_cdc",
    }
}

fn new_datafusion_ctx() -> SessionContext {
    let mut cfg = SessionConfig::new()
        .with_batch_size(65_536)
        .with_information_schema(true);
    // Emit standard Arrow Utf8 (not Utf8View / IPC type 24) for browser Arrow JS compatibility.
    cfg.options_mut().execution.parquet.schema_force_view_types = false;
    SessionContext::new_with_config(cfg)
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

    async fn register_source(
        &self,
        ctx: &SessionContext,
        table_name: &str,
        source: &DatasetSource,
    ) -> Result<Arc<Schema>, QueryError> {
        match source.resolve_in(&self.data_dir)? {
            ResolvedSource::Parquet(path) => {
                let p_str = path.to_string_lossy();
                ctx.register_parquet(table_name, p_str.as_ref(), ParquetReadOptions::default())
                    .await?;
                let df = ctx.table(table_name).await?;
                Ok(Arc::new(df.schema().as_arrow().clone()))
            }
            ResolvedSource::Csv(path) => {
                if let Ok(guard) = self.csv_cache.read()
                    && let Some((schema, batches)) = guard.get(&path)
                {
                    let mem = MemTable::try_new(schema.clone(), vec![batches.clone()])?;
                    ctx.register_table(table_name, Arc::new(mem))?;
                    return Ok(schema.clone());
                }

                let path_owned = path.clone();
                let (schema, batches) =
                    tokio::task::spawn_blocking(move || read_csv_batches(&path_owned))
                        .await
                        .map_err(|e| QueryError::Io(std::io::Error::other(e.to_string())))??;
                if let Ok(mut guard) = self.csv_cache.write() {
                    guard.insert(path, (schema.clone(), batches.clone()));
                }
                let mem = MemTable::try_new(schema.clone(), vec![batches])?;
                ctx.register_table(table_name, Arc::new(mem))?;
                Ok(schema)
            }
        }
    }

    async fn execute_ticket(
        &self,
        claims: &FlightTicketClaims,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>), QueryError> {
        let ctx = new_datafusion_ctx();

        if claims.dataset == SQL_WORKBENCH_DATASET {
            return self.execute_readonly_sql_ticket(ctx, claims).await;
        }

        let source = DatasetSource::parse(&claims.dataset)?;
        let spec = QuerySpec::parse_json(&claims.filter)?;

        let left_schema = self.register_source(&ctx, "left_tbl", &source).await?;
        let left_df = ctx.table("left_tbl").await?;

        let (df, schema) = match &spec.join {
            Some(join_spec) => {
                let right_source = DatasetSource::parse(&join_spec.right_dataset)?;
                let right_schema = self
                    .register_source(&ctx, "right_tbl", &right_source)
                    .await?;
                let right_df = ctx.table("right_tbl").await?;
                let join_type = match join_spec.join_type {
                    JoinKind::Left => JoinType::Left,
                    JoinKind::Inner => JoinType::Inner,
                };
                let same_key = join_spec.left_key == join_spec.right_key;
                let right_key_alias = if same_key {
                    format!("__r_{}", join_spec.right_key)
                } else {
                    join_spec.right_key.clone()
                };
                let right_df = if same_key {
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
                    right_df.select(exprs)?
                } else {
                    right_df
                };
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
            }
            None => (left_df, left_schema),
        };

        // Apply domain predicates + AG Grid compound filters via shared query-core compiler.
        let combined_filter = spec
            .predicates
            .iter()
            .filter_map(|p| compile_predicate_expr(&schema, p))
            .chain(
                spec.grid_filters()
                    .filter_map(|(c, f)| compile_ag_grid_filter(&schema, c, &f)),
            )
            .reduce(Expr::and);
        let df = match combined_filter {
            Some(expr) => df.filter(expr)?,
            None => df,
        };

        let sort_exprs: Vec<datafusion::logical_expr::SortExpr> = spec
            .effective_sort()
            .iter()
            .filter(|s| schema.index_of(&s.col).is_ok())
            .map(|s| typed_col(&s.col).sort(!s.dir.is_desc(), false))
            .collect();
        let outer_limit = spec.limit.map(|l| l.get());

        // Enforce Cedar CLS at the DataFrame projection layer BEFORE any RPC materializes rows,
        // aggregates, or KPIs (closing summary/aggregate CLS bypass via DataFrameStage typestate).
        let apply_order_and_cls =
            |df: DataFrame, apply_sort: bool, limit_override: Option<(usize, usize)>| -> Result<DataFrameStage<ClsApplied>, QueryError> {
                let df = if apply_sort && !sort_exprs.is_empty() {
                    df.sort(sort_exprs.clone())?
                } else {
                    df
                };
                let df = match limit_override {
                    Some((off, lim)) => df.limit(off, Some(lim))?,
                    None => match outer_limit {
                        Some(lim) => df.limit(0, Some(lim))?,
                        None => df,
                    },
                };
                DataFrameStage::new(df).enforce_cls(&claims.denied_columns)
            };

        match claims.rpc.as_ref().unwrap_or(&FlightRpc::Stream) {
            FlightRpc::Summary {
                price_col,
                value_col,
            } => {
                let cls_stage = apply_order_and_cls(df, outer_limit.is_some(), None)?;
                let cls_schema = cls_stage.arrow_schema();
                let meta = HashMap::from([("flight_pushdown".to_owned(), "summary".to_owned())]);
                let batch = execute_kpi_aggregate(
                    cls_stage.into_dataframe(),
                    &cls_schema,
                    price_col.as_deref(),
                    value_col.as_deref(),
                    Some(meta),
                )
                .await?;
                Ok((batch.schema(), vec![batch]))
            }
            FlightRpc::Aggregate {
                group_by,
                value_col,
            } => {
                let cls_stage = apply_order_and_cls(df, outer_limit.is_some(), None)?;
                let cls_schema = cls_stage.arrow_schema();
                let (agg_schema, batch_opt, total_rows) = execute_group_aggregate(
                    cls_stage.into_dataframe(),
                    &cls_schema,
                    group_by,
                    value_col.as_ref(),
                )
                .await?;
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
            FlightRpc::PageMeta => {
                let cls_schema = DataFrameStage::new(df.clone())
                    .enforce_cls(&claims.denied_columns)?
                    .arrow_schema();
                let cnt_batches = df
                    .aggregate(vec![], vec![count(lit(1i64)).alias("n")])?
                    .collect()
                    .await?;
                let raw_total = cnt_batches
                    .first()
                    .filter(|b| b.num_rows() > 0)
                    .map_or(0, |b| extract_i64(b.column(0).as_ref(), 0).max(0) as usize);
                let total_rows = outer_limit.map_or(raw_total, |cap| raw_total.min(cap));
                let meta_schema = with_metadata(
                    &cls_schema,
                    &[
                        ("flight_pushdown", "page_meta".to_owned()),
                        ("total_rows", total_rows.to_string()),
                    ],
                );
                Ok((
                    meta_schema.clone(),
                    vec![RecordBatch::new_empty(meta_schema)],
                ))
            }
            FlightRpc::Page { offset, limit } => {
                let range = PageRange::from_offset_limit(*offset, (*limit).min(10_000));
                let cls_schema = DataFrameStage::new(df.clone())
                    .enforce_cls(&claims.denied_columns)?
                    .arrow_schema();
                let page_schema =
                    with_metadata(&cls_schema, &[("flight_pushdown", "page".to_owned())]);

                let eff_limit = match outer_limit {
                    Some(cap) if range.start() >= cap => 0,
                    Some(cap) => range.len().min(cap - range.start()),
                    None => range.len(),
                };
                if eff_limit == 0 {
                    return Ok((
                        page_schema.clone(),
                        vec![RecordBatch::new_empty(page_schema)],
                    ));
                }

                let cls_stage = apply_order_and_cls(df, true, Some((range.start(), eff_limit)))?;
                let raw_batches = cls_stage.into_dataframe().collect().await?;
                Ok((
                    page_schema.clone(),
                    retag_non_empty_batches(raw_batches, &page_schema)?,
                ))
            }
            FlightRpc::Stream | FlightRpc::LiveCdc => {
                let cls_stage = apply_order_and_cls(df, true, None)?;
                let out_schema = cls_stage.arrow_schema();
                let mut batches = cls_stage.into_dataframe().collect().await?;
                if batches.is_empty() {
                    batches.push(RecordBatch::new_empty(out_schema.clone()));
                }
                Ok((out_schema, batches))
            }
        }
    }

    async fn build_scoped_sql_session(
        &self,
        ctx: SessionContext,
        scopes: Option<&HashMap<String, SqlTableScope>>,
    ) -> Result<ScopedSession, QueryError> {
        match scopes {
            Some(scopes) => {
                let mut entries: Vec<(&String, &SqlTableScope)> = scopes.iter().collect();
                entries.sort_by(|a, b| a.0.cmp(b.0));

                for (alias, scope) in entries {
                    let TableAccess::Allowed {
                        predicates,
                        denied_columns,
                    } = &scope.access
                    else {
                        continue;
                    };
                    let source_str = if !scope.source.is_empty() {
                        scope.source.as_str()
                    } else if let Some(&(_, default_src)) =
                        DEFAULT_SQL_TABLES.iter().find(|&&(a, _)| a == alias.as_str())
                    {
                        default_src
                    } else {
                        continue;
                    };
                    let Ok(source) = DatasetSource::parse(source_str) else {
                        continue;
                    };
                    if predicates.is_empty() && denied_columns.is_empty() {
                        let _ = self.register_source(&ctx, alias, &source).await;
                        continue;
                    }
                    let raw_name = format!("__raw_{alias}");
                    let Ok(raw_schema) = self.register_source(&ctx, &raw_name, &source).await
                    else {
                        continue;
                    };
                    let Ok(df) = ctx.table(&raw_name).await else {
                        let _ = ctx.deregister_table(&raw_name);
                        continue;
                    };
                    let combined = predicates
                        .iter()
                        .filter_map(|p| compile_predicate_expr(&raw_schema, p))
                        .reduce(Expr::and);
                    let df = match combined {
                        Some(expr) => df.filter(expr)?,
                        None => df,
                    };
                    let cls_stage = DataFrameStage::new(df).enforce_cls(denied_columns)?;
                    if cls_stage.arrow_schema().fields().is_empty() {
                        let _ = ctx.deregister_table(&raw_name);
                        continue;
                    }
                    let view =
                        ViewTable::new(cls_stage.into_dataframe().into_unoptimized_plan(), None);
                    let _ = ctx.deregister_table(&raw_name);
                    ctx.register_table(alias.as_str(), Arc::new(view))?;
                }
            }
            None => {
                for (alias, src) in DEFAULT_SQL_TABLES {
                    if let Ok(source) = DatasetSource::parse(src) {
                        let _ = self.register_source(&ctx, alias, &source).await;
                    }
                }
            }
        }
        Ok(ScopedSession::from_registered(ctx))
    }

    async fn execute_readonly_sql_ticket(
        &self,
        ctx: SessionContext,
        claims: &FlightTicketClaims,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>), QueryError> {
        let spec = QuerySpec::parse_json(&claims.filter)?;
        let raw_sql = spec.sql.as_deref().ok_or(QueryError::MissingSqlQuery)?;
        let query = ReadOnlySql::parse(raw_sql)?;

        let session = self
            .build_scoped_sql_session(ctx, claims.sql_scopes.as_ref())
            .await?;
        let plan: VerifiedPlan = session.plan(&query).await?;
        let rpc = claims.rpc.as_ref().unwrap_or(&FlightRpc::Stream);

        if plan.is_explain() {
            let schema = plan.arrow_schema();
            let raw_batches = plan.collect_limited(MAX_SQL_ROWS).await?;
            let total_rows: usize = raw_batches.iter().map(RecordBatch::num_rows).sum();
            return dispatch_sql_explain_rpc(schema, raw_batches, total_rows, rpc).await;
        }

        let schema = plan.arrow_schema();
        let df = plan.into_dataframe().limit(0, Some(MAX_SQL_ROWS))?;
        dispatch_sql_query_rpc(df, schema, rpc).await
    }

    /// Samples up to 512 rows matching the verified ticket's predicates, joins, and Cedar RLS
    /// so synthesized live CDC batches strictly satisfy every active filter and RLS constraint.
    async fn sample_for_live_cdc(
        &self,
        claims: &FlightTicketClaims,
    ) -> Result<(Arc<Schema>, Option<RecordBatch>), QueryError> {
        let spec = QuerySpec::parse_json(&claims.filter)?.without_limit();
        let filter_without_limit = serde_json::to_string(&spec)?;
        let sample_claims = FlightTicketClaims {
            filter: filter_without_limit,
            sql_scopes: None,
            rpc: Some(FlightRpc::Page {
                offset: 0,
                limit: 512,
            }),
            ..claims.clone()
        };
        let (schema, batches) = self.execute_ticket(&sample_claims).await?;
        let non_empty: Vec<RecordBatch> = batches
            .into_iter()
            .filter(|b| b.num_rows() > 0)
            .collect();
        let combined = match non_empty.as_slice() {
            [] => None,
            [_] => non_empty.into_iter().next(),
            many => Some(datafusion::arrow::compute::concat_batches(&schema, many)?),
        };
        Ok((schema, combined))
    }
}

async fn dispatch_sql_explain_rpc(
    schema: Arc<Schema>,
    raw_batches: Vec<RecordBatch>,
    total_rows: usize,
    rpc: &FlightRpc,
) -> Result<(Arc<Schema>, Vec<RecordBatch>), QueryError> {
    match rpc {
        FlightRpc::Summary { .. } => {
            let mem = MemTable::try_new(schema.clone(), vec![raw_batches])?;
            let sctx = SessionContext::new();
            sctx.register_table("exp_rows", Arc::new(mem))?;
            let sdf = sctx.table("exp_rows").await?;
            let meta = HashMap::from([("flight_pushdown".to_owned(), "summary".to_owned())]);
            let batch = execute_kpi_aggregate(sdf, &schema, None, None, Some(meta)).await?;
            Ok((batch.schema(), vec![batch]))
        }
        FlightRpc::PageMeta => {
            let meta_schema = with_metadata(
                &schema,
                &[
                    ("flight_pushdown", "page_meta".to_owned()),
                    ("total_rows", total_rows.to_string()),
                ],
            );
            Ok((
                meta_schema.clone(),
                vec![RecordBatch::new_empty(meta_schema)],
            ))
        }
        FlightRpc::Page { .. } => {
            let page_schema = with_metadata(&schema, &[("flight_pushdown", "page".to_owned())]);
            Ok((
                page_schema.clone(),
                retag_non_empty_batches(raw_batches, &page_schema)?,
            ))
        }
        _ => {
            let mut out = raw_batches;
            if out.is_empty() {
                out.push(RecordBatch::new_empty(schema.clone()));
            }
            Ok((schema, out))
        }
    }
}

async fn dispatch_sql_query_rpc(
    df: DataFrame,
    schema: Arc<Schema>,
    rpc: &FlightRpc,
) -> Result<(Arc<Schema>, Vec<RecordBatch>), QueryError> {
    match rpc {
        FlightRpc::Summary {
            price_col,
            value_col,
        } => {
            let meta = HashMap::from([("flight_pushdown".to_owned(), "summary".to_owned())]);
            let batch = execute_kpi_aggregate(
                df,
                &schema,
                price_col.as_deref(),
                value_col.as_deref(),
                Some(meta),
            )
            .await?;
            Ok((batch.schema(), vec![batch]))
        }
        FlightRpc::Aggregate {
            group_by,
            value_col,
        } => {
            let (agg_schema, batch_opt, total_rows) =
                execute_group_aggregate(df, &schema, group_by, value_col.as_ref()).await?;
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
        FlightRpc::PageMeta => {
            let cnt_batches = df
                .aggregate(vec![], vec![count(lit(1i64)).alias("n")])?
                .collect()
                .await?;
            let total_rows = cnt_batches
                .first()
                .filter(|b| b.num_rows() > 0)
                .map_or(0, |b| extract_i64(b.column(0).as_ref(), 0).max(0) as usize);
            let meta_schema = with_metadata(
                &schema,
                &[
                    ("flight_pushdown", "page_meta".to_owned()),
                    ("total_rows", total_rows.to_string()),
                ],
            );
            Ok((
                meta_schema.clone(),
                vec![RecordBatch::new_empty(meta_schema)],
            ))
        }
        FlightRpc::Page { offset, limit } => {
            let range = PageRange::from_offset_limit(*offset, (*limit).min(10_000));
            let page_schema = with_metadata(&schema, &[("flight_pushdown", "page".to_owned())]);
            let raw_batches = df
                .limit(range.start(), Some(range.len()))?
                .collect()
                .await?;
            Ok((
                page_schema.clone(),
                retag_non_empty_batches(raw_batches, &page_schema)?,
            ))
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

fn with_metadata(schema: &Schema, extra: &[(&str, String)]) -> Arc<Schema> {
    let mut meta = schema.metadata().clone();
    for (k, v) in extra {
        meta.insert((*k).to_owned(), v.clone());
    }
    Arc::new(Schema::new_with_metadata(schema.fields().clone(), meta))
}

fn retag_non_empty_batches(
    raw_batches: Vec<RecordBatch>,
    target_schema: &Arc<Schema>,
) -> Result<Vec<RecordBatch>, QueryError> {
    let mut out: Vec<RecordBatch> = raw_batches
        .into_iter()
        .filter(|b| b.num_rows() > 0)
        .map(|b| RecordBatch::try_new(target_schema.clone(), b.columns().to_vec()))
        .collect::<Result<_, _>>()?;
    if out.is_empty() {
        out.push(RecordBatch::new_empty(target_schema.clone()));
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Synthetic Live CDC Generator (Functional Core + Generic Primitive Sampler)
// ---------------------------------------------------------------------------

struct XorShift64(u64);

impl XorShift64 {
    fn from_clock() -> Self {
        let seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x9e37_79b9_7f4a_7c15)
            | 1;
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn jitter_bps_f64(&mut self) -> f64 {
        ((self.next_u64() % 101) as f64 - 50.0) / 10_000.0
    }

    fn jitter_bps_f32(&mut self) -> f32 {
        ((self.next_u64() % 101) as f32 - 50.0) / 10_000.0
    }
}

fn make_cdc_schema(base: &Schema) -> Arc<Schema> {
    let fields: Vec<Arc<Field>> = base
        .fields()
        .iter()
        .cloned()
        .chain(std::iter::once(Arc::new(Field::new(
            "__cdc_op",
            DataType::Utf8,
            false,
        ))))
        .collect();
    let mut meta = base.metadata().clone();
    meta.insert("flight_pushdown".to_owned(), "live_cdc".to_owned());
    Arc::new(Schema::new_with_metadata(fields, meta))
}

fn attach_cdc_op(
    cdc_schema: &Arc<Schema>,
    batch: &RecordBatch,
    op: CdcOp,
) -> Result<RecordBatch, QueryError> {
    let op_col: ArrayRef = Arc::new(StringArray::from_iter_values(std::iter::repeat_n(
        op.as_str(),
        batch.num_rows(),
    )));
    let cols: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .cloned()
        .chain(std::iter::once(op_col))
        .collect();
    Ok(RecordBatch::try_new(cdc_schema.clone(), cols)?)
}

fn sample_primitive<T: ArrowPrimitiveType>(
    src: &dyn Array,
    indices: &[usize],
    default: T::Native,
) -> ArrayRef {
    let arr = src.as_any().downcast_ref::<PrimitiveArray<T>>();
    Arc::new(PrimitiveArray::<T>::from_iter_values(
        indices.iter().map(|&idx| {
            arr.and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                .unwrap_or(default)
        }),
    ))
}

fn synthesize_cdc_batch(
    schema: &Arc<Schema>,
    sample: &RecordBatch,
    num_rows: usize,
    next_id: &mut i64,
    rng: &mut XorShift64,
) -> Result<RecordBatch, QueryError> {
    let sample_rows = sample.num_rows().max(1);
    let pick_indices: Vec<usize> = (0..num_rows)
        .map(|_| (rng.next_u64() as usize) % sample_rows)
        .collect();
    let id_col_idx = schema
        .fields()
        .iter()
        .position(|f| matches!(f.data_type(), DataType::Int64 | DataType::UInt64));

    let cols: Vec<ArrayRef> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(col_idx, field)| {
            let src_col = sample.column(col_idx).as_ref();
            let is_id_col = id_col_idx == Some(col_idx);
            match field.data_type() {
                DataType::Int64 if is_id_col => {
                    let start = *next_id;
                    *next_id += num_rows as i64;
                    Arc::new(Int64Array::from_iter_values(start..(start + num_rows as i64)))
                        as ArrayRef
                }
                DataType::UInt64 if is_id_col => {
                    let start = *next_id as u64;
                    *next_id += num_rows as i64;
                    Arc::new(UInt64Array::from_iter_values(start..(start + num_rows as u64)))
                }
                DataType::Int64 => sample_primitive::<Int64Type>(src_col, &pick_indices, 100),
                DataType::UInt64 => sample_primitive::<UInt64Type>(src_col, &pick_indices, 100),
                DataType::Int32 => sample_primitive::<Int32Type>(src_col, &pick_indices, 0),
                DataType::Int16 => sample_primitive::<Int16Type>(src_col, &pick_indices, 0),
                DataType::Int8 => sample_primitive::<Int8Type>(src_col, &pick_indices, 0),
                DataType::UInt32 => sample_primitive::<UInt32Type>(src_col, &pick_indices, 0),
                DataType::UInt16 => sample_primitive::<UInt16Type>(src_col, &pick_indices, 0),
                DataType::UInt8 => sample_primitive::<UInt8Type>(src_col, &pick_indices, 0),
                DataType::Date32 => {
                    let arr = src_col.as_any().downcast_ref::<Date32Array>();
                    Arc::new(Date32Array::from_iter(pick_indices.iter().map(|&idx| {
                        Some(
                            arr.and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                                .unwrap_or(19_000),
                        )
                    })))
                }
                DataType::Float64 => {
                    let arr = src_col.as_any().downcast_ref::<Float64Array>();
                    Arc::new(Float64Array::from_iter_values(pick_indices.iter().map(
                        |&idx| {
                            let base = arr
                                .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                                .unwrap_or(100.0);
                            (((base * (1.0 + rng.jitter_bps_f64())) * 100.0).round() / 100.0)
                                .max(0.01)
                        },
                    )))
                }
                DataType::Float32 => {
                    let arr = src_col.as_any().downcast_ref::<Float32Array>();
                    Arc::new(Float32Array::from_iter_values(pick_indices.iter().map(
                        |&idx| {
                            let base = arr
                                .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                                .unwrap_or(100.0);
                            ((base * (1.0 + rng.jitter_bps_f32())) * 100.0).round() / 100.0
                        },
                    )))
                }
                DataType::Boolean => {
                    let arr = src_col.as_any().downcast_ref::<BooleanArray>();
                    Arc::new(BooleanArray::from_iter(pick_indices.iter().map(|&idx| {
                        Some(
                            arr.and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                                .unwrap_or(false),
                        )
                    })))
                }
                _ => {
                    let arr = src_col.as_any().downcast_ref::<StringArray>();
                    Arc::new(StringArray::from_iter_values(pick_indices.iter().map(
                        |&idx| {
                            arr.and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                                .unwrap_or("")
                        },
                    )))
                }
            }
        })
        .collect();
    Ok(RecordBatch::try_new(schema.clone(), cols)?)
}

// ---------------------------------------------------------------------------
// Tonic Arrow Flight gRPC Service
// ---------------------------------------------------------------------------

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
        let mut sources: Vec<DatasetSource> = std::fs::read_dir(&self.data_dir)
            .into_iter()
            .flatten()
            .flatten()
            .filter_map(|e| DatasetSource::parse(e.file_name().to_string_lossy()).ok())
            .collect();
        sources.sort();

        #[allow(clippy::result_large_err)]
        let infos: Vec<Result<FlightInfo, Status>> = sources
            .into_iter()
            .map(|src| {
                Ok(FlightInfo::new()
                    .with_descriptor(FlightDescriptor::new_path(vec![src.to_string()])))
            })
            .collect();
        Ok(Response::new(Box::pin(futures::stream::iter(infos))))
    }

    async fn get_flight_info(
        &self,
        request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        let desc = request.into_inner();
        let raw_dataset = desc
            .path
            .first()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Status::invalid_argument("FlightDescriptor.path must specify a dataset")
            })?;
        let source = DatasetSource::parse(raw_dataset).map_err(query_error_to_status)?;
        let resolved = source
            .resolve_in(&self.data_dir)
            .map_err(query_error_to_status)?;
        let total_bytes = std::fs::metadata(resolved.path())
            .map(|m| m.len() as i64)
            .unwrap_or(-1);
        let ctx = new_datafusion_ctx();
        let schema = self
            .register_source(&ctx, "tbl", &source)
            .await
            .map_err(query_error_to_status)?;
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
        let raw_dataset = desc
            .path
            .first()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                Status::invalid_argument("FlightDescriptor.path must specify a dataset")
            })?;
        let source = DatasetSource::parse(raw_dataset).map_err(query_error_to_status)?;
        let ctx = new_datafusion_ctx();
        let schema = self
            .register_source(&ctx, "tbl", &source)
            .await
            .map_err(query_error_to_status)?;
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
        use query_core::telemetry::{OpenTelemetrySpanExt as _, extract_grpc_parent_context};
        use tracing::Instrument as _;

        let (parent_cx, req_id) = extract_grpc_parent_context(request.metadata());
        let raw_bytes = request.into_inner().ticket;
        let claims: FlightTicketClaims = serde_json::from_slice(&raw_bytes).map_err(|e| {
            Status::invalid_argument(format!("invalid FlightTicketClaims JSON: {e}"))
        })?;

        let t0 = Instant::now();
        let op_label = rpc_label(claims.rpc.as_ref());
        let span = tracing::info_span!(
            "flight_do_get",
            request_id = req_id.as_deref().unwrap_or(""),
            dataset = %claims.dataset,
            role = %claims.role,
            op = %op_label,
        );
        let _ = span.set_parent(parent_cx);

        async move {
            if matches!(claims.rpc, Some(FlightRpc::LiveCdc)) {
                let (base_schema, sample_opt) = self
                    .sample_for_live_cdc(&claims)
                    .await
                    .map_err(query_error_to_status)?;
                let cdc_schema = make_cdc_schema(&base_schema);
                let (mut tx, rx) =
                    futures::channel::mpsc::channel::<Result<RecordBatch, FlightError>>(16);
                tracing::info!(
                    op = "live_cdc",
                    dataset = %claims.dataset,
                    sample_rows = sample_opt.as_ref().map_or(0, RecordBatch::num_rows),
                    elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0,
                    "flight do_get started"
                );

                let cdc_schema_task = cdc_schema.clone();
                tokio::spawn(async move {
                    let Some(sample) = sample_opt.filter(|s| s.num_rows() > 0) else {
                        return;
                    };
                    let mut ticker = tokio::time::interval(Duration::from_millis(400));
                    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    let mut next_id: i64 = 10_000_001;
                    let mut rng = XorShift64::from_clock();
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
                            attach_cdc_op(&cdc_schema_task, &upsert_raw, CdcOp::Upsert)
                            && tx.send(Ok(upsert_tagged)).await.is_err()
                        {
                            break;
                        }
                        if tick_num.is_multiple_of(3)
                            && let Some(old_raw) = recent.pop_front()
                        {
                            let rem_raw = old_raw.slice(0, 1);
                            if let Ok(rem_tagged) =
                                attach_cdc_op(&cdc_schema_task, &rem_raw, CdcOp::Remove)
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
                return Ok(Response::new(Box::pin(flight_data_stream) as Self::DoGetStream));
            }

            let (schema, batches) = self
                .execute_ticket(&claims)
                .await
                .map_err(query_error_to_status)?;

            let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            tracing::info!(
                op = %op_label,
                dataset = %claims.dataset,
                wire_rows = total_rows,
                elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0,
                "flight do_get completed"
            );

            let batch_stream =
                futures::stream::iter(batches.into_iter().map(Ok::<RecordBatch, FlightError>));
            let flight_data_stream = FlightDataEncoderBuilder::new()
                .with_schema(schema)
                .build(batch_stream)
                .map_err(|e| Status::internal(e.to_string()));

            Ok(Response::new(Box::pin(flight_data_stream) as Self::DoGetStream))
        }
        .instrument(span)
        .await
    }

    async fn do_put(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        Err(Status::unimplemented("do_put not implemented"))
    }

    async fn do_action(
        &self,
        request: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        use query_core::telemetry::{OpenTelemetrySpanExt as _, extract_grpc_parent_context};
        use tracing::Instrument as _;

        let (parent_cx, req_id) = extract_grpc_parent_context(request.metadata());
        let action = request.into_inner();
        if action.r#type != ACTION_UPLOAD_DATASET {
            return Err(Status::unimplemented(format!(
                "unsupported Flight action '{}'",
                action.r#type
            )));
        }

        let (source, payload_slice) =
            decode_upload_action_body(action.body.as_ref()).map_err(query_error_to_status)?;
        let payload = action.body.slice_ref(payload_slice);
        let data_dir = self.data_dir.clone();
        let csv_cache = self.csv_cache.clone();
        let dataset_name = source.as_str().to_owned();
        let format_label = match source.format() {
            DatasetFormat::Parquet => "parquet",
            DatasetFormat::Csv => "csv",
        };
        let size_bytes = payload.len();

        let span = tracing::info_span!(
            "flight_do_action_upload",
            request_id = req_id.as_deref().unwrap_or(""),
            dataset = %dataset_name,
            format = %format_label,
            size_bytes = size_bytes,
        );
        let _ = span.set_parent(parent_cx);

        async move {
            let source_for_task = source.clone();
            let row_count = tokio::task::spawn_blocking(move || {
                validate_and_persist_upload(&data_dir, &source_for_task, payload)
            })
            .await
            .map_err(|e| Status::internal(format!("upload task panicked: {e}")))?
            .map_err(query_error_to_status)?;

            // Evict any cached CSV for this dataset (and its stem companion) so queries see new rows immediately.
            let target_path = self.data_dir.join(source.as_str());
            let csv_companion = self.data_dir.join(format!("{}.csv", source.stem()));
            if let Ok(mut guard) = csv_cache.write() {
                guard.remove(&target_path);
                guard.remove(&csv_companion);
            }

            tracing::info!(
                dataset = %dataset_name,
                format = %format_label,
                row_count = row_count,
                size_bytes = size_bytes,
                "persisted uploaded dataset via Arrow Flight DoAction"
            );

            let resp_json = serde_json::to_vec(&serde_json::json!({
                "uploaded": true,
                "dataset": dataset_name,
                "format": format_label,
                "row_count": row_count,
                "size_bytes": size_bytes,
            }))
            .map_err(|e| Status::internal(format!("failed to encode upload result: {e}")))?;

            let stream = futures::stream::once(async move {
                Ok(arrow_flight::Result {
                    body: resp_json.into(),
                })
            });
            Ok(Response::new(Box::pin(stream) as Self::DoActionStream))
        }
        .instrument(span)
        .await
    }

    async fn list_actions(
        &self,
        _request: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        let actions = vec![Ok(ActionType {
            r#type: ACTION_UPLOAD_DATASET.to_owned(),
            description:
                "Validate and atomically persist a .csv or .parquet dataset into DATA_DIR"
                    .to_owned(),
        })];
        Ok(Response::new(
            Box::pin(futures::stream::iter(actions)) as Self::ListActionsStream
        ))
    }

    async fn do_exchange(
        &self,
        _request: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("do_exchange not implemented"))
    }
}

fn validate_and_persist_upload(
    data_dir: &Path,
    source: &DatasetSource,
    payload: tonic::codegen::Bytes,
) -> Result<usize, QueryError> {
    let row_count = match source.format() {
        DatasetFormat::Parquet => {
            if payload.len() < 8
                || &payload[..4] != b"PAR1"
                || &payload[payload.len() - 4..] != b"PAR1"
            {
                return Err(QueryError::InvalidDatasetName(
                    "corrupt Parquet upload: missing PAR1 magic header/footer".into(),
                ));
            }
            let builder =
                ParquetRecordBatchReaderBuilder::try_new(payload.clone()).map_err(|e| {
                    QueryError::InvalidDatasetName(format!(
                        "corrupt Parquet upload: failed to read metadata: {e}"
                    ))
                })?;
            builder.metadata().file_metadata().num_rows().max(0) as usize
        }
        DatasetFormat::Csv => {
            std::str::from_utf8(payload.as_ref())
                .map_err(|e| QueryError::InvalidDatasetName(format!("non-UTF-8 CSV upload: {e}")))?;
            let mut cursor = std::io::Cursor::new(payload.as_ref());
            let (raw_schema, _) = arrow_csv::reader::Format::default()
                .with_header(true)
                .infer_schema(&mut cursor, Some(1024))
                .map_err(|e| QueryError::InvalidDatasetName(format!("invalid CSV schema: {e}")))?;
            if raw_schema.fields().is_empty() {
                return Err(QueryError::InvalidDatasetName(
                    "CSV upload has no header columns".into(),
                ));
            }
            let fields: Vec<Field> = raw_schema
                .fields()
                .iter()
                .map(|f| {
                    if matches!(f.data_type(), DataType::Null) {
                        Field::new(f.name(), DataType::Utf8, true)
                    } else {
                        (**f).clone()
                    }
                })
                .collect();
            let schema = Arc::new(Schema::new(fields));
            let reader = arrow_csv::ReaderBuilder::new(schema)
                .with_header(true)
                .build(std::io::Cursor::new(payload.as_ref()))
                .map_err(|e| QueryError::InvalidDatasetName(format!("invalid CSV payload: {e}")))?;
            let mut rows = 0usize;
            for batch in reader {
                let b = batch
                    .map_err(|e| QueryError::InvalidDatasetName(format!("invalid CSV row: {e}")))?;
                rows += b.num_rows();
            }
            rows
        }
    };

    let target_path = data_dir.join(source.as_str());
    let tmp_name = format!(
        ".flight-upload-{}-{}.tmp",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let tmp_path = data_dir.join(tmp_name);
    std::fs::write(&tmp_path, payload.as_ref())?;
    if let Err(err) = std::fs::rename(&tmp_path, &target_path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(QueryError::Io(err));
    }
    Ok(row_count)
}

fn read_csv_batches(path: &Path) -> Result<(Arc<Schema>, Vec<RecordBatch>), QueryError> {
    let schema = Arc::new(infer_csv_schema_no_nulls(path)?);
    let file = File::open(path)?;
    let reader = BufReader::with_capacity(1 << 20, file);
    let csv_reader = arrow_csv::ReaderBuilder::new(schema.clone())
        .with_header(true)
        .with_batch_size(65_536)
        .build(reader)?;
    let batches: Vec<RecordBatch> = csv_reader
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .filter(|b| b.num_rows() > 0)
        .collect();
    Ok((schema, batches))
}

/// Streams a CSV file directly into a Zstd-compressed Apache Parquet file with 500k-row groups
/// for fast out-of-core DataFusion predicate pushdown and row-group pruning.
fn convert_csv_to_parquet(input_csv: &Path, output_parquet: &Path) -> Result<()> {
    let t0 = Instant::now();
    let in_bytes = std::fs::metadata(input_csv)?.len();
    let schema = Arc::new(infer_csv_schema_no_nulls(input_csv)?);

    let file = File::open(input_csv)?;
    let reader = BufReader::with_capacity(2 << 20, file);
    let csv_reader = arrow_csv::ReaderBuilder::new(schema.clone())
        .with_header(true)
        .with_batch_size(65_536)
        .build(reader)?;

    let out_file = File::create(output_parquet)?;
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .set_max_row_group_row_count(Some(500_000))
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

// ---------------------------------------------------------------------------
// CLI & TLS Configuration ADTs (Make Illegal States Unrepresentable)
// ---------------------------------------------------------------------------

enum TlsConfig {
    Plaintext,
    Tls {
        cert: PathBuf,
        key: PathBuf,
        client_ca: Option<PathBuf>,
    },
}

struct ServerConfig {
    bind_addr: SocketAddr,
    data_dir: PathBuf,
    tls: TlsConfig,
}

enum CliCommand {
    Version,
    HealthCheck { target: String },
    ConvertParquet { input: PathBuf, output: PathBuf },
    Serve(ServerConfig),
}

fn env_non_empty(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
}

impl CliCommand {
    fn parse_from_env() -> Result<Self> {
        let args: Vec<String> = std::env::args().collect();
        match args.get(1).map(String::as_str) {
            Some("--version" | "-V") => Ok(Self::Version),
            Some("--health-check") => {
                let target = args
                    .get(2)
                    .cloned()
                    .or_else(|| env_non_empty("FLIGHT_ADDR"))
                    .unwrap_or_else(|| "http://127.0.0.1:8815".into());
                Ok(Self::HealthCheck { target })
            }
            Some("--convert-parquet") => {
                let input = args
                    .get(2)
                    .context("usage: flight-server --convert-parquet <input.csv> <output.parquet>")?;
                let output = args
                    .get(3)
                    .context("usage: flight-server --convert-parquet <input.csv> <output.parquet>")?;
                Ok(Self::ConvertParquet {
                    input: PathBuf::from(input),
                    output: PathBuf::from(output),
                })
            }
            _ => {
                let bind_addr: SocketAddr = env_non_empty("FLIGHT_BIND_ADDR")
                    .unwrap_or_else(|| "127.0.0.1:8815".into())
                    .parse()
                    .context("invalid FLIGHT_BIND_ADDR")?;
                let data_dir =
                    PathBuf::from(env_non_empty("DATA_DIR").unwrap_or_else(|| ".".into()));
                let tls = match (env_non_empty("FLIGHT_TLS_CERT"), env_non_empty("FLIGHT_TLS_KEY")) {
                    (Some(cert), Some(key)) => TlsConfig::Tls {
                        cert: PathBuf::from(cert),
                        key: PathBuf::from(key),
                        client_ca: env_non_empty("FLIGHT_TLS_CLIENT_CA").map(PathBuf::from),
                    },
                    (None, None) => TlsConfig::Plaintext,
                    _ => bail!("both FLIGHT_TLS_CERT and FLIGHT_TLS_KEY must be set to enable TLS"),
                };
                Ok(Self::Serve(ServerConfig {
                    bind_addr,
                    data_dir,
                    tls,
                }))
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    match CliCommand::parse_from_env()? {
        CliCommand::Version => {
            println!("roc-arrow-flight-server 2.11.0");
            Ok(())
        }
        CliCommand::HealthCheck { target } => {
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
            Ok(())
        }
        CliCommand::ConvertParquet { input, output } => convert_csv_to_parquet(&input, &output),
        CliCommand::Serve(cfg) => {
            let _telemetry = query_core::telemetry::init_telemetry("roc-arrow-flight-server");
            let svc = DataFusionFlightService::new(&cfg.data_dir);
            let mut builder = match &cfg.tls {
                TlsConfig::Tls {
                    cert,
                    key,
                    client_ca,
                } => {
                    use tonic::transport::{Certificate, Identity, ServerTlsConfig};
                    let cert_pem = std::fs::read(cert)
                        .with_context(|| format!("failed to read {}", cert.display()))?;
                    let key_pem = std::fs::read(key)
                        .with_context(|| format!("failed to read {}", key.display()))?;
                    let tls = ServerTlsConfig::new().identity(Identity::from_pem(cert_pem, key_pem));
                    let (tls, mode) = match client_ca {
                        Some(ca_path) => {
                            let ca_pem = std::fs::read(ca_path).with_context(|| {
                                format!("failed to read {}", ca_path.display())
                            })?;
                            (tls.client_ca_root(Certificate::from_pem(ca_pem)), "mTLS")
                        }
                        None => (tls, "TLS"),
                    };
                    tracing::info!(
                        bind_addr = %cfg.bind_addr,
                        tls = %mode,
                        data_dir = %cfg.data_dir.display(),
                        "Apache DataFusion Arrow Flight gRPC server listening"
                    );
                    Server::builder().tls_config(tls)?
                }
                TlsConfig::Plaintext => {
                    tracing::info!(
                        bind_addr = %cfg.bind_addr,
                        tls = "plaintext",
                        data_dir = %cfg.data_dir.display(),
                        "Apache DataFusion Arrow Flight gRPC server listening"
                    );
                    Server::builder()
                }
            };

            builder
                .add_service(
                    FlightServiceServer::new(svc)
                        .max_decoding_message_size(MAX_UPLOAD_BYTES + 1024 * 1024),
                )
                .serve_with_shutdown(cfg.bind_addr, shutdown_signal())
                .await?;
            tracing::info!("flight-server shut down cleanly");
            Ok(())
        }
    }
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
        () = ctrl_c => tracing::info!(signal = "SIGINT", "flight-server shutting down"),
        () = terminate => tracing::info!(signal = "SIGTERM", "flight-server shutting down"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use query_core::{ColumnName, ColumnSelector, Predicate, PredicateOp};

    fn test_claims(dataset: &str, filter: &str, rpc: Option<FlightRpc>) -> FlightTicketClaims {
        FlightTicketClaims {
            session_id: "s_test".into(),
            principal: "admin".into(),
            role: "admin".into(),
            dataset: dataset.into(),
            filter: filter.into(),
            exp_unix: 9_999_999_999,
            denied_columns: vec![],
            sql_scopes: None,
            rpc,
        }
    }

    #[tokio::test]
    async fn flight_service_executes_ticket_and_converts_parquet() {
        let tmp = std::env::temp_dir().join(format!("flight_srv_test_{}", std::process::id()));
        let _ = std::fs::create_dir_all(&tmp);
        let pq_path = tmp.join("equity-000.parquet");

        convert_csv_to_parquet(Path::new("../equity-000.csv"), &pq_path)
            .expect("convert csv to parquet");

        let svc = DataFusionFlightService::new(&tmp);
        let base_filter = r#"{"predicates":[{"col":"share_class","op":"eq","val":"PREFERRED"}]}"#;
        let claims = test_claims("equity-000.csv", base_filter, None);
        let (_, batches) = svc.execute_ticket(&claims).await.expect("execute_ticket");
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 6);

        // 1. Pushdown `summary`: unified KPI schema (`avg_val`, `min_val`, `max_val`)
        let sum_claims = test_claims(
            "equity-000.csv",
            base_filter,
            Some(FlightRpc::Summary {
                price_col: None,
                value_col: Some("shares_outstanding".into()),
            }),
        );
        let (sum_schema, sum_batches) = svc.execute_ticket(&sum_claims).await.expect("summary");
        assert_eq!(
            sum_schema.metadata().get("flight_pushdown").map(String::as_str),
            Some("summary")
        );
        assert!(sum_schema.index_of("avg_val").is_ok());
        assert_eq!(sum_batches.len(), 1);
        assert_eq!(sum_batches[0].num_rows(), 1);
        assert_eq!(extract_i64(sum_batches[0].column(0).as_ref(), 0), 6);

        // 2. Pushdown `aggregate`: supports both named and `__auto__` selectors
        let agg_claims = test_claims(
            "equity-000.csv",
            base_filter,
            Some(FlightRpc::Aggregate {
                group_by: ColumnSelector::Named(ColumnName::new("share_class")),
                value_col: Some(ColumnSelector::Named(ColumnName::new("shares_outstanding"))),
            }),
        );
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

        // 2b. CLS prevents aggregate on denied column
        let cls_agg_claims = test_claims(
            "equity-000.csv",
            base_filter,
            Some(FlightRpc::Aggregate {
                group_by: ColumnSelector::Named(ColumnName::new("par_value")),
                value_col: None,
            }),
        )
        .with_denied_columns(vec!["par_value".into()]);
        let (_, cls_agg_batches) = svc.execute_ticket(&cls_agg_claims).await.expect("cls agg");
        assert_eq!(cls_agg_batches[0].num_rows(), 0);

        // 3. Pushdown `page_meta` + `page` with CLS `denied_columns`
        let meta_claims =
            test_claims("equity-000.csv", base_filter, Some(FlightRpc::PageMeta))
                .with_denied_columns(vec!["par_value".into()]);
        let (meta_schema, meta_batches) = svc.execute_ticket(&meta_claims).await.expect("page_meta");
        assert_eq!(
            meta_schema.metadata().get("total_rows").map(String::as_str),
            Some("6")
        );
        assert!(meta_schema.index_of("par_value").is_err());
        assert_eq!(meta_batches[0].num_rows(), 0);

        let page_claims = test_claims(
            "equity-000.csv",
            base_filter,
            Some(FlightRpc::Page {
                offset: 2,
                limit: 2,
            }),
        )
        .with_denied_columns(vec!["par_value".into()]);
        let (page_schema, page_batches) = svc.execute_ticket(&page_claims).await.expect("page");
        assert!(page_schema.index_of("par_value").is_err());
        assert_eq!(
            page_batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            2
        );

        // 4. Pushdown `live_cdc`: samples filtered rows and synthesizes tagged upsert/remove batches
        let (cdc_base, sample_opt) = svc.sample_for_live_cdc(&claims).await.expect("live_cdc sample");
        let sample = sample_opt.expect("non-empty sample");
        assert_eq!(sample.num_rows(), 6);
        let cdc_schema = make_cdc_schema(&cdc_base);
        let mut next_id = 10_000_001;
        let mut rng = XorShift64(42);
        let raw_up = synthesize_cdc_batch(&cdc_base, &sample, 4, &mut next_id, &mut rng).unwrap();
        let tagged = attach_cdc_op(&cdc_schema, &raw_up, CdcOp::Upsert).unwrap();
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
        let sql_claims = test_claims(
            SQL_WORKBENCH_DATASET,
            r#"{"sql":"SELECT share_class, COUNT(*) AS cnt FROM equities GROUP BY share_class ORDER BY cnt DESC"}"#,
            Some(FlightRpc::Page {
                offset: 0,
                limit: 50,
            }),
        );
        let (sql_schema, sql_batches) = svc.execute_ticket(&sql_claims).await.expect("sql workbench");
        assert!(sql_schema.index_of("share_class").is_ok());
        assert!(sql_batches.iter().map(RecordBatch::num_rows).sum::<usize>() >= 2);
        assert!(ReadOnlySql::parse("DROP TABLE equities").is_err());

        // 5b. Scoped SQL Workbench ticket (`sql_scopes` RLS + CLS view enforcement)
        let scopes = HashMap::from([(
            "equities".to_owned(),
            SqlTableScope::allowed(
                "equity-000.csv",
                vec![Predicate {
                    col: "share_class".into(),
                    op: PredicateOp::Eq,
                    val: "PREFERRED".into(),
                }],
                vec!["par_value".into()],
            ),
        )]);
        let scoped_sql_claims =
            test_claims(SQL_WORKBENCH_DATASET, r#"{"sql":"SELECT * FROM equities"}"#, None)
                .with_sql_scopes(scopes.clone());
        let (scoped_schema, scoped_batches) = svc
            .execute_ticket(&scoped_sql_claims)
            .await
            .expect("scoped sql workbench");
        assert!(scoped_schema.index_of("par_value").is_err());
        assert_eq!(
            scoped_batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            6
        );

        let bypass_claims = test_claims(
            SQL_WORKBENCH_DATASET,
            r#"{"sql":"SELECT * FROM __raw_equities"}"#,
            None,
        )
        .with_sql_scopes(scopes.clone());
        assert!(svc.execute_ticket(&bypass_claims).await.is_err());

        // 5c. Scoped EXPLAIN over Flight Pushdown
        let explain_claims = test_claims(
            SQL_WORKBENCH_DATASET,
            r#"{"sql":"EXPLAIN SELECT * FROM equities"}"#,
            Some(FlightRpc::Page {
                offset: 0,
                limit: 50,
            }),
        )
        .with_sql_scopes(scopes);
        let (exp_schema, exp_batches) = svc.execute_ticket(&explain_claims).await.expect("flight explain");
        assert!(exp_schema.index_of("plan_type").is_ok());
        assert!(exp_schema.index_of("plan").is_ok());
        assert!(exp_batches.iter().map(RecordBatch::num_rows).sum::<usize>() >= 1);

        // 6. Standard Arrow Flight metadata RPCs + accurate gRPC status codes
        let desc = FlightDescriptor::new_path(vec!["equity-000.csv".into()]);
        let sr = svc
            .get_schema(Request::new(desc.clone()))
            .await
            .expect("get_schema")
            .into_inner();
        assert!(!sr.schema.is_empty());
        let fi = svc
            .get_flight_info(Request::new(desc))
            .await
            .expect("get_flight_info")
            .into_inner();
        assert!(!fi.schema.is_empty() && fi.total_bytes > 0);

        let traversal = svc
            .get_schema(Request::new(FlightDescriptor::new_path(vec![
                "../etc/passwd".into(),
            ])))
            .await
            .unwrap_err();
        assert_eq!(traversal.code(), tonic::Code::InvalidArgument);

        // 7. Distributed Arrow Flight dataset upload (ListActions + DoAction("upload_dataset"))
        let actions: Vec<ActionType> = svc
            .list_actions(Request::new(Empty {}))
            .await
            .expect("list_actions")
            .into_inner()
            .try_collect()
            .await
            .expect("collect actions");
        assert!(actions.iter().any(|a| a.r#type == ACTION_UPLOAD_DATASET));

        let upload_src = DatasetSource::parse("remote_orders.csv").unwrap();
        let body_v1 = query_core::encode_upload_action_body(
            &upload_src,
            b"order_id,symbol,qty\n1,AAPL,100\n2,MSFT,250\n",
        );
        let res_v1: Vec<arrow_flight::Result> = svc
            .do_action(Request::new(Action {
                r#type: ACTION_UPLOAD_DATASET.into(),
                body: body_v1.into(),
            }))
            .await
            .expect("upload v1")
            .into_inner()
            .try_collect()
            .await
            .expect("collect v1");
        let meta_v1: serde_json::Value = serde_json::from_slice(&res_v1[0].body).unwrap();
        assert_eq!(meta_v1["row_count"], 2);

        // Query newly uploaded CSV directly via Flight
        let up_claims = test_claims(
            "remote_orders.csv",
            "{}",
            Some(FlightRpc::Page {
                offset: 0,
                limit: 10,
            }),
        );
        let (_, b1) = svc.execute_ticket(&up_claims).await.expect("query v1");
        assert_eq!(b1.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);

        // Overwrite with 3 rows and prove CSV cache is invalidated immediately
        let body_v2 = query_core::encode_upload_action_body(
            &upload_src,
            b"order_id,symbol,qty\n1,AAPL,100\n2,MSFT,250\n3,NVDA,500\n",
        );
        let _ = svc
            .do_action(Request::new(Action {
                r#type: ACTION_UPLOAD_DATASET.into(),
                body: body_v2.into(),
            }))
            .await
            .expect("upload v2")
            .into_inner()
            .try_collect::<Vec<_>>()
            .await
            .expect("collect v2");
        let (_, b2) = svc.execute_ticket(&up_claims).await.expect("query v2");
        assert_eq!(b2.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);

        // Reject corrupt Parquet upload with InvalidArgument
        let bad_pq_src = DatasetSource::parse("corrupt.parquet").unwrap();
        let bad_pq_body = query_core::encode_upload_action_body(&bad_pq_src, b"not a parquet");
        let err = svc
            .do_action(Request::new(Action {
                r#type: ACTION_UPLOAD_DATASET.into(),
                body: bad_pq_body.into(),
            }))
            .await
            .err()
            .expect("expected corrupt parquet upload to fail");
        assert_eq!(err.code(), tonic::Code::InvalidArgument);

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
