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
use arrow_array::RecordBatch;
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
    datasource::MemTable,
    logical_expr::{Expr, JoinType, col, lit},
    prelude::{ParquetReadOptions, SessionConfig, SessionContext, cast, lower},
};
use futures::{Stream, TryStreamExt};
use parquet::{
    arrow::ArrowWriter,
    basic::Compression,
    file::properties::WriterProperties,
};
use serde::Deserialize;
use std::{
    collections::HashMap,
    fs::File,
    io::{BufReader, Seek, SeekFrom},
    net::SocketAddr,
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    time::Instant,
};
use tonic::{Request, Response, Status, Streaming, transport::Server};

#[derive(Debug, Deserialize)]
struct FlightTicketClaims {
    #[allow(dead_code)]
    session_id: String,
    dataset: String,
    filter: String,
    #[allow(dead_code)]
    exp_unix: u64,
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

#[derive(Clone)]
struct DataFusionFlightService {
    data_dir: PathBuf,
}

impl DataFusionFlightService {
    fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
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

        // Load CSV with all-null column coercion to nullable Utf8 (matching `DataCatalog`).
        let path_owned = path.clone();
        let (schema, batches) =
            tokio::task::spawn_blocking(move || read_csv_batches(&path_owned)).await??;
        let mem = MemTable::try_new(schema.clone(), vec![batches])?;
        ctx.register_table(table_name, Arc::new(mem))?;
        Ok(schema)
    }

    async fn execute_ticket(&self, claims: &FlightTicketClaims) -> Result<(Arc<Schema>, Vec<RecordBatch>)> {
        let mut cfg = SessionConfig::new().with_batch_size(65_536);
        // Emit standard Arrow Utf8 (not Utf8View / IPC type 24) for browser Arrow JS compatibility.
        cfg.options_mut().execution.parquet.schema_force_view_types = false;
        let ctx = SessionContext::new_with_config(cfg);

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
        if !sort_exprs.is_empty() {
            df = df.sort(sort_exprs)?;
        }
        if let Some(lim) = envelope.limit.filter(|&l| l > 0) {
            df = df.limit(0, Some(lim))?;
        }

        let out_schema = Arc::new(df.schema().as_arrow().clone());
        let mut batches = df.collect().await?;
        // Always include an empty batch carrying the schema when 0 rows match so downstream
        // clients receive column metadata and settle immediately to 0 rows.
        if batches.is_empty() {
            batches.push(RecordBatch::new_empty(out_schema.clone()));
        }
        Ok((out_schema, batches))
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
        let mut infos = Vec::new();
        if let Ok(entries) = std::fs::read_dir(&self.data_dir) {
            for e in entries.flatten() {
                let name = e.file_name().to_string_lossy().into_owned();
                if name.ends_with(".csv") || name.ends_with(".parquet") {
                    infos.push(Ok(FlightInfo::new().with_descriptor(
                        FlightDescriptor::new_path(vec![name]),
                    )));
                }
            }
        }
        Ok(Response::new(Box::pin(futures::stream::iter(infos))))
    }

    async fn get_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        Err(Status::unimplemented("use do_get with signed claims ticket"))
    }

    async fn poll_flight_info(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("poll_flight_info not implemented"))
    }

    async fn get_schema(
        &self,
        _request: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        Err(Status::unimplemented("get_schema not implemented"))
    }

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let raw_bytes = request.into_inner().ticket;
        let claims: FlightTicketClaims = serde_json::from_slice(&raw_bytes)
            .map_err(|e| Status::invalid_argument(format!("invalid FlightTicketClaims JSON: {e}")))?;

        let t0 = Instant::now();
        let (schema, batches) = self
            .execute_ticket(&claims)
            .await
            .map_err(|e| Status::internal(format!("DataFusion query error: {e:#}")))?;

        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        println!(
            "[flight-server] do_get dataset={} rows={} elapsed={:.1}ms",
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
    println!("[flight-server] Apache DataFusion Arrow Flight gRPC listening on grpc://{bind_addr} (DATA_DIR={data_dir})");

    Server::builder()
        .add_service(FlightServiceServer::new(svc))
        .serve(bind_addr)
        .await?;
    Ok(())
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
        let claims = FlightTicketClaims {
            session_id: "s_test".into(),
            dataset: "equity-000.csv".into(), // auto-resolves companion .parquet!
            filter: r#"{"predicates":[{"col":"share_class","op":"eq","val":"PREFERRED"}]}"#.into(),
            exp_unix: 9999999999,
        };
        let (_, batches) = svc.execute_ticket(&claims).await.expect("execute_ticket");
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(rows, 6);

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
