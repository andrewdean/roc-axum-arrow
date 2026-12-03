use anyhow::{Context, Result, bail};
use arrow_array::{
    Array, BooleanArray, Date32Array, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, LargeStringArray, RecordBatch, StringArray, UInt8Array, UInt16Array,
    UInt32Array, UInt64Array,
};
use arrow_csv::reader::Format;
use arrow_schema::{DataType, Field, Schema};
use arrow_select::{interleave::interleave_record_batch, take::take_record_batch};
use parquet::{
    arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder},
    basic::Compression,
    file::properties::WriterProperties,
};
use serde::Deserialize;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::{
    cmp::Ordering,
    collections::HashMap,
    fs::File,
    io::{BufReader, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, RwLock},
    time::{Duration, Instant},
};

const CSV_READ_BATCH_SIZE: usize = 65_536;
const DEFAULT_STREAM_CHUNK_SIZE: usize = 4_096;
const MAX_STREAM_CHUNK_SIZE: usize = 65_536;
const MAX_BUCKET_CARDINALITY: usize = 4_096;
const QUERY_CACHE_MAX_ENTRIES: usize = 32;
const QUERY_CACHE_TTL_SECS: u64 = 60;
const MAX_EXPORT_ROWS: usize = 500_000;

#[derive(Clone)]
struct CachedQueryEntry {
    paged: Arc<PagedQuery>,
    inserted_at: Instant,
}

#[derive(Clone)]
struct CachedTable {
    schema: Arc<Schema>,
    batches: Arc<Vec<RecordBatch>>,
    /// Starting global row index for each batch (len == batches.len() + 1; last == total_rows).
    batch_offsets: Arc<Vec<usize>>,
    total_rows: usize,
    /// Columns verified as monotonically non-decreasing (non-null) across the entire table.
    sorted_asc_cols: Arc<Vec<bool>>,
}

/// Schema-agnostic CSV -> Apache Arrow table catalog.
/// Lazily infers Arrow schemas from any `.csv` in `data_dir`, caches chunked 65,536-row
/// `RecordBatch`es (deduplicating concurrent cold loads per file), and provides both:
/// - `open_stream`: lazy streaming Arrow IPC chunks (`mode=stream`)
/// - `open_paged`: parallel key-packed Top-K / sorted random-access viewport paging (`mode=paged`)
#[derive(Debug, Clone, serde::Serialize)]
pub struct DiscoveredDataset {
    pub dataset: String,
    pub alias: String,
    pub format: String,
    pub size_bytes: u64,
}

#[derive(Clone)]
pub struct DataCatalog {
    data_dir: PathBuf,
    cache: Arc<RwLock<HashMap<String, CachedTable>>>,
    load_locks: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
    query_cache: Arc<RwLock<HashMap<(String, String), CachedQueryEntry>>>,
    query_cache_hits: Arc<AtomicU64>,
    query_cache_misses: Arc<AtomicU64>,
    #[cfg(test)]
    parse_count: Arc<AtomicUsize>,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct QueryEnvelope {
    #[serde(default)]
    pub(crate) predicates: Vec<Predicate>,
    #[serde(default, rename = "defaultSort")]
    pub(crate) default_sort: Vec<SortSpec>,
    #[serde(default, rename = "gridQuery")]
    pub(crate) grid_query: Option<GridQueryPayload>,
    /// Optional row cap set declaratively by Roc (`None` or `0` = all matching rows).
    #[serde(default)]
    pub(crate) limit: Option<usize>,
    /// Optional chunk size in rows for Arrow IPC streaming frames (default 4_096).
    #[serde(default, rename = "batchSize")]
    pub(crate) batch_size: Option<usize>,
    /// Optional schema-agnostic DataFusion multi-table join declared purely in Roc.
    #[serde(default)]
    pub(crate) join: Option<JoinSpec>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct JoinSpec {
    #[serde(rename = "rightDataset")]
    pub(crate) right_dataset: String,
    #[serde(rename = "leftKey")]
    pub(crate) left_key: String,
    #[serde(rename = "rightKey")]
    pub(crate) right_key: String,
    #[serde(default, rename = "joinType")]
    pub(crate) join_type: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct Predicate {
    pub(crate) col: String,
    pub(crate) op: String,
    #[serde(default)]
    pub(crate) val: String,
}

#[derive(Debug, Default, Deserialize)]
pub(crate) struct GridQueryPayload {
    #[serde(default)]
    pub(crate) sort: Vec<SortSpec>,
    #[serde(default)]
    pub(crate) filter: HashMap<String, serde_json::Value>,
}

#[derive(Debug, Clone, Deserialize)]
pub(crate) struct SortSpec {
    pub(crate) col: String,
    pub(crate) dir: String,
}

#[derive(Debug, Clone)]
enum CompiledPredicate {
    IsNull(usize),
    IsNotNull(usize),
    StrEq { col: usize, needle_lower: String, raw: String },
    StrNe { col: usize, needle_lower: String, raw: String },
    StrIn { col: usize, values_lower: Vec<String> },
    IntCmp { col: usize, op: CmpOp, target: i64 },
    FloatCmp { col: usize, op: CmpOp, target: f64 },
    BoolEq { col: usize, target: bool, negate: bool },
    DateCmp { col: usize, op: CmpOp, target: i32 },
    Generic { col: usize, op: String, val: String },
}

#[derive(Debug, Copy, Clone)]
enum CmpOp {
    Eq,
    Ne,
    Lt,
    Lte,
    Gt,
    Gte,
}

#[derive(Debug, Clone, PartialEq)]
enum CellValue<'a> {
    Null,
    Int(i64),
    Float(f64),
    Bool(bool),
    Date32(i32),
    Str(&'a str),
}

/// Hoisted per-batch typed column reference to avoid repeated `downcast_ref` in hot loops.
#[derive(Copy, Clone)]
enum TypedCol<'a> {
    Int8(&'a Int8Array),
    Int16(&'a Int16Array),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    UInt8(&'a UInt8Array),
    UInt16(&'a UInt16Array),
    UInt32(&'a UInt32Array),
    UInt64(&'a UInt64Array),
    Float32(&'a Float32Array),
    Float64(&'a Float64Array),
    Bool(&'a BooleanArray),
    Date32(&'a Date32Array),
    Utf8(&'a StringArray),
    LargeUtf8(&'a LargeStringArray),
    Other,
}

impl<'a> TypedCol<'a> {
    fn from_array(col: &'a dyn Array) -> Self {
        match col.data_type() {
            DataType::Int8 => Self::Int8(col.as_any().downcast_ref().unwrap()),
            DataType::Int16 => Self::Int16(col.as_any().downcast_ref().unwrap()),
            DataType::Int32 => Self::Int32(col.as_any().downcast_ref().unwrap()),
            DataType::Int64 => Self::Int64(col.as_any().downcast_ref().unwrap()),
            DataType::UInt8 => Self::UInt8(col.as_any().downcast_ref().unwrap()),
            DataType::UInt16 => Self::UInt16(col.as_any().downcast_ref().unwrap()),
            DataType::UInt32 => Self::UInt32(col.as_any().downcast_ref().unwrap()),
            DataType::UInt64 => Self::UInt64(col.as_any().downcast_ref().unwrap()),
            DataType::Float32 => Self::Float32(col.as_any().downcast_ref().unwrap()),
            DataType::Float64 => Self::Float64(col.as_any().downcast_ref().unwrap()),
            DataType::Boolean => Self::Bool(col.as_any().downcast_ref().unwrap()),
            DataType::Date32 => Self::Date32(col.as_any().downcast_ref().unwrap()),
            DataType::Utf8 => Self::Utf8(col.as_any().downcast_ref().unwrap()),
            DataType::LargeUtf8 => Self::LargeUtf8(col.as_any().downcast_ref().unwrap()),
            _ => Self::Other,
        }
    }

    #[inline(always)]
    fn is_null(&self, row: usize) -> bool {
        match self {
            Self::Int8(a) => a.is_null(row),
            Self::Int16(a) => a.is_null(row),
            Self::Int32(a) => a.is_null(row),
            Self::Int64(a) => a.is_null(row),
            Self::UInt8(a) => a.is_null(row),
            Self::UInt16(a) => a.is_null(row),
            Self::UInt32(a) => a.is_null(row),
            Self::UInt64(a) => a.is_null(row),
            Self::Float32(a) => a.is_null(row),
            Self::Float64(a) => a.is_null(row),
            Self::Bool(a) => a.is_null(row),
            Self::Date32(a) => a.is_null(row),
            Self::Utf8(a) => a.is_null(row),
            Self::LargeUtf8(a) => a.is_null(row),
            Self::Other => true,
        }
    }

    #[inline(always)]
    fn cell(&self, row: usize) -> CellValue<'a> {
        if self.is_null(row) {
            return CellValue::Null;
        }
        match self {
            Self::Int8(a) => CellValue::Int(a.value(row) as i64),
            Self::Int16(a) => CellValue::Int(a.value(row) as i64),
            Self::Int32(a) => CellValue::Int(a.value(row) as i64),
            Self::Int64(a) => CellValue::Int(a.value(row)),
            Self::UInt8(a) => CellValue::Int(a.value(row) as i64),
            Self::UInt16(a) => CellValue::Int(a.value(row) as i64),
            Self::UInt32(a) => CellValue::Int(a.value(row) as i64),
            Self::UInt64(a) => CellValue::Int(a.value(row) as i64),
            Self::Float32(a) => CellValue::Float(a.value(row) as f64),
            Self::Float64(a) => CellValue::Float(a.value(row)),
            Self::Bool(a) => CellValue::Bool(a.value(row)),
            Self::Date32(a) => CellValue::Date32(a.value(row)),
            Self::Utf8(a) => CellValue::Str(a.value(row)),
            Self::LargeUtf8(a) => CellValue::Str(a.value(row)),
            Self::Other => CellValue::Null,
        }
    }

    /// Maps fixed-width scalar values to an order-preserving `u64` key (None if null).
    #[inline(always)]
    fn scalar_sort_key(&self, row: usize) -> Option<u64> {
        if self.is_null(row) {
            return None;
        }
        Some(match self {
            Self::Int8(a) => ((a.value(row) as i64) as u64) ^ (1u64 << 63),
            Self::Int16(a) => ((a.value(row) as i64) as u64) ^ (1u64 << 63),
            Self::Int32(a) => ((a.value(row) as i64) as u64) ^ (1u64 << 63),
            Self::Int64(a) => (a.value(row) as u64) ^ (1u64 << 63),
            Self::UInt8(a) => a.value(row) as u64,
            Self::UInt16(a) => a.value(row) as u64,
            Self::UInt32(a) => a.value(row) as u64,
            Self::UInt64(a) => a.value(row),
            Self::Float32(a) => f64_order_key(a.value(row) as f64),
            Self::Float64(a) => f64_order_key(a.value(row)),
            Self::Bool(a) => a.value(row) as u64,
            Self::Date32(a) => ((a.value(row) as i64) as u64) ^ (1u64 << 63),
            Self::Utf8(_) | Self::LargeUtf8(_) | Self::Other => return None,
        })
    }

    #[inline(always)]
    fn str_val(&self, row: usize) -> Option<&'a str> {
        if self.is_null(row) {
            return None;
        }
        match self {
            Self::Utf8(a) => Some(a.value(row)),
            Self::LargeUtf8(a) => Some(a.value(row)),
            _ => None,
        }
    }
}

#[inline(always)]
fn f64_order_key(v: f64) -> u64 {
    // Normalize -0.0 to +0.0 and flip IEEE-754 bits so unsigned ordering matches float ordering.
    let bits = if v == 0.0 { 0u64 } else { v.to_bits() };
    let mask = if (bits >> 63) != 0 { !0u64 } else { 1u64 << 63 };
    bits ^ mask
}

#[inline(always)]
fn is_scalar_sortable(dt: &DataType) -> bool {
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
            | DataType::Float32
            | DataType::Float64
            | DataType::Boolean
            | DataType::Date32
    )
}

#[inline(always)]
fn pack_loc(batch_idx: usize, row_idx: usize) -> u64 {
    ((batch_idx as u64) << 32) | (row_idx as u64)
}

#[inline(always)]
fn unpack_loc(loc: u64) -> (usize, usize) {
    ((loc >> 32) as usize, (loc & 0xFFFF_FFFF) as usize)
}

/// Random-access viewport query result held per active paged WebSocket connection.
/// Computes filtering/sorting once (using parallel key-packed Top-K or O(1) sorted fast paths),
/// then serves any `[start, end)` page in sub-millisecond time.
pub struct PagedQuery {
    schema: Arc<Schema>,
    total_rows: usize,
    source: PagedSource,
}

enum PagedSource {
    /// O(1) slice directly over cached batches (unfiltered, natural or pre-sorted column order).
    ZeroCopyRange {
        batches: Arc<Vec<RecordBatch>>,
        batch_offsets: Arc<Vec<usize>>,
        source_total_rows: usize,
        reverse: bool,
    },
    /// Compact packed `(batch_idx << 32 | row_idx)` indices (8 bytes/row).
    Indexed {
        batches: Arc<Vec<RecordBatch>>,
        locs: Vec<u64>,
    },
}

impl PagedQuery {
    pub fn schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows
    }

    /// Extracts `[start, end)` as a single Arrow `RecordBatch` (or `None` if out of range).
    pub fn slice_page(&self, start: usize, end: usize) -> Result<Option<RecordBatch>> {
        if start >= self.total_rows || start >= end {
            return Ok(None);
        }
        let clamped_end = end.min(self.total_rows);
        let len = clamped_end - start;

        match &self.source {
            PagedSource::ZeroCopyRange {
                batches,
                batch_offsets,
                source_total_rows,
                reverse,
            } => {
                if !*reverse {
                    // Find starting batch via binary search on batch_offsets.
                    let mut b_idx = match batch_offsets.binary_search(&start) {
                        Ok(i) => i,
                        Err(i) => i - 1,
                    };
                    let offset_in_first = start - batch_offsets[b_idx];
                    let first_avail = batches[b_idx].num_rows() - offset_in_first;
                    if len <= first_avail {
                        // Single-batch O(1) zero-copy slice!
                        return Ok(Some(batches[b_idx].slice(offset_in_first, len)));
                    }
                    // Spans 2+ batches: gather exact `(batch_idx, row_idx)` tuples.
                    let mut pairs = Vec::with_capacity(len);
                    let mut rem = len;
                    let mut row_off = offset_in_first;
                    while rem > 0 && b_idx < batches.len() {
                        let avail = batches[b_idx].num_rows() - row_off;
                        let take_n = rem.min(avail);
                        for r in row_off..(row_off + take_n) {
                            pairs.push((b_idx, r));
                        }
                        rem -= take_n;
                        b_idx += 1;
                        row_off = 0;
                    }
                    let refs: Vec<&RecordBatch> = batches.iter().collect();
                    Ok(Some(interleave_record_batch(&refs, &pairs)?))
                } else {
                    // Reversed O(1) lookup from end of table (e.g., `trade_id DESC`).
                    let mut pairs = Vec::with_capacity(len);
                    for pos in start..clamped_end {
                        let global_idx = source_total_rows - 1 - pos;
                        let b_idx = match batch_offsets.binary_search(&global_idx) {
                            Ok(i) => i,
                            Err(i) => i - 1,
                        };
                        let r_idx = global_idx - batch_offsets[b_idx];
                        pairs.push((b_idx, r_idx));
                    }
                    Ok(Some(gather_pairs(batches, &pairs)?))
                }
            }

            PagedSource::Indexed { batches, locs } => {
                let slice = &locs[start..clamped_end];
                Ok(Some(gather_packed(batches, slice)?))
            }
        }
    }

    /// Wraps an already-filtered/sorted sequence of Arrow `RecordBatch`es (e.g. from DataFusion
    /// or an external Arrow Flight `do_get` stream) as a random-access `PagedQuery`.
    pub fn from_batches(schema: Arc<Schema>, batches: Vec<RecordBatch>) -> Self {
        let mut batch_offsets = Vec::with_capacity(batches.len() + 1);
        let mut total_rows = 0usize;
        let non_empty: Vec<RecordBatch> = batches
            .into_iter()
            .filter(|b| b.num_rows() > 0)
            .inspect(|b| {
                batch_offsets.push(total_rows);
                total_rows += b.num_rows();
            })
            .collect();
        batch_offsets.push(total_rows);

        Self {
            schema,
            total_rows,
            source: PagedSource::ZeroCopyRange {
                batches: Arc::new(non_empty),
                batch_offsets: Arc::new(batch_offsets),
                source_total_rows: total_rows,
                reverse: false,
            },
        }
    }
}

fn gather_pairs(batches: &[RecordBatch], pairs: &[(usize, usize)]) -> Result<RecordBatch> {
    let first_b = pairs[0].0;
    if pairs.iter().all(|&(b, _)| b == first_b) {
        let row_ids: Vec<u32> = pairs.iter().map(|&(_, r)| r as u32).collect();
        Ok(take_record_batch(&batches[first_b], &UInt32Array::from(row_ids))?)
    } else {
        let refs: Vec<&RecordBatch> = batches.iter().collect();
        Ok(interleave_record_batch(&refs, pairs)?)
    }
}

fn gather_packed(batches: &[RecordBatch], locs: &[u64]) -> Result<RecordBatch> {
    let first_b = (locs[0] >> 32) as usize;
    if locs.iter().all(|&l| (l >> 32) as usize == first_b) {
        let row_ids: Vec<u32> = locs.iter().map(|&l| (l & 0xFFFF_FFFF) as u32).collect();
        Ok(take_record_batch(&batches[first_b], &UInt32Array::from(row_ids))?)
    } else {
        let pairs: Vec<(usize, usize)> = locs.iter().map(|&l| unpack_loc(l)).collect();
        let refs: Vec<&RecordBatch> = batches.iter().collect();
        Ok(interleave_record_batch(&refs, &pairs)?)
    }
}

/// Lazy streaming cursor yielding chunked Arrow `RecordBatch`es (`mode=stream`).
pub struct QueryStream {
    schema: Arc<Schema>,
    chunk_size: usize,
    limit: Option<usize>,
    emitted: usize,
    mode: StreamMode,
}

enum StreamMode {
    ZeroCopyScan {
        batches: Arc<Vec<RecordBatch>>,
        batch_idx: usize,
        row_offset: usize,
    },
    StreamingFilter {
        batches: Arc<Vec<RecordBatch>>,
        predicates: Vec<CompiledPredicate>,
        grid_filters: Vec<(usize, serde_json::Value)>,
        batch_idx: usize,
        pending_batch_idx: usize,
        pending_rows: Vec<u32>,
        pending_offset: usize,
    },
    PagedBacked {
        paged: PagedQuery,
        offset: usize,
    },
}

impl QueryStream {
    pub fn schema(&self) -> Arc<Schema> {
        self.schema.clone()
    }

    pub fn next_chunk(&mut self) -> Result<Option<RecordBatch>> {
        if let Some(lim) = self.limit
            && self.emitted >= lim
        {
            return Ok(None);
        }

        let max_rows = match self.limit {
            Some(lim) => self.chunk_size.min(lim - self.emitted),
            None => self.chunk_size,
        };
        if max_rows == 0 {
            return Ok(None);
        }

        let next = match &mut self.mode {
            StreamMode::ZeroCopyScan {
                batches,
                batch_idx,
                row_offset,
            } => {
                while *batch_idx < batches.len() {
                    let b = &batches[*batch_idx];
                    if *row_offset >= b.num_rows() {
                        *batch_idx += 1;
                        *row_offset = 0;
                        continue;
                    }
                    let take_len = max_rows.min(b.num_rows() - *row_offset);
                    let slice = b.slice(*row_offset, take_len);
                    *row_offset += take_len;
                    self.emitted += take_len;
                    return Ok(Some(slice));
                }
                None
            }

            StreamMode::StreamingFilter {
                batches,
                predicates,
                grid_filters,
                batch_idx,
                pending_batch_idx,
                pending_rows,
                pending_offset,
            } => loop {
                if *pending_offset < pending_rows.len() {
                    let end = (*pending_offset + max_rows).min(pending_rows.len());
                    let idx_arr = UInt32Array::from(pending_rows[*pending_offset..end].to_vec());
                    *pending_offset = end;
                    let out = take_record_batch(&batches[*pending_batch_idx], &idx_arr)?;
                    self.emitted += out.num_rows();
                    return Ok(Some(out));
                }

                if *batch_idx >= batches.len() {
                    return Ok(None);
                }

                let cur_idx = *batch_idx;
                *batch_idx += 1;
                let batch = &batches[cur_idx];
                let matched = filter_batch_indices(batch, predicates, grid_filters);
                if !matched.is_empty() {
                    *pending_batch_idx = cur_idx;
                    *pending_rows = matched;
                    *pending_offset = 0;
                }
            },

            StreamMode::PagedBacked { paged, offset } => {
                let batch = paged.slice_page(*offset, *offset + max_rows)?;
                if let Some(ref b) = batch {
                    *offset += b.num_rows();
                    self.emitted += b.num_rows();
                }
                batch
            }
        };

        Ok(next)
    }
}

impl DataCatalog {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            cache: Arc::new(RwLock::new(HashMap::new())),
            load_locks: Arc::new(Mutex::new(HashMap::new())),
            query_cache: Arc::new(RwLock::new(HashMap::new())),
            query_cache_hits: Arc::new(AtomicU64::new(0)),
            query_cache_misses: Arc::new(AtomicU64::new(0)),
            #[cfg(test)]
            parse_count: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// Scans `data_dir` for safe `.parquet` / `.csv` datasets, preferring `<stem>.parquet`
    /// when both exist alongside one another, and maps canonical SQL aliases.
    pub fn list_datasets(&self) -> Result<Vec<DiscoveredDataset>> {
        let mut by_stem: std::collections::BTreeMap<String, (Option<u64>, Option<u64>)> =
            std::collections::BTreeMap::new();
        for entry in std::fs::read_dir(&self.data_dir)
            .with_context(|| format!("failed to read data_dir {}", self.data_dir.display()))?
        {
            let Ok(entry) = entry else { continue };
            let Ok(meta) = entry.metadata() else { continue };
            if !meta.is_file() {
                continue;
            }
            let Some(fname) = entry.file_name().to_str().map(str::to_owned) else {
                continue;
            };
            if validate_source_name(&fname).is_err() {
                continue;
            }
            if let Some(stem) = fname.strip_suffix(".parquet") {
                by_stem.entry(stem.to_owned()).or_default().0 = Some(meta.len());
            } else if let Some(stem) = fname.strip_suffix(".csv") {
                by_stem.entry(stem.to_owned()).or_default().1 = Some(meta.len());
            }
        }

        let mut out = Vec::with_capacity(by_stem.len());
        for (stem, (pq_sz, csv_sz)) in by_stem {
            let (dataset, format, size_bytes) = match (pq_sz, csv_sz) {
                (Some(sz), Some(_)) => (format!("{stem}.csv"), "parquet", sz),
                (Some(sz), None) => (format!("{stem}.parquet"), "parquet", sz),
                (None, Some(sz)) => (format!("{stem}.csv"), "csv", sz),
                (None, None) => continue,
            };
            let alias = match dataset.as_str() {
                "equity-000.csv" => "equities".to_owned(),
                "account-000.csv" => "accounts".to_owned(),
                "trades-10m.csv" | "trades-10m.parquet" => "trades".to_owned(),
                "venues-000.csv" => "venues".to_owned(),
                _ => stem
                    .chars()
                    .map(|c| {
                        if c.is_ascii_alphanumeric() {
                            c.to_ascii_lowercase()
                        } else {
                            '_'
                        }
                    })
                    .collect(),
            };
            out.push(DiscoveredDataset {
                dataset,
                alias,
                format: format.to_owned(),
                size_bytes,
            });
        }
        Ok(out)
    }

    /// Returns `(sql_alias, dataset_source)` pairs for every safe `.parquet` / `.csv` file in
    /// `data_dir` so DataFusion SQL Workbench & Arrow Flight dynamically discover dropped files.
    pub fn sql_logical_tables(&self) -> Vec<(String, String)> {
        match self.list_datasets() {
            Ok(list) if !list.is_empty() => list
                .into_iter()
                .map(|d| (d.alias, d.dataset))
                .collect(),
            _ => crate::authz::SQL_LOGICAL_TABLES
                .iter()
                .map(|&(a, s)| (a.to_owned(), s.to_owned()))
                .collect(),
        }
    }

    pub fn cached_dataset_count(&self) -> usize {
        self.cache.read().map(|g| g.len()).unwrap_or(0)
    }

    pub fn query_cache_stats(&self) -> (usize, u64, u64) {
        let len = self.query_cache.read().map(|g| g.len()).unwrap_or(0);
        (
            len,
            self.query_cache_hits.load(AtomicOrdering::Relaxed),
            self.query_cache_misses.load(AtomicOrdering::Relaxed),
        )
    }

    /// Resolves a `.parquet` file directly, or a companion `<stem>.parquet` next to `<stem>.csv`
    /// when present in `data_dir`.
    pub fn resolve_parquet_path(&self, source: &str) -> Result<Option<PathBuf>> {
        validate_source_name(source)?;
        let direct = self.data_dir.join(source);
        if source.ends_with(".parquet") {
            return Ok(Some(direct));
        }
        if let Some(stem) = source.strip_suffix(".csv") {
            let companion = self.data_dir.join(format!("{stem}.parquet"));
            if companion.is_file() {
                return Ok(Some(companion));
            }
        }
        Ok(None)
    }

    /// Returns cached Arrow `(Schema, Vec<RecordBatch>)` for zero-copy DataFusion `MemTable` registration.
    pub fn cached_schema_and_batches(&self, source: &str) -> Result<(Arc<Schema>, Vec<RecordBatch>)> {
        let table = self.load_table(source)?;
        Ok((table.schema, (*table.batches).clone()))
    }

    /// Exports any Arrow `(Schema, Vec<RecordBatch>)` (e.g. from DataFusion joins or Arrow Flight)
    /// as CSV bytes (capped at `MAX_EXPORT_ROWS`).
    pub fn export_batches_to_csv(batches: &[RecordBatch]) -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        {
            let mut writer = arrow_csv::WriterBuilder::new()
                .with_header(true)
                .build(&mut buf);
            let mut written = 0usize;
            for b in batches {
                if written >= MAX_EXPORT_ROWS {
                    break;
                }
                let take = (MAX_EXPORT_ROWS - written).min(b.num_rows());
                if take > 0 {
                    writer.write(&b.slice(0, take))?;
                    written += take;
                }
            }
        }
        Ok(buf)
    }

    /// Exports any Arrow `(Schema, Vec<RecordBatch>)` as Zstd-compressed Apache Parquet bytes.
    pub fn export_batches_to_parquet(
        schema: Arc<Schema>,
        batches: &[RecordBatch],
    ) -> Result<Vec<u8>> {
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(Default::default()))
            .build();
        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props))?;
            let mut written = 0usize;
            for b in batches {
                if written >= MAX_EXPORT_ROWS {
                    break;
                }
                let take = (MAX_EXPORT_ROWS - written).min(b.num_rows());
                if take > 0 {
                    writer.write(&b.slice(0, take))?;
                    written += take;
                }
            }
            writer.close()?;
        }
        Ok(buf)
    }

    /// Exports any Arrow `(Schema, Vec<RecordBatch>)` as a zero-copy Apache Arrow IPC Stream
    /// (`application/vnd.apache.arrow.stream`, readable directly by PyArrow, Polars, DuckDB, and Arrow JS).
    pub fn export_batches_to_arrow_ipc(
        schema: Arc<Schema>,
        batches: &[RecordBatch],
    ) -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        {
            let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut buf, &schema)?;
            let mut written = 0usize;
            for b in batches {
                if written >= MAX_EXPORT_ROWS {
                    break;
                }
                let take = (MAX_EXPORT_ROWS - written).min(b.num_rows());
                if take > 0 {
                    writer.write(&b.slice(0, take))?;
                    written += take;
                }
            }
            writer.finish()?;
        }
        Ok(buf)
    }

    /// Exports the exact authorized filtered/sorted slice as CSV bytes (capped at `MAX_EXPORT_ROWS`).
    #[allow(dead_code)]
    pub fn export_filtered_csv(&self, source: &str, filter_json: &str) -> Result<Vec<u8>> {
        let paged = self.open_paged_cached(source, filter_json)?;
        let mut buf = Vec::new();
        {
            let mut writer = arrow_csv::WriterBuilder::new()
                .with_header(true)
                .build(&mut buf);
            let total = paged.total_rows().min(MAX_EXPORT_ROWS);
            let mut offset = 0usize;
            while offset < total {
                let end = (offset + 16_384).min(total);
                if let Some(batch) = paged.slice_page(offset, end)? {
                    writer.write(&batch)?;
                }
                offset = end;
            }
        }
        Ok(buf)
    }

    /// Exports the exact authorized filtered/sorted slice as Zstd-compressed Apache Parquet bytes.
    #[allow(dead_code)]
    pub fn export_filtered_parquet(&self, source: &str, filter_json: &str) -> Result<Vec<u8>> {
        let paged = self.open_paged_cached(source, filter_json)?;
        let schema = paged.schema();
        let props = WriterProperties::builder()
            .set_compression(Compression::ZSTD(Default::default()))
            .build();
        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props))?;
            let total = paged.total_rows().min(MAX_EXPORT_ROWS);
            let mut offset = 0usize;
            while offset < total {
                let end = (offset + 65_536).min(total);
                if let Some(batch) = paged.slice_page(offset, end)? {
                    writer.write(&batch)?;
                }
                offset = end;
            }
            writer.close()?;
        }
        Ok(buf)
    }

    /// Converts Arrow `RecordBatch`es into typed JSON row objects (capped at `max_rows`)
    /// for stateless `POST /api/query?format=json|ndjson` responses.
    pub fn export_batches_to_json_rows(
        schema: &Schema,
        batches: &[RecordBatch],
        max_rows: usize,
    ) -> Vec<serde_json::Value> {
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        let mut rows = Vec::new();
        for batch in batches {
            if rows.len() >= max_rows {
                break;
            }
            let cols: Vec<TypedCol<'_>> = (0..batch.num_columns())
                .map(|c| TypedCol::from_array(batch.column(c).as_ref()))
                .collect();
            let take = batch.num_rows().min(max_rows - rows.len());
            for r in 0..take {
                let mut obj = serde_json::Map::with_capacity(field_names.len());
                for (c, &name) in field_names.iter().enumerate() {
                    let val = match cols[c].cell(r) {
                        CellValue::Null => serde_json::Value::Null,
                        CellValue::Int(n) => serde_json::json!(n),
                        CellValue::Float(f) => {
                            if f.is_finite() {
                                serde_json::json!(f)
                            } else {
                                serde_json::Value::Null
                            }
                        }
                        CellValue::Bool(b) => serde_json::Value::Bool(b),
                        CellValue::Date32(d) => serde_json::Value::String(date32_to_iso(d)),
                        CellValue::Str(s) => serde_json::Value::String(s.to_owned()),
                    };
                    obj.insert(name.to_owned(), val);
                }
                rows.push(serde_json::Value::Object(obj));
            }
        }
        rows
    }

    /// Shared ticket-keyed `PagedQuery` cache (bounded 32 entries, 60s TTL) so multiple
    /// islands or tabs sharing `(dataset, filter)` reuse one filtered/sorted result.
    pub fn open_paged_cached(&self, source: &str, filter_json: &str) -> Result<Arc<PagedQuery>> {
        let key = (source.to_owned(), filter_json.to_owned());
        let ttl = Duration::from_secs(QUERY_CACHE_TTL_SECS);
        if let Ok(guard) = self.query_cache.read()
            && let Some(entry) = guard.get(&key)
            && entry.inserted_at.elapsed() < ttl
        {
            self.query_cache_hits.fetch_add(1, AtomicOrdering::Relaxed);
            return Ok(entry.paged.clone());
        }

        self.query_cache_misses.fetch_add(1, AtomicOrdering::Relaxed);
        let paged = Arc::new(self.open_paged(source, filter_json)?);
        if let Ok(mut guard) = self.query_cache.write() {
            if guard.len() >= QUERY_CACHE_MAX_ENTRIES {
                guard.retain(|_, v| v.inserted_at.elapsed() < ttl);
                if guard.len() >= QUERY_CACHE_MAX_ENTRIES
                    && let Some(oldest_k) = guard
                        .iter()
                        .min_by_key(|(_, v)| v.inserted_at)
                        .map(|(k, _)| k.clone())
                {
                    guard.remove(&oldest_k);
                }
            }
            guard.insert(
                key,
                CachedQueryEntry {
                    paged: paged.clone(),
                    inserted_at: Instant::now(),
                },
            );
        }
        Ok(paged)
    }

    fn file_load_lock(&self, source: &str) -> Arc<Mutex<()>> {
        let mut locks = self.load_locks.lock().unwrap_or_else(|e| e.into_inner());
        locks
            .entry(source.to_owned())
            .or_insert_with(|| Arc::new(Mutex::new(())))
            .clone()
    }

    fn load_table(&self, source: &str) -> Result<CachedTable> {
        validate_source_name(source)?;

        if let Ok(guard) = self.cache.read()
            && let Some(hit) = guard.get(source)
        {
            return Ok(hit.clone());
        }

        let file_lock = self.file_load_lock(source);
        let _file_guard = file_lock.lock().unwrap_or_else(|e| e.into_inner());

        if let Ok(guard) = self.cache.read()
            && let Some(hit) = guard.get(source)
        {
            return Ok(hit.clone());
        }

        #[cfg(test)]
        self.parse_count.fetch_add(1, AtomicOrdering::SeqCst);

        let (schema, batches, batch_offsets, total_rows) =
            if let Some(pq_path) = self.resolve_parquet_path(source)? {
                let pq_file = File::open(&pq_path)
                    .with_context(|| format!("failed to open Parquet {}", pq_path.display()))?;
                let builder = ParquetRecordBatchReaderBuilder::try_new(pq_file)?
                    .with_batch_size(CSV_READ_BATCH_SIZE);
                let schema = builder.schema().clone();
                let pq_reader = builder.build()?;

                let mut batches = Vec::new();
                let mut batch_offsets = Vec::new();
                let mut total_rows = 0usize;
                for batch_res in pq_reader {
                    let b = batch_res?;
                    if b.num_rows() > 0 {
                        batch_offsets.push(total_rows);
                        total_rows += b.num_rows();
                        batches.push(b);
                    }
                }
                batch_offsets.push(total_rows);
                (schema, batches, batch_offsets, total_rows)
            } else {
                let full_path = self.data_dir.join(source);
                let file = File::open(&full_path)
                    .with_context(|| format!("failed to open dataset {}", full_path.display()))?;
                let mut reader = BufReader::with_capacity(1 << 20, file);

                let (raw_schema, _) = Format::default()
                    .with_header(true)
                    .infer_schema(&mut reader, Some(2048))
                    .with_context(|| format!("failed to infer Arrow schema for {source}"))?;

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
                    .with_batch_size(CSV_READ_BATCH_SIZE)
                    .build(reader)?;

                let mut batches = Vec::new();
                let mut batch_offsets = Vec::new();
                let mut total_rows = 0usize;

                for batch_res in csv_reader {
                    let b = batch_res?;
                    if b.num_rows() > 0 {
                        batch_offsets.push(total_rows);
                        total_rows += b.num_rows();
                        batches.push(b);
                    }
                }
                batch_offsets.push(total_rows);
                (schema, batches, batch_offsets, total_rows)
            };

        // Detect monotonically non-decreasing scalar columns once on load (enables O(1) ASC/DESC sort).
        let sorted_asc_cols = detect_sorted_asc_columns(&schema, &batches);

        let cached = CachedTable {
            schema,
            batches: Arc::new(batches),
            batch_offsets: Arc::new(batch_offsets),
            total_rows,
            sorted_asc_cols: Arc::new(sorted_asc_cols),
        };

        if let Ok(mut guard) = self.cache.write() {
            guard.insert(source.to_owned(), cached.clone());
        }

        Ok(cached)
    }

    /// Prepares a random-access `PagedQuery` using parallel key-packed Top-K / bucket sort /
    /// O(1) pre-sorted fast paths. Ideal for AG Grid `infinite` viewport paging.
    pub fn open_paged(&self, source: &str, filter_json: &str) -> Result<PagedQuery> {
        let table = self.load_table(source)?;
        let envelope: QueryEnvelope = if filter_json.trim().is_empty() {
            QueryEnvelope::default()
        } else {
            serde_json::from_str(filter_json).unwrap_or_default()
        };

        let limit = envelope.limit.filter(|&l| l > 0);
        let grid_query = envelope.grid_query.unwrap_or_default();

        let compiled_preds: Vec<CompiledPredicate> = envelope
            .predicates
            .iter()
            .filter_map(|p| compile_predicate(&table.schema, p))
            .collect();

        let resolved_grid_filters: Vec<(usize, serde_json::Value)> = grid_query
            .filter
            .into_iter()
            .filter_map(|(col, spec)| table.schema.index_of(&col).ok().map(|idx| (idx, spec)))
            .collect();

        let active_sort = if !grid_query.sort.is_empty() {
            grid_query.sort
        } else {
            envelope.default_sort
        };

        let sort_cols: Vec<(usize, bool)> = active_sort
            .iter()
            .filter_map(|s| {
                table
                    .schema
                    .index_of(&s.col)
                    .ok()
                    .map(|idx| (idx, s.dir.eq_ignore_ascii_case("desc")))
            })
            .collect();

        let unfiltered = compiled_preds.is_empty() && resolved_grid_filters.is_empty();

        // Fast path 1: Unfiltered & unsorted OR single-column sort on a pre-sorted column!
        if unfiltered {
            if sort_cols.is_empty() {
                let effective_rows = limit.map_or(table.total_rows, |l| l.min(table.total_rows));
                return Ok(PagedQuery {
                    schema: table.schema,
                    total_rows: effective_rows,
                    source: PagedSource::ZeroCopyRange {
                        batches: table.batches,
                        batch_offsets: table.batch_offsets,
                        source_total_rows: table.total_rows,
                        reverse: false,
                    },
                });
            }
            if sort_cols.len() == 1 && table.sorted_asc_cols[sort_cols[0].0] {
                let desc = sort_cols[0].1;
                let effective_rows = limit.map_or(table.total_rows, |l| l.min(table.total_rows));
                return Ok(PagedQuery {
                    schema: table.schema,
                    total_rows: effective_rows,
                    source: PagedSource::ZeroCopyRange {
                        batches: table.batches,
                        batch_offsets: table.batch_offsets,
                        source_total_rows: table.total_rows,
                        reverse: desc,
                    },
                });
            }
        }

        // Fast path 2: Filtered but unsorted (parallel per-batch filter, stops at limit if set).
        if sort_cols.is_empty() {
            let locs = parallel_filter_locs(
                &table.batches,
                &compiled_preds,
                &resolved_grid_filters,
                limit,
            );
            let total = locs.len();
            return Ok(PagedQuery {
                schema: table.schema,
                total_rows: total,
                source: PagedSource::Indexed {
                    batches: table.batches,
                    locs,
                },
            });
        }

        // Fast path 3: Single-column sort (parallel key-packed Top-K / counting bucket sort!).
        let locs = if sort_cols.len() == 1 {
            let (col_idx, desc) = sort_cols[0];
            let dt = table.schema.field(col_idx).data_type();
            if is_scalar_sortable(dt) {
                parallel_scalar_sort(
                    &table.batches,
                    col_idx,
                    desc,
                    &compiled_preds,
                    &resolved_grid_filters,
                    limit,
                )
            } else if matches!(dt, DataType::Utf8 | DataType::LargeUtf8) {
                parallel_string_sort(
                    &table.batches,
                    col_idx,
                    desc,
                    &compiled_preds,
                    &resolved_grid_filters,
                    limit,
                )
            } else {
                parallel_multi_col_sort(
                    &table.batches,
                    &sort_cols,
                    &compiled_preds,
                    &resolved_grid_filters,
                    limit,
                )
            }
        } else {
            parallel_multi_col_sort(
                &table.batches,
                &sort_cols,
                &compiled_preds,
                &resolved_grid_filters,
                limit,
            )
        };

        let total = locs.len();
        Ok(PagedQuery {
            schema: table.schema,
            total_rows: total,
            source: PagedSource::Indexed {
                batches: table.batches,
                locs,
            },
        })
    }

    /// Opens a lazy streaming Arrow `QueryStream` for `mode=stream`.
    pub fn open_stream(&self, source: &str, filter_json: &str) -> Result<QueryStream> {
        let table = self.load_table(source)?;
        let envelope: QueryEnvelope = if filter_json.trim().is_empty() {
            QueryEnvelope::default()
        } else {
            serde_json::from_str(filter_json).unwrap_or_default()
        };

        let chunk_size = envelope
            .batch_size
            .unwrap_or(DEFAULT_STREAM_CHUNK_SIZE)
            .clamp(1, MAX_STREAM_CHUNK_SIZE);
        let limit = envelope.limit.filter(|&l| l > 0);
        let grid_query = envelope.grid_query.unwrap_or_default();

        let compiled_preds: Vec<CompiledPredicate> = envelope
            .predicates
            .iter()
            .filter_map(|p| compile_predicate(&table.schema, p))
            .collect();

        let resolved_grid_filters: Vec<(usize, serde_json::Value)> = grid_query
            .filter
            .into_iter()
            .filter_map(|(col, spec)| table.schema.index_of(&col).ok().map(|idx| (idx, spec)))
            .collect();

        let active_sort = if !grid_query.sort.is_empty() {
            grid_query.sort
        } else {
            envelope.default_sort
        };

        if active_sort.is_empty() {
            let mode = if compiled_preds.is_empty() && resolved_grid_filters.is_empty() {
                StreamMode::ZeroCopyScan {
                    batches: table.batches,
                    batch_idx: 0,
                    row_offset: 0,
                }
            } else {
                StreamMode::StreamingFilter {
                    batches: table.batches,
                    predicates: compiled_preds,
                    grid_filters: resolved_grid_filters,
                    batch_idx: 0,
                    pending_batch_idx: 0,
                    pending_rows: Vec::new(),
                    pending_offset: 0,
                }
            };
            return Ok(QueryStream {
                schema: table.schema,
                chunk_size,
                limit,
                emitted: 0,
                mode,
            });
        }

        // Delegate sorted streams to the fast parallel `open_paged` implementation.
        let paged = self.open_paged(source, filter_json)?;
        Ok(QueryStream {
            schema: paged.schema(),
            chunk_size,
            limit,
            emitted: 0,
            mode: StreamMode::PagedBacked { paged, offset: 0 },
        })
    }

    /// Computes a generic group-by aggregation (`group: Utf8`, `count: Int64`, `total: Float64`)
    /// over the exact filtered (and optionally limited/sorted) row set matching the table.
    /// Uses parallel per-shard aggregation for full-table scans (10M rows in ~20-35 ms).
    #[cfg(test)]
    pub fn aggregate_by(
        &self,
        source: &str,
        filter_json: &str,
        group_by: &str,
        value_col: Option<&str>,
    ) -> Result<(Arc<Schema>, Option<RecordBatch>, usize)> {
        let table = self.load_table(source)?;
        let group_idx = table
            .schema
            .index_of(group_by)
            .with_context(|| format!("unknown group_by column: {group_by}"))?;
        let val_idx = match value_col.filter(|s| !s.trim().is_empty()) {
            Some(name) => table.schema.index_of(name).ok(),
            None => None,
        };

        let envelope: QueryEnvelope = if filter_json.trim().is_empty() {
            QueryEnvelope::default()
        } else {
            serde_json::from_str(filter_json).unwrap_or_default()
        };
        let limit = envelope.limit.filter(|&l| l > 0);
        let grid_query = envelope.grid_query.unwrap_or_default();

        let compiled_preds: Vec<CompiledPredicate> = envelope
            .predicates
            .iter()
            .filter_map(|p| compile_predicate(&table.schema, p))
            .collect();
        let resolved_grid_filters: Vec<(usize, serde_json::Value)> = grid_query
            .filter
            .iter()
            .filter_map(|(col, spec)| table.schema.index_of(col).ok().map(|idx| (idx, spec.clone())))
            .collect();

        let has_sort = !grid_query.sort.is_empty() || !envelope.default_sort.is_empty();
        let unfiltered = compiled_preds.is_empty() && resolved_grid_filters.is_empty();

        let (counts_map, total_matched): (HashMap<String, (i64, f64)>, usize) =
            if let Some(lim) = limit {
                if has_sort {
                    // When both sort and limit are active, aggregate the exact top-K rows in the table.
                    let paged = self.open_paged(source, filter_json)?;
                    aggregate_paged(&paged, group_idx, val_idx)
                } else {
                    // Unsorted with limit: scan batches in order and stop immediately at `lim`.
                    aggregate_sequential_limit(
                        &table.batches,
                        group_idx,
                        val_idx,
                        &compiled_preds,
                        &resolved_grid_filters,
                        lim,
                    )
                }
            } else {
                // Full filtered scan (sorting does not change group totals when all rows are included).
                aggregate_parallel(
                    &table.batches,
                    group_idx,
                    val_idx,
                    unfiltered,
                    &compiled_preds,
                    &resolved_grid_filters,
                )
            };

        let agg_schema = Arc::new(Schema::new(vec![
            Field::new("group", DataType::Utf8, false),
            Field::new("count", DataType::Int64, false),
            Field::new("total", DataType::Float64, false),
        ]));

        if counts_map.is_empty() {
            return Ok((agg_schema, None, 0));
        }

        let mut entries: Vec<(String, i64, f64)> = counts_map
            .into_iter()
            .map(|(k, (c, s))| (k, c, s))
            .collect();
        entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        // Cap chart categories to top 19 + "Other" for very high-cardinality columns.
        if entries.len() > 20 {
            let tail = entries.split_off(19);
            let tail_count: i64 = tail.iter().map(|e| e.1).sum();
            let tail_sum: f64 = tail.iter().map(|e| e.2).sum();
            entries.push(("Other".to_owned(), tail_count, tail_sum));
        }

        let groups = StringArray::from_iter_values(entries.iter().map(|e| e.0.as_str()));
        let counts = Int64Array::from_iter_values(entries.iter().map(|e| e.1));
        let totals = Float64Array::from_iter_values(entries.iter().map(|e| e.2));

        let batch = RecordBatch::try_new(
            agg_schema.clone(),
            vec![Arc::new(groups), Arc::new(counts), Arc::new(totals)],
        )?;
        Ok((agg_schema, Some(batch), total_matched))
    }

    /// Returns the dataset's schema, a representative strided sample batch (up to 512 rows
    /// evenly spaced across the full dataset so sorted/grouped files cover all categories),
    /// and total rows so `LiveFeed` can synthesize realistic schema-matching CDC ticks.
    pub fn sample_schema_and_batch(
        &self,
        source: &str,
    ) -> Result<(Arc<Schema>, Option<RecordBatch>, usize)> {
        let table = self.load_table(source)?;
        if table.total_rows == 0 || table.batches.is_empty() {
            return Ok((table.schema, None, 0));
        }
        let sample_n = table.total_rows.min(512);
        let mut pairs = Vec::with_capacity(sample_n);
        for i in 0..sample_n {
            let global_idx = if sample_n == 1 {
                0
            } else {
                (i * (table.total_rows - 1)) / (sample_n - 1)
            };
            let b_idx = match table.batch_offsets.binary_search(&global_idx) {
                Ok(idx) => idx,
                Err(idx) => idx.saturating_sub(1),
            };
            let r_idx = global_idx - table.batch_offsets[b_idx];
            pairs.push((b_idx, r_idx));
        }
        let sample = gather_pairs(&table.batches, &pairs)?;
        Ok((table.schema, Some(sample), table.total_rows))
    }

    /// Filters a single incoming Arrow `RecordBatch` (e.g. a live CDC tick) using the
    /// exact same compiled predicate + AG Grid filter JSON carried in an HMAC ticket.
    pub fn filter_single_batch(
        &self,
        batch: &RecordBatch,
        filter_json: &str,
    ) -> Result<Option<RecordBatch>> {
        if batch.num_rows() == 0 {
            return Ok(None);
        }
        let envelope: QueryEnvelope = if filter_json.trim().is_empty() {
            QueryEnvelope::default()
        } else {
            serde_json::from_str(filter_json).unwrap_or_default()
        };
        let schema = batch.schema();
        let compiled_preds: Vec<CompiledPredicate> = envelope
            .predicates
            .iter()
            .filter_map(|p| compile_predicate(&schema, p))
            .collect();
        let grid_query = envelope.grid_query.unwrap_or_default();
        let resolved_grid_filters: Vec<(usize, serde_json::Value)> = grid_query
            .filter
            .iter()
            .filter_map(|(col, spec)| schema.index_of(col).ok().map(|idx| (idx, spec.clone())))
            .collect();

        if compiled_preds.is_empty() && resolved_grid_filters.is_empty() {
            return Ok(Some(batch.clone()));
        }

        let idxs = filter_batch_indices(batch, &compiled_preds, &resolved_grid_filters);
        if idxs.is_empty() {
            return Ok(None);
        }
        if idxs.len() == batch.num_rows() {
            return Ok(Some(batch.clone()));
        }
        let idx_arr = UInt32Array::from(idxs);
        Ok(Some(take_record_batch(batch, &idx_arr)?))
    }

    /// Builds a mutable incremental aggregation state for `mode=aggregate` (including live CDC ticks).
    pub fn open_aggregate_state(
        &self,
        source: &str,
        filter_json: &str,
        group_by: &str,
        value_col: Option<&str>,
    ) -> Result<AggregateState> {
        let table = self.load_table(source)?;
        let group_idx = table
            .schema
            .index_of(group_by)
            .with_context(|| format!("unknown group_by column: {group_by}"))?;
        let val_idx = match value_col.filter(|s| !s.trim().is_empty()) {
            Some(name) => table.schema.index_of(name).ok(),
            None => None,
        };

        let envelope: QueryEnvelope = if filter_json.trim().is_empty() {
            QueryEnvelope::default()
        } else {
            serde_json::from_str(filter_json).unwrap_or_default()
        };
        let limit = envelope.limit.filter(|&l| l > 0);
        let grid_query = envelope.grid_query.unwrap_or_default();

        let compiled_preds: Vec<CompiledPredicate> = envelope
            .predicates
            .iter()
            .filter_map(|p| compile_predicate(&table.schema, p))
            .collect();
        let resolved_grid_filters: Vec<(usize, serde_json::Value)> = grid_query
            .filter
            .iter()
            .filter_map(|(col, spec)| table.schema.index_of(col).ok().map(|idx| (idx, spec.clone())))
            .collect();

        let has_sort = !grid_query.sort.is_empty() || !envelope.default_sort.is_empty();
        let unfiltered = compiled_preds.is_empty() && resolved_grid_filters.is_empty();

        let (counts_map, total_matched): (HashMap<String, (i64, f64)>, usize) =
            if let Some(lim) = limit {
                if has_sort {
                    let paged = self.open_paged(source, filter_json)?;
                    aggregate_paged(&paged, group_idx, val_idx)
                } else {
                    aggregate_sequential_limit(
                        &table.batches,
                        group_idx,
                        val_idx,
                        &compiled_preds,
                        &resolved_grid_filters,
                        lim,
                    )
                }
            } else {
                aggregate_parallel(
                    &table.batches,
                    group_idx,
                    val_idx,
                    unfiltered,
                    &compiled_preds,
                    &resolved_grid_filters,
                )
            };

        let agg_schema = Arc::new(Schema::new(vec![
            Field::new("group", DataType::Utf8, false),
            Field::new("count", DataType::Int64, false),
            Field::new("total", DataType::Float64, false),
        ]));

        Ok(AggregateState {
            agg_schema,
            counts: counts_map,
            total_rows: total_matched,
            group_idx,
            val_idx,
        })
    }

    #[cfg(test)]
    pub fn query_batches(
        &self,
        source: &str,
        filter_json: &str,
        batch_size: usize,
    ) -> Result<(Arc<Schema>, Vec<RecordBatch>)> {
        let mut stream = self.open_stream(source, filter_json)?;
        stream.chunk_size = batch_size.clamp(1, MAX_STREAM_CHUNK_SIZE);
        let schema = stream.schema();
        let mut out = Vec::new();
        while let Some(b) = stream.next_chunk()? {
            out.push(b);
        }
        Ok((schema, out))
    }
}

pub struct AggregateState {
    agg_schema: Arc<Schema>,
    counts: HashMap<String, (i64, f64)>,
    total_rows: usize,
    group_idx: usize,
    val_idx: Option<usize>,
}

impl AggregateState {
    pub fn schema(&self) -> Arc<Schema> {
        self.agg_schema.clone()
    }

    pub fn total_rows(&self) -> usize {
        self.total_rows
    }

    /// Incrementally applies a filtered CDC delta batch (`sign = +1` for Upsert, `-1` for Remove).
    pub fn apply_delta(&mut self, batch: &RecordBatch, sign: i64) {
        if batch.num_rows() == 0 {
            return;
        }
        let g_col = TypedCol::from_array(batch.column(self.group_idx).as_ref());
        let v_col = self
            .val_idx
            .map(|i| TypedCol::from_array(batch.column(i).as_ref()));
        let sign_f = sign as f64;
        for row in 0..batch.num_rows() {
            let key = if let Some(s) = g_col.str_val(row) {
                s.to_owned()
            } else {
                match g_col.cell(row) {
                    CellValue::Null => "(null)".to_owned(),
                    other => cell_to_display_string(&other),
                }
            };
            let val = v_col.as_ref().map_or(1.0, |vc| match vc.cell(row) {
                CellValue::Int(v) => v as f64,
                CellValue::Float(v) => v,
                _ => 0.0,
            });
            let entry = self.counts.entry(key).or_insert((0, 0.0));
            entry.0 = (entry.0 + sign).max(0);
            entry.1 = (entry.1 + sign_f * val).max(0.0);
        }
        self.counts.retain(|_, (c, _)| *c > 0);
        if sign >= 0 {
            self.total_rows = self.total_rows.saturating_add(batch.num_rows());
        } else {
            self.total_rows = self.total_rows.saturating_sub(batch.num_rows());
        }
    }

    pub fn to_record_batch(&self) -> Result<Option<RecordBatch>> {
        if self.counts.is_empty() {
            return Ok(None);
        }
        let mut entries: Vec<(String, i64, f64)> = self
            .counts
            .iter()
            .map(|(k, &(c, s))| (k.clone(), c, s))
            .collect();
        entries.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        if entries.len() > 20 {
            let tail = entries.split_off(19);
            let tail_count: i64 = tail.iter().map(|e| e.1).sum();
            let tail_sum: f64 = tail.iter().map(|e| e.2).sum();
            entries.push(("Other".to_owned(), tail_count, tail_sum));
        }

        let groups = StringArray::from_iter_values(entries.iter().map(|e| e.0.as_str()));
        let counts = Int64Array::from_iter_values(entries.iter().map(|e| e.1));
        let totals = Float64Array::from_iter_values(entries.iter().map(|e| e.2));

        let batch = RecordBatch::try_new(
            self.agg_schema.clone(),
            vec![Arc::new(groups), Arc::new(counts), Arc::new(totals)],
        )?;
        Ok(Some(batch))
    }
}

fn worker_count(num_batches: usize) -> usize {
    if num_batches <= 1 {
        return 1;
    }
    let cpus = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    cpus.min(num_batches).clamp(1, 16)
}

/// Checks each scalar column across all batches in one linear pass to identify
/// monotonically non-decreasing (non-null) columns (e.g., `trade_id`, `instrument_id`).
fn detect_sorted_asc_columns(schema: &Schema, batches: &[RecordBatch]) -> Vec<bool> {
    let mut flags = vec![false; schema.fields().len()];
    if batches.is_empty() {
        return flags;
    }
    for (col_idx, field) in schema.fields().iter().enumerate() {
        if !is_scalar_sortable(field.data_type()) {
            continue;
        }
        let mut prev: Option<u64> = None;
        let mut sorted = true;
        'outer: for batch in batches {
            let col = TypedCol::from_array(batch.column(col_idx).as_ref());
            for row in 0..batch.num_rows() {
                match col.scalar_sort_key(row) {
                    Some(k) => {
                        if let Some(p) = prev
                            && k < p
                        {
                            sorted = false;
                            break 'outer;
                        }
                        prev = Some(k);
                    }
                    None => {
                        sorted = false;
                        break 'outer;
                    }
                }
            }
        }
        flags[col_idx] = sorted;
    }
    flags
}

fn parallel_filter_locs(
    batches: &[RecordBatch],
    predicates: &[CompiledPredicate],
    grid_filters: &[(usize, serde_json::Value)],
    limit: Option<usize>,
) -> Vec<u64> {
    let n_workers = worker_count(batches.len());
    if n_workers == 1 {
        let mut out = Vec::new();
        for (b_idx, batch) in batches.iter().enumerate() {
            let rows = filter_batch_indices(batch, predicates, grid_filters);
            for r in rows {
                out.push(pack_loc(b_idx, r as usize));
                if let Some(lim) = limit
                    && out.len() >= lim
                {
                    return out;
                }
            }
        }
        return out;
    }

    let chunk_batches = batches.len().div_ceil(n_workers);
    let parts: Vec<Vec<u64>> = std::thread::scope(|s| {
        let handles: Vec<_> = batches
            .chunks(chunk_batches)
            .enumerate()
            .map(|(w_idx, slice)| {
                let start_b = w_idx * chunk_batches;
                s.spawn(move || {
                    let mut local = Vec::new();
                    for (rel_b, batch) in slice.iter().enumerate() {
                        let b_idx = start_b + rel_b;
                        let rows = filter_batch_indices(batch, predicates, grid_filters);
                        local.extend(rows.into_iter().map(|r| pack_loc(b_idx, r as usize)));
                        if let Some(lim) = limit
                            && local.len() >= lim
                        {
                            local.truncate(lim);
                            break;
                        }
                    }
                    local
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    let total_len: usize = parts.iter().map(Vec::len).sum();
    let cap = limit.map_or(total_len, |l| l.min(total_len));
    let mut out = Vec::with_capacity(cap);
    for p in parts {
        if let Some(lim) = limit {
            let rem = lim.saturating_sub(out.len());
            if rem == 0 {
                break;
            }
            out.extend_from_slice(&p[..p.len().min(rem)]);
        } else {
            out.extend_from_slice(&p);
        }
    }
    out
}

#[derive(Copy, Clone, Eq, PartialEq)]
struct KeyLoc {
    /// Order-preserving sort key (already inverted for DESC; nulls use `u64::MAX` + `is_null=true`).
    key: u64,
    /// `0` for non-null, `1` for null (ensures nulls always sort last regardless of ASC/DESC).
    null_rank: u8,
    loc: u64,
}

impl Ord for KeyLoc {
    #[inline(always)]
    fn cmp(&self, other: &Self) -> Ordering {
        self.null_rank
            .cmp(&other.null_rank)
            .then_with(|| self.key.cmp(&other.key))
            .then_with(|| self.loc.cmp(&other.loc))
    }
}

impl PartialOrd for KeyLoc {
    #[inline(always)]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Option 1: Parallel key-packed Top-K selection (`select_nth_unstable`) + parallel merge.
/// Zero pointer chasing during comparisons: every sort key is packed inline as a `u64`.
fn parallel_scalar_sort(
    batches: &[RecordBatch],
    col_idx: usize,
    desc: bool,
    predicates: &[CompiledPredicate],
    grid_filters: &[(usize, serde_json::Value)],
    limit: Option<usize>,
) -> Vec<u64> {
    let unfiltered = predicates.is_empty() && grid_filters.is_empty();
    let n_workers = worker_count(batches.len());
    let chunk_batches = batches.len().div_ceil(n_workers);

    let mut shards: Vec<Vec<KeyLoc>> = std::thread::scope(|s| {
        let handles: Vec<_> = batches
            .chunks(chunk_batches)
            .enumerate()
            .map(|(w_idx, slice)| {
                let start_b = w_idx * chunk_batches;
                s.spawn(move || {
                    let est: usize = if unfiltered {
                        slice.iter().map(RecordBatch::num_rows).sum()
                    } else {
                        1024
                    };
                    let mut local = Vec::with_capacity(est);

                    for (rel_b, batch) in slice.iter().enumerate() {
                        let b_idx = start_b + rel_b;
                        let col = TypedCol::from_array(batch.column(col_idx).as_ref());
                        if unfiltered {
                            for r in 0..batch.num_rows() {
                                local.push(make_key_loc(&col, b_idx, r, desc));
                            }
                        } else {
                            let rows = filter_batch_indices(batch, predicates, grid_filters);
                            for r in rows {
                                local.push(make_key_loc(&col, b_idx, r as usize, desc));
                            }
                        }
                    }

                    if let Some(k) = limit {
                        if local.len() > k {
                            // O(N/P) linear-time Top-K selection per thread!
                            local.select_nth_unstable(k);
                            local.truncate(k);
                        }
                    } else {
                        // Full-table sort: sort each shard in parallel!
                        local.sort_unstable();
                    }
                    local
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    if let Some(k) = limit {
        let total: usize = shards.iter().map(Vec::len).sum();
        let mut combined = Vec::with_capacity(total);
        for sh in shards {
            combined.extend(sh);
        }
        if combined.len() > k {
            combined.select_nth_unstable(k);
            combined.truncate(k);
        }
        combined.sort_unstable();
        combined.into_iter().map(|kl| kl.loc).collect()
    } else if shards.len() == 1 {
        shards.pop().unwrap().into_iter().map(|kl| kl.loc).collect()
    } else {
        kway_merge_key_locs(shards)
    }
}

#[inline(always)]
fn make_key_loc(col: &TypedCol<'_>, b_idx: usize, r: usize, desc: bool) -> KeyLoc {
    match col.scalar_sort_key(r) {
        Some(k) => KeyLoc {
            key: if desc { !k } else { k },
            null_rank: 0,
            loc: pack_loc(b_idx, r),
        },
        None => KeyLoc {
            key: u64::MAX,
            null_rank: 1,
            loc: pack_loc(b_idx, r),
        },
    }
}

/// Fast pairwise parallel merge of pre-sorted shards into a single sorted `Vec<u64>`.
fn kway_merge_key_locs(mut shards: Vec<Vec<KeyLoc>>) -> Vec<u64> {
    while shards.len() > 1 {
        let pairs: Vec<(Vec<KeyLoc>, Option<Vec<KeyLoc>>)> = {
            let mut it = shards.into_iter();
            let mut p = Vec::new();
            while let Some(a) = it.next() {
                p.push((a, it.next()));
            }
            p
        };
        shards = std::thread::scope(|s| {
            let handles: Vec<_> = pairs
                .into_iter()
                .map(|(a, b_opt)| {
                    s.spawn(move || match b_opt {
                        None => a,
                        Some(b) => merge_two_sorted(a, b),
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
    }
    shards
        .pop()
        .unwrap_or_default()
        .into_iter()
        .map(|kl| kl.loc)
        .collect()
}

fn merge_two_sorted(a: Vec<KeyLoc>, b: Vec<KeyLoc>) -> Vec<KeyLoc> {
    let mut out = Vec::with_capacity(a.len() + b.len());
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        if a[i] <= b[j] {
            out.push(a[i]);
            i += 1;
        } else {
            out.push(b[j]);
            j += 1;
        }
    }
    if i < a.len() {
        out.extend_from_slice(&a[i..]);
    }
    if j < b.len() {
        out.extend_from_slice(&b[j..]);
    }
    out
}

/// Parallel low-cardinality dictionary counting sort for `Utf8` columns (e.g. `symbol`, `side`,
/// `venue`, `share_class`, `currency_code`). Falls back to parallel comparison sort if distinct
/// values exceed `MAX_BUCKET_CARDINALITY`.
fn parallel_string_sort(
    batches: &[RecordBatch],
    col_idx: usize,
    desc: bool,
    predicates: &[CompiledPredicate],
    grid_filters: &[(usize, serde_json::Value)],
    limit: Option<usize>,
) -> Vec<u64> {
    let unfiltered = predicates.is_empty() && grid_filters.is_empty();
    let n_workers = worker_count(batches.len());
    let chunk_batches = batches.len().div_ceil(n_workers);

    // Step 1: Parallel per-shard bucketing into `HashMap<String, Vec<u64>>` (aborts to None if high cardinality).
    type BucketShard = (HashMap<String, Vec<u64>>, Vec<u64>);
    let shard_results: Vec<Option<BucketShard>> = std::thread::scope(|s| {
        let handles: Vec<_> = batches
            .chunks(chunk_batches)
            .enumerate()
            .map(|(w_idx, slice)| {
                let start_b = w_idx * chunk_batches;
                s.spawn(move || {
                    let mut buckets: HashMap<String, Vec<u64>> = HashMap::new();
                    let mut nulls: Vec<u64> = Vec::new();
                    for (rel_b, batch) in slice.iter().enumerate() {
                        let b_idx = start_b + rel_b;
                        let col = TypedCol::from_array(batch.column(col_idx).as_ref());
                        let mut push_row = |r: usize| -> bool {
                            let loc = pack_loc(b_idx, r);
                            match col.str_val(r) {
                                Some(sv) => {
                                    if let Some(vec) = buckets.get_mut(sv) {
                                        vec.push(loc);
                                    } else {
                                        if buckets.len() >= MAX_BUCKET_CARDINALITY {
                                            return false;
                                        }
                                        buckets.insert(sv.to_owned(), vec![loc]);
                                    }
                                }
                                None => nulls.push(loc),
                            }
                            true
                        };
                        if unfiltered {
                            for r in 0..batch.num_rows() {
                                if !push_row(r) {
                                    return None;
                                }
                            }
                        } else {
                            for r in filter_batch_indices(batch, predicates, grid_filters) {
                                if !push_row(r as usize) {
                                    return None;
                                }
                            }
                        }
                    }
                    Some((buckets, nulls))
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    if shard_results.iter().any(Option::is_none) {
        return parallel_multi_col_sort(batches, &[(col_idx, desc)], predicates, grid_filters, limit);
    }

    // Step 2: Gather global sorted distinct keys, then concatenate matching buckets up to `limit`!
    let mut keys: Vec<String> = {
        let mut set = std::collections::BTreeSet::new();
        for (map, _) in shard_results.iter().flatten() {
            for k in map.keys() {
                set.insert(k.clone());
            }
        }
        set.into_iter().collect()
    };
    if desc {
        keys.reverse();
    }

    let total_rows: usize = shard_results
        .iter()
        .flatten()
        .map(|(m, n)| m.values().map(Vec::len).sum::<usize>() + n.len())
        .sum();
    let cap = limit.map_or(total_rows, |l| l.min(total_rows));
    let mut out = Vec::with_capacity(cap);

    'keys: for key in &keys {
        for res in &shard_results {
            if let Some((map, _)) = res
                && let Some(locs) = map.get(key)
            {
                if let Some(lim) = limit {
                    let rem = lim.saturating_sub(out.len());
                    if rem == 0 {
                        break 'keys;
                    }
                    out.extend_from_slice(&locs[..locs.len().min(rem)]);
                } else {
                    out.extend_from_slice(locs);
                }
            }
        }
    }

    // Nulls always sort last.
    for (_, nulls) in shard_results.iter().flatten() {
        if let Some(lim) = limit {
            let rem = lim.saturating_sub(out.len());
            if rem == 0 {
                break;
            }
            out.extend_from_slice(&nulls[..nulls.len().min(rem)]);
        } else {
            out.extend_from_slice(nulls);
        }
    }

    out
}

/// Multi-column / high-cardinality fallback sort (parallel filter + hoisted column compare + Top-K).
fn parallel_multi_col_sort(
    batches: &[RecordBatch],
    sort_cols: &[(usize, bool)],
    predicates: &[CompiledPredicate],
    grid_filters: &[(usize, serde_json::Value)],
    limit: Option<usize>,
) -> Vec<u64> {
    let unfiltered = predicates.is_empty() && grid_filters.is_empty();
    let mut locs: Vec<u64> = if unfiltered {
        let total: usize = batches.iter().map(RecordBatch::num_rows).sum();
        let mut v = Vec::with_capacity(total);
        for (b_idx, batch) in batches.iter().enumerate() {
            for r in 0..batch.num_rows() {
                v.push(pack_loc(b_idx, r));
            }
        }
        v
    } else {
        parallel_filter_locs(batches, predicates, grid_filters, None)
    };

    let hoisted: Vec<(Vec<TypedCol<'_>>, bool)> = sort_cols
        .iter()
        .map(|&(col_idx, desc)| {
            let per_batch: Vec<TypedCol<'_>> = batches
                .iter()
                .map(|b| TypedCol::from_array(b.column(col_idx).as_ref()))
                .collect();
            (per_batch, desc)
        })
        .collect();

    let cmp = |&a: &u64, &b: &u64| {
        let (ba, ra) = unpack_loc(a);
        let (bb, rb) = unpack_loc(b);
        for (per_batch, desc) in &hoisted {
            let va = per_batch[ba].cell(ra);
            let vb = per_batch[bb].cell(rb);
            let ord = compare_cells(&va, &vb);
            if ord != Ordering::Equal {
                return if *desc { ord.reverse() } else { ord };
            }
        }
        a.cmp(&b)
    };

    if let Some(k) = limit
        && locs.len() > k
    {
        locs.select_nth_unstable_by(k, cmp);
        locs.truncate(k);
    }
    locs.sort_unstable_by(cmp);
    locs
}

#[inline(always)]
fn add_row_to_agg(
    map: &mut HashMap<String, (i64, f64)>,
    gcol: &TypedCol<'_>,
    vcol: Option<&TypedCol<'_>>,
    row: usize,
) {
    let val = vcol.map_or(1.0, |vc| match vc.cell(row) {
        CellValue::Int(v) => v as f64,
        CellValue::Float(v) => v,
        _ => 0.0,
    });
    if let Some(s) = gcol.str_val(row) {
        if let Some(entry) = map.get_mut(s) {
            entry.0 += 1;
            entry.1 += val;
            return;
        }
        map.insert(s.to_owned(), (1, val));
        return;
    }
    let key = match gcol.cell(row) {
        CellValue::Null => "(null)".to_owned(),
        other => cell_to_display_string(&other),
    };
    let entry = map.entry(key).or_insert((0, 0.0));
    entry.0 += 1;
    entry.1 += val;
}

fn aggregate_parallel(
    batches: &[RecordBatch],
    group_idx: usize,
    val_idx: Option<usize>,
    unfiltered: bool,
    predicates: &[CompiledPredicate],
    grid_filters: &[(usize, serde_json::Value)],
) -> (HashMap<String, (i64, f64)>, usize) {
    let n_workers = worker_count(batches.len());
    let chunk_batches = batches.len().div_ceil(n_workers);

    type PartialAgg = (HashMap<String, (i64, f64)>, usize);
    let partials: Vec<PartialAgg> = std::thread::scope(|s| {
        let handles: Vec<_> = batches
            .chunks(chunk_batches)
            .map(|slice| {
                s.spawn(move || {
                    let mut local: HashMap<String, (i64, f64)> = HashMap::new();
                    let mut count = 0usize;
                    for batch in slice {
                        let gcol = TypedCol::from_array(batch.column(group_idx).as_ref());
                        let vcol = val_idx.map(|vi| TypedCol::from_array(batch.column(vi).as_ref()));
                        if unfiltered {
                            let n = batch.num_rows();
                            count += n;
                            for r in 0..n {
                                add_row_to_agg(&mut local, &gcol, vcol.as_ref(), r);
                            }
                        } else {
                            let rows = filter_batch_indices(batch, predicates, grid_filters);
                            count += rows.len();
                            for r in rows {
                                add_row_to_agg(&mut local, &gcol, vcol.as_ref(), r as usize);
                            }
                        }
                    }
                    (local, count)
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    let mut merged: HashMap<String, (i64, f64)> = HashMap::new();
    let mut total = 0usize;
    for (part, c) in partials {
        total += c;
        for (k, (cnt, sum)) in part {
            let entry = merged.entry(k).or_insert((0, 0.0));
            entry.0 += cnt;
            entry.1 += sum;
        }
    }
    (merged, total)
}

fn aggregate_sequential_limit(
    batches: &[RecordBatch],
    group_idx: usize,
    val_idx: Option<usize>,
    predicates: &[CompiledPredicate],
    grid_filters: &[(usize, serde_json::Value)],
    limit: usize,
) -> (HashMap<String, (i64, f64)>, usize) {
    let unfiltered = predicates.is_empty() && grid_filters.is_empty();
    let mut map: HashMap<String, (i64, f64)> = HashMap::new();
    let mut total = 0usize;

    for batch in batches {
        if total >= limit {
            break;
        }
        let gcol = TypedCol::from_array(batch.column(group_idx).as_ref());
        let vcol = val_idx.map(|vi| TypedCol::from_array(batch.column(vi).as_ref()));
        if unfiltered {
            let take_n = (limit - total).min(batch.num_rows());
            for r in 0..take_n {
                add_row_to_agg(&mut map, &gcol, vcol.as_ref(), r);
            }
            total += take_n;
        } else {
            let rows = filter_batch_indices(batch, predicates, grid_filters);
            let take_n = (limit - total).min(rows.len());
            for &r in &rows[..take_n] {
                add_row_to_agg(&mut map, &gcol, vcol.as_ref(), r as usize);
            }
            total += take_n;
        }
    }
    (map, total)
}

fn aggregate_paged(
    paged: &PagedQuery,
    group_idx: usize,
    val_idx: Option<usize>,
) -> (HashMap<String, (i64, f64)>, usize) {
    let mut map: HashMap<String, (i64, f64)> = HashMap::new();
    let total = paged.total_rows();
    match &paged.source {
        PagedSource::ZeroCopyRange {
            batches,
            batch_offsets,
            source_total_rows,
            reverse,
        } => {
            if !*reverse {
                let mut rem = total;
                for batch in batches.iter() {
                    if rem == 0 {
                        break;
                    }
                    let take_n = rem.min(batch.num_rows());
                    let gcol = TypedCol::from_array(batch.column(group_idx).as_ref());
                    let vcol = val_idx.map(|vi| TypedCol::from_array(batch.column(vi).as_ref()));
                    for r in 0..take_n {
                        add_row_to_agg(&mut map, &gcol, vcol.as_ref(), r);
                    }
                    rem -= take_n;
                }
            } else {
                let gcols: Vec<TypedCol<'_>> = batches
                    .iter()
                    .map(|b| TypedCol::from_array(b.column(group_idx).as_ref()))
                    .collect();
                let vcols: Option<Vec<TypedCol<'_>>> = val_idx.map(|vi| {
                    batches
                        .iter()
                        .map(|b| TypedCol::from_array(b.column(vi).as_ref()))
                        .collect()
                });
                for pos in 0..total {
                    let global_idx = source_total_rows - 1 - pos;
                    let b_idx = match batch_offsets.binary_search(&global_idx) {
                        Ok(i) => i,
                        Err(i) => i - 1,
                    };
                    let r_idx = global_idx - batch_offsets[b_idx];
                    add_row_to_agg(
                        &mut map,
                        &gcols[b_idx],
                        vcols.as_ref().map(|v| &v[b_idx]),
                        r_idx,
                    );
                }
            }
        }
        PagedSource::Indexed { batches, locs } => {
            let gcols: Vec<TypedCol<'_>> = batches
                .iter()
                .map(|b| TypedCol::from_array(b.column(group_idx).as_ref()))
                .collect();
            let vcols: Option<Vec<TypedCol<'_>>> = val_idx.map(|vi| {
                batches
                    .iter()
                    .map(|b| TypedCol::from_array(b.column(vi).as_ref()))
                    .collect()
            });
            for &loc in &locs[..total] {
                let (b_idx, r_idx) = unpack_loc(loc);
                add_row_to_agg(
                    &mut map,
                    &gcols[b_idx],
                    vcols.as_ref().map(|v| &v[b_idx]),
                    r_idx,
                );
            }
        }
    }
    (map, total)
}

fn validate_source_name(source: &str) -> Result<()> {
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
    Ok(())
}

fn parse_cmp_op(op: &str) -> Option<CmpOp> {
    match op {
        "eq" => Some(CmpOp::Eq),
        "ne" => Some(CmpOp::Ne),
        "lt" => Some(CmpOp::Lt),
        "lte" => Some(CmpOp::Lte),
        "gt" => Some(CmpOp::Gt),
        "gte" => Some(CmpOp::Gte),
        _ => None,
    }
}

fn compile_predicate(schema: &Schema, pred: &Predicate) -> Option<CompiledPredicate> {
    let col = schema.index_of(&pred.col).ok()?;
    let dt = schema.field(col).data_type();
    match pred.op.as_str() {
        "is_null" => return Some(CompiledPredicate::IsNull(col)),
        "is_not_null" => return Some(CompiledPredicate::IsNotNull(col)),
        "in" => {
            let values_lower: Vec<String> = pred
                .val
                .split(',')
                .map(|s| s.trim().to_lowercase())
                .filter(|s| !s.is_empty())
                .collect();
            return Some(CompiledPredicate::StrIn { col, values_lower });
        }
        _ => {}
    }

    if let Some(cmp) = parse_cmp_op(&pred.op) {
        match dt {
            DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64 => {
                if let Ok(target) = pred.val.trim().parse::<i64>() {
                    return Some(CompiledPredicate::IntCmp { col, op: cmp, target });
                }
            }
            DataType::Float32 | DataType::Float64 => {
                if let Ok(target) = pred.val.trim().parse::<f64>() {
                    return Some(CompiledPredicate::FloatCmp { col, op: cmp, target });
                }
            }
            DataType::Boolean => {
                if let Ok(target) = pred.val.trim().to_ascii_lowercase().parse::<bool>()
                    && matches!(cmp, CmpOp::Eq | CmpOp::Ne)
                {
                    return Some(CompiledPredicate::BoolEq {
                        col,
                        target,
                        negate: matches!(cmp, CmpOp::Ne),
                    });
                }
            }
            DataType::Date32 => {
                if let Some(target) = parse_iso_to_date32(&pred.val) {
                    return Some(CompiledPredicate::DateCmp { col, op: cmp, target });
                }
            }
            DataType::Utf8 | DataType::LargeUtf8 => match cmp {
                CmpOp::Eq => {
                    return Some(CompiledPredicate::StrEq {
                        col,
                        needle_lower: pred.val.to_lowercase(),
                        raw: pred.val.clone(),
                    });
                }
                CmpOp::Ne => {
                    return Some(CompiledPredicate::StrNe {
                        col,
                        needle_lower: pred.val.to_lowercase(),
                        raw: pred.val.clone(),
                    });
                }
                _ => {}
            },
            _ => {}
        }
    }

    Some(CompiledPredicate::Generic {
        col,
        op: pred.op.clone(),
        val: pred.val.clone(),
    })
}

fn filter_batch_indices(
    batch: &RecordBatch,
    predicates: &[CompiledPredicate],
    grid_filters: &[(usize, serde_json::Value)],
) -> Vec<u32> {
    let cols: Vec<TypedCol<'_>> = batch
        .columns()
        .iter()
        .map(|c| TypedCol::from_array(c.as_ref()))
        .collect();
    let num_rows = batch.num_rows();
    let mut out = Vec::new();

    'row: for row in 0..num_rows {
        for pred in predicates {
            if !eval_compiled_predicate(&cols, row, pred) {
                continue 'row;
            }
        }
        for (col_idx, spec) in grid_filters {
            let val = cols[*col_idx].cell(row);
            if !eval_grid_filter(&val, spec) {
                continue 'row;
            }
        }
        out.push(row as u32);
    }
    out
}

#[inline(always)]
fn eval_compiled_predicate(cols: &[TypedCol<'_>], row: usize, pred: &CompiledPredicate) -> bool {
    match pred {
        CompiledPredicate::IsNull(c) => cols[*c].is_null(row),
        CompiledPredicate::IsNotNull(c) => !cols[*c].is_null(row),
        CompiledPredicate::StrIn { col, values_lower } => match cols[*col] {
            TypedCol::Utf8(a) => {
                if a.is_null(row) {
                    return false;
                }
                let s = a.value(row);
                values_lower.iter().any(|v| s.eq_ignore_ascii_case(v))
            }
            TypedCol::LargeUtf8(a) => {
                if a.is_null(row) {
                    return false;
                }
                let s = a.value(row);
                values_lower.iter().any(|v| s.eq_ignore_ascii_case(v))
            }
            _ => false,
        },
        CompiledPredicate::StrEq { col, needle_lower, raw } => match cols[*col] {
            TypedCol::Utf8(a) => {
                if a.is_null(row) {
                    return false;
                }
                let s = a.value(row);
                s == raw.as_str() || s.eq_ignore_ascii_case(needle_lower)
            }
            TypedCol::LargeUtf8(a) => {
                if a.is_null(row) {
                    return false;
                }
                let s = a.value(row);
                s == raw.as_str() || s.eq_ignore_ascii_case(needle_lower)
            }
            _ => false,
        },
        CompiledPredicate::StrNe { col, needle_lower, raw } => match cols[*col] {
            TypedCol::Utf8(a) => {
                if a.is_null(row) {
                    return false;
                }
                let s = a.value(row);
                !(s == raw.as_str() || s.eq_ignore_ascii_case(needle_lower))
            }
            TypedCol::LargeUtf8(a) => {
                if a.is_null(row) {
                    return false;
                }
                let s = a.value(row);
                !(s == raw.as_str() || s.eq_ignore_ascii_case(needle_lower))
            }
            _ => false,
        },
        CompiledPredicate::IntCmp { col, op, target } => match cols[*col].cell(row) {
            CellValue::Int(v) => match op {
                CmpOp::Eq => v == *target,
                CmpOp::Ne => v != *target,
                CmpOp::Lt => v < *target,
                CmpOp::Lte => v <= *target,
                CmpOp::Gt => v > *target,
                CmpOp::Gte => v >= *target,
            },
            _ => false,
        },
        CompiledPredicate::FloatCmp { col, op, target } => match cols[*col].cell(row) {
            CellValue::Float(v) => match op {
                CmpOp::Eq => (v - *target).abs() < 1e-9,
                CmpOp::Ne => (v - *target).abs() >= 1e-9,
                CmpOp::Lt => v < *target,
                CmpOp::Lte => v <= *target,
                CmpOp::Gt => v > *target,
                CmpOp::Gte => v >= *target,
            },
            _ => false,
        },
        CompiledPredicate::BoolEq { col, target, negate } => match cols[*col] {
            TypedCol::Bool(a) => !a.is_null(row) && ((a.value(row) == *target) ^ *negate),
            _ => false,
        },
        CompiledPredicate::DateCmp { col, op, target } => match cols[*col] {
            TypedCol::Date32(a) => {
                if a.is_null(row) {
                    return false;
                }
                let v = a.value(row);
                match op {
                    CmpOp::Eq => v == *target,
                    CmpOp::Ne => v != *target,
                    CmpOp::Lt => v < *target,
                    CmpOp::Lte => v <= *target,
                    CmpOp::Gt => v > *target,
                    CmpOp::Gte => v >= *target,
                }
            }
            _ => false,
        },
        CompiledPredicate::Generic { col, op, val } => {
            let cell = cols[*col].cell(row);
            if matches!(cell, CellValue::Null) {
                return false;
            }
            eval_text_op(&cell_to_display_string(&cell), op, val)
        }
    }
}

fn cell_to_display_string(val: &CellValue<'_>) -> String {
    match val {
        CellValue::Null => String::new(),
        CellValue::Int(v) => v.to_string(),
        CellValue::Float(v) => v.to_string(),
        CellValue::Bool(v) => v.to_string(),
        CellValue::Date32(days) => date32_to_iso(*days),
        CellValue::Str(s) => (*s).to_owned(),
    }
}

fn date32_to_iso(days: i32) -> String {
    let z = days as i64 + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = if m <= 2 { y + 1 } else { y };
    format!("{year:04}-{m:02}-{d:02}")
}

fn parse_iso_to_date32(s: &str) -> Option<i32> {
    let mut parts = s.trim().split('-');
    let y: i64 = parts.next()?.parse().ok()?;
    let m: i64 = parts.next()?.parse().ok()?;
    let d: i64 = parts.next()?.parse().ok()?;
    if parts.next().is_some() || !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    let y_adj = if m <= 2 { y - 1 } else { y };
    let era = if y_adj >= 0 { y_adj } else { y_adj - 399 } / 400;
    let yoe = (y_adj - era * 400) as u64;
    let mp = if m > 2 { m - 3 } else { m + 9 } as u64;
    let doy = (153 * mp + 2) / 5 + (d as u64) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some((era * 146_097 + doe as i64 - 719_468) as i32)
}

#[inline(always)]
fn compare_cells(a: &CellValue<'_>, b: &CellValue<'_>) -> Ordering {
    match (a, b) {
        (CellValue::Null, CellValue::Null) => Ordering::Equal,
        (CellValue::Null, _) => Ordering::Greater,
        (_, CellValue::Null) => Ordering::Less,
        (CellValue::Int(x), CellValue::Int(y)) => x.cmp(y),
        (CellValue::Float(x), CellValue::Float(y)) => x.partial_cmp(y).unwrap_or(Ordering::Equal),
        (CellValue::Bool(x), CellValue::Bool(y)) => x.cmp(y),
        (CellValue::Date32(x), CellValue::Date32(y)) => x.cmp(y),
        (CellValue::Str(x), CellValue::Str(y)) => x.cmp(y),
        _ => cell_to_display_string(a).cmp(&cell_to_display_string(b)),
    }
}

fn eval_text_op(hay: &str, op: &str, needle: &str) -> bool {
    let h = hay.to_lowercase();
    let n = needle.to_lowercase();
    match op {
        "eq" => h == n,
        "ne" => h != n,
        "lt" => h < n,
        "lte" => h <= n,
        "gt" => h > n,
        "gte" => h >= n,
        "contains" => h.contains(&n),
        "not_contains" => !h.contains(&n),
        "starts_with" => h.starts_with(&n),
        "ends_with" => h.ends_with(&n),
        _ => true,
    }
}

fn eval_grid_filter(val: &CellValue<'_>, spec: &serde_json::Value) -> bool {
    if let Some(op) = spec.get("operator").and_then(|v| v.as_str()) {
        let c1 = spec
            .get("condition1")
            .map(|c| eval_grid_condition(val, c))
            .unwrap_or(true);
        let c2 = spec
            .get("condition2")
            .map(|c| eval_grid_condition(val, c))
            .unwrap_or(true);
        return if op.eq_ignore_ascii_case("OR") {
            c1 || c2
        } else {
            c1 && c2
        };
    }
    eval_grid_condition(val, spec)
}

fn eval_grid_condition(val: &CellValue<'_>, cond: &serde_json::Value) -> bool {
    let filter_type = cond
        .get("filterType")
        .and_then(|v| v.as_str())
        .unwrap_or("text");
    let op = cond
        .get("type")
        .and_then(|v| v.as_str())
        .unwrap_or("contains");

    if op == "blank" {
        return matches!(val, CellValue::Null)
            || matches!(val, CellValue::Str(s) if s.is_empty());
    }
    if op == "notBlank" {
        return !matches!(val, CellValue::Null)
            && !matches!(val, CellValue::Str(s) if s.is_empty());
    }

    if filter_type == "number" {
        let num = match val {
            CellValue::Int(v) => *v as f64,
            CellValue::Float(v) => *v,
            _ => return false,
        };
        let Some(target) = cond.get("filter").and_then(|v| v.as_f64()) else {
            return true;
        };
        let target_to = cond.get("filterTo").and_then(|v| v.as_f64());
        return match op {
            "equals" => (num - target).abs() < 1e-9,
            "notEqual" => (num - target).abs() >= 1e-9,
            "lessThan" => num < target,
            "lessThanOrEqual" => num <= target,
            "greaterThan" => num > target,
            "greaterThanOrEqual" => num >= target,
            "inRange" => target_to.map_or(num >= target, |hi| num >= target && num <= hi),
            _ => true,
        };
    }

    let Some(needle) = cond.get("filter").and_then(|v| v.as_str()) else {
        return true;
    };
    let hay = cell_to_display_string(val);
    let mapped_op = match op {
        "equals" => "eq",
        "notEqual" => "ne",
        "contains" => "contains",
        "notContains" => "not_contains",
        "startsWith" => "starts_with",
        "endsWith" => "ends_with",
        _ => return true,
    };
    eval_text_op(&hay, mapped_op, needle)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn workspace_catalog() -> DataCatalog {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
        DataCatalog::new(root)
    }

    #[test]
    fn loads_and_filters_equity_csv_generically() {
        let catalog = workspace_catalog();
        let (schema, all) = catalog.query_batches("equity-000.csv", "", 64).unwrap();
        assert_eq!(schema.fields().len(), 5);
        let total_rows: usize = all.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 255);

        let filter = r#"{
            "predicates": [
                {"col": "share_class", "op": "eq", "val": "PREFERRED"},
                {"col": "voting_rights", "op": "eq", "val": "false"}
            ],
            "defaultSort": [{"col": "shares_outstanding", "dir": "desc"}]
        }"#;
        let (_, pref) = catalog.query_batches("equity-000.csv", filter, 64).unwrap();
        let pref_rows: usize = pref.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(pref_rows, 6);
    }

    #[test]
    fn loads_and_filters_account_csv_generically_without_rust_changes() {
        let catalog = workspace_catalog();
        let (schema, all) = catalog.query_batches("account-000.csv", "", 64).unwrap();
        assert_eq!(schema.fields().len(), 8);
        let total_rows: usize = all.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 14);

        let filter = r#"{
            "predicates": [
                {"col": "account_type", "op": "eq", "val": "CASH"},
                {"col": "currency_code", "op": "eq", "val": "EUR"},
                {"col": "closed_on", "op": "is_null"}
            ],
            "defaultSort": [{"col": "opened_on", "dir": "desc"}]
        }"#;
        let (_, eur_cash) = catalog.query_batches("account-000.csv", filter, 64).unwrap();
        assert_eq!(eur_cash.len(), 1);
        assert_eq!(eur_cash[0].num_rows(), 3);

        let ids = eur_cash[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.value(0), 111);

        let closed_filter = r#"{"predicates":[{"col":"closed_on","op":"is_not_null"}]}"#;
        let (_, closed) = catalog
            .query_batches("account-000.csv", closed_filter, 64)
            .unwrap();
        assert!(closed.is_empty());
    }

    #[test]
    fn paged_query_supports_scalar_string_and_presorted_sorts() {
        let catalog = workspace_catalog();

        // Pre-sorted fast path DESC on instrument_id
        let desc_id = catalog
            .open_paged(
                "equity-000.csv",
                r#"{"gridQuery":{"sort":[{"col":"instrument_id","dir":"desc"}],"filter":{}}}"#,
            )
            .unwrap();
        assert_eq!(desc_id.total_rows(), 255);
        let p0 = desc_id.slice_page(0, 5).unwrap().unwrap();
        let ids = p0.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(ids.value(0), 1000254);
        assert_eq!(ids.value(4), 1000250);

        // Scalar float Top-K sort on par_value DESC with limit 10
        let par_desc = catalog
            .open_paged(
                "equity-000.csv",
                r#"{"limit":10,"gridQuery":{"sort":[{"col":"par_value","dir":"desc"}],"filter":{}}}"#,
            )
            .unwrap();
        assert_eq!(par_desc.total_rows(), 10);
        let p_par = par_desc.slice_page(0, 10).unwrap().unwrap();
        let pars = p_par
            .column(3)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!((pars.value(0) - 5.0).abs() < 1e-9);

        // String bucket sort on share_class DESC ("PREFERRED" first)
        let str_desc = catalog
            .open_paged(
                "equity-000.csv",
                r#"{"gridQuery":{"sort":[{"col":"share_class","dir":"desc"}],"filter":{}}}"#,
            )
            .unwrap();
        let p_str = str_desc.slice_page(0, 6).unwrap().unwrap();
        let cls = p_str
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for i in 0..6 {
            assert_eq!(cls.value(i), "PREFERRED");
        }
    }

    #[test]
    fn respects_limit_and_batch_size_in_streaming_mode() {
        let catalog = workspace_catalog();
        let filter = r#"{"limit": 100, "batchSize": 30}"#;
        let mut stream = catalog.open_stream("equity-000.csv", filter).unwrap();
        let mut sizes = Vec::new();
        while let Some(b) = stream.next_chunk().unwrap() {
            sizes.push(b.num_rows());
        }
        assert_eq!(sizes, vec![30, 30, 30, 10]);
    }

    #[test]
    fn rejects_path_traversal_dataset_names() {
        let catalog = workspace_catalog();
        assert!(catalog.open_stream("../etc/passwd", "").is_err());
        assert!(catalog.open_stream("/etc/passwd.csv", "").is_err());
        assert!(catalog.open_stream("equity-000.txt", "").is_err());
    }

    #[test]
    fn date32_iso_roundtrip() {
        let d = parse_iso_to_date32("2018-01-02").unwrap();
        assert_eq!(date32_to_iso(d), "2018-01-02");
        let d2 = parse_iso_to_date32("2019-03-04").unwrap();
        assert_eq!(date32_to_iso(d2), "2019-03-04");
        assert!(d2 > d);
    }

    #[test]
    fn cold_thundering_herd_parses_csv_only_once() {
        let catalog = workspace_catalog();
        let barrier = Arc::new(std::sync::Barrier::new(16));
        let mut handles = Vec::new();
        for _ in 0..16 {
            let cat = catalog.clone();
            let b = barrier.clone();
            handles.push(std::thread::spawn(move || {
                b.wait();
                let (_, batches) = cat.query_batches("equity-000.csv", "", 64).unwrap();
                let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
                assert_eq!(rows, 255);
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(catalog.parse_count.load(AtomicOrdering::SeqCst), 1);
    }

    #[test]
    fn f64_order_key_preserves_signed_ordering() {
        let vals = [f64::NEG_INFINITY, -100.5, -0.01, -0.0, 0.0, 0.01, 1.0, 445.0, f64::INFINITY];
        for w in vals.windows(2) {
            assert!(f64_order_key(w[0]) <= f64_order_key(w[1]));
        }
        assert_eq!(f64_order_key(-0.0), f64_order_key(0.0));
    }

    #[test]
    fn aggregates_groups_respecting_filters() {
        let catalog = workspace_catalog();
        let (_, batch_opt, total) = catalog
            .aggregate_by("equity-000.csv", "", "share_class", Some("shares_outstanding"))
            .unwrap();
        assert_eq!(total, 255);
        let batch = batch_opt.unwrap();
        assert_eq!(batch.num_rows(), 4);
        let groups = batch.column(0).as_any().downcast_ref::<StringArray>().unwrap();
        let counts = batch.column(1).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(groups.value(0), "COMMON");
        assert_eq!(counts.value(0), 240);

        let cash_filter = r#"{"predicates":[{"col":"account_type","op":"eq","val":"CASH"}]}"#;
        let (_, acc_opt, acc_total) = catalog
            .aggregate_by("account-000.csv", cash_filter, "currency_code", None)
            .unwrap();
        assert_eq!(acc_total, 11);
        assert_eq!(acc_opt.unwrap().num_rows(), 4);

        let empty_filter = r#"{"predicates":[{"col":"closed_on","op":"is_not_null"}]}"#;
        let (_, empty_opt, empty_total) = catalog
            .aggregate_by("account-000.csv", empty_filter, "currency_code", None)
            .unwrap();
        assert_eq!(empty_total, 0);
        assert!(empty_opt.is_none());
    }

    #[test]
    fn export_batches_to_arrow_ipc_roundtrips_zero_copy() {
        let catalog = workspace_catalog();
        let (schema, batches) = catalog.cached_schema_and_batches("venues-000.csv").unwrap();
        let bytes = DataCatalog::export_batches_to_arrow_ipc(schema.clone(), &batches).unwrap();
        assert!(bytes.len() > 16);
        let reader = arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(bytes), None)
            .expect("valid Arrow IPC stream");
        assert_eq!(reader.schema().fields().len(), schema.fields().len());
        let total_rows: usize = reader.map(|r| r.unwrap().num_rows()).sum();
        assert_eq!(total_rows, 4);
    }

    #[test]
    fn list_datasets_discovers_and_deduplicates_parquet_and_csv() {
        let catalog = workspace_catalog();
        let list = catalog.list_datasets().unwrap();
        assert!(list.iter().any(|d| d.alias == "equities" && d.dataset == "equity-000.csv"));
        assert!(list.iter().any(|d| d.alias == "accounts" && d.dataset == "account-000.csv"));
        assert!(list.iter().any(|d| d.alias == "venues" && d.dataset == "venues-000.csv"));
        let trades: Vec<_> = list.iter().filter(|d| d.alias == "trades").collect();
        assert_eq!(trades.len(), 1, "trades-10m.parquet and trades-10m.csv should deduplicate");
    }
}
