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
use query_core::{DatasetSource, GroupRow, Predicate, PredicateOp, QuerySpec, cap_top_groups};
use rayon::prelude::*;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet, HashMap},
    fs::File,
    io::{BufReader, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicU64, Ordering as AtomicOrdering},
    },
    time::{Duration, Instant},
};

const CSV_READ_BATCH_SIZE: usize = 65_536;
const MAX_BUCKET_CARDINALITY: usize = 4_096;
const QUERY_CACHE_MAX_ENTRIES: usize = 32;
const QUERY_CACHE_TTL_SECS: u64 = 60;
const MAX_EXPORT_ROWS: usize = 500_000;

// ---------------------------------------------------------------------------
// Zero-Cost Domain Newtypes: RowLoc & OrderKey
// ---------------------------------------------------------------------------

/// Compact packed `(batch_idx << 32) | row_idx` pointer into a cached `Vec<RecordBatch>`.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Debug)]
struct RowLoc(u64);

impl RowLoc {
    #[inline(always)]
    const fn pack(batch_idx: usize, row_idx: usize) -> Self {
        Self(((batch_idx as u64) << 32) | (row_idx as u64))
    }

    #[inline(always)]
    const fn batch_idx(self) -> usize {
        (self.0 >> 32) as usize
    }

    #[inline(always)]
    const fn row_idx_u32(self) -> u32 {
        (self.0 & 0xFFFF_FFFF) as u32
    }

    #[inline(always)]
    const fn unpack(self) -> (usize, usize) {
        (self.batch_idx(), (self.0 & 0xFFFF_FFFF) as usize)
    }
}

/// Order-preserving unsigned 64-bit sort key for fixed-width Arrow scalar types.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Debug)]
struct OrderKey(u64);

impl OrderKey {
    const MAX: Self = Self(u64::MAX);

    #[inline(always)]
    const fn from_signed(v: i64) -> Self {
        Self((v as u64) ^ (1u64 << 63))
    }

    #[inline(always)]
    const fn from_unsigned(v: u64) -> Self {
        Self(v)
    }

    #[inline(always)]
    fn from_f64(v: f64) -> Self {
        // Normalize -0.0 to +0.0 and flip IEEE-754 bits so unsigned ordering matches float ordering.
        let bits = if v == 0.0 { 0u64 } else { v.to_bits() };
        let mask = if (bits >> 63) != 0 { !0u64 } else { 1u64 << 63 };
        Self(bits ^ mask)
    }

    #[inline(always)]
    const fn invert(self) -> Self {
        Self(!self.0)
    }
}

// ---------------------------------------------------------------------------
// Catalog & Cached Table Structures
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct CachedQueryEntry {
    paged: Arc<PagedQuery>,
    inserted_at: Instant,
}

#[derive(Clone)]
struct CachedTable {
    schema: Arc<Schema>,
    batches: Arc<Vec<RecordBatch>>,
    /// Starting global row index for each batch (`len == batches.len() + 1`; last == `total_rows`).
    batch_offsets: Arc<Vec<usize>>,
    total_rows: usize,
    /// Columns verified as monotonically non-decreasing (non-null) across the entire table.
    sorted_asc_cols: Arc<Vec<bool>>,
}

/// Schema-agnostic CSV / Parquet -> Apache Arrow table catalog.
/// Lazily infers Arrow schemas from any `.csv` / `.parquet` in `data_dir`, caches chunked
/// 65,536-row `RecordBatch`es (deduplicating concurrent cold loads per file), and provides:
/// - `open_stream`: lazy streaming Arrow IPC chunks (`mode=stream`)
/// - `open_paged`: Rayon-parallel key-packed Top-K / sorted random-access paging (`mode=paged`)
#[derive(Debug, Clone, serde::Serialize)]
pub struct DiscoveredDataset {
    pub dataset: String,
    pub alias: String,
    pub format: String,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct UploadedDataset {
    pub uploaded: bool,
    pub dataset: String,
    pub alias: String,
    pub format: String,
    pub size_bytes: u64,
    pub row_count: usize,
    pub columns: Vec<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum UploadError {
    #[error("upload payload is empty")]
    EmptyPayload,
    #[error("invalid dataset filename: {0}")]
    InvalidName(String),
    #[error("invalid CSV payload: {0}")]
    CorruptCsv(String),
    #[error("invalid Parquet payload: {0}")]
    CorruptParquet(String),
    #[error("I/O error writing dataset: {0}")]
    Io(#[from] std::io::Error),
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

#[derive(Debug, Clone)]
enum CompiledPredicate {
    IsNull(usize),
    IsNotNull(usize),
    StrEq {
        col: usize,
        needle_lower: String,
        raw: String,
    },
    StrNe {
        col: usize,
        needle_lower: String,
        raw: String,
    },
    StrIn {
        col: usize,
        values_lower: Vec<String>,
    },
    IntCmp {
        col: usize,
        op: CmpOp,
        target: i64,
    },
    FloatCmp {
        col: usize,
        op: CmpOp,
        target: f64,
    },
    BoolEq {
        col: usize,
        expected: bool,
    },
    DateCmp {
        col: usize,
        op: CmpOp,
        target: i32,
    },
    Generic {
        col: usize,
        op: PredicateOp,
        val: String,
    },
}

impl CompiledPredicate {
    const fn col_idx(&self) -> usize {
        match self {
            Self::IsNull(c)
            | Self::IsNotNull(c)
            | Self::StrEq { col: c, .. }
            | Self::StrNe { col: c, .. }
            | Self::StrIn { col: c, .. }
            | Self::IntCmp { col: c, .. }
            | Self::FloatCmp { col: c, .. }
            | Self::BoolEq { col: c, .. }
            | Self::DateCmp { col: c, .. }
            | Self::Generic { col: c, .. } => *c,
        }
    }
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

impl CmpOp {
    #[inline(always)]
    fn eval_ord(self, ord: Ordering) -> bool {
        match self {
            Self::Eq => ord == Ordering::Equal,
            Self::Ne => ord != Ordering::Equal,
            Self::Lt => ord == Ordering::Less,
            Self::Lte => ord != Ordering::Greater,
            Self::Gt => ord == Ordering::Greater,
            Self::Gte => ord != Ordering::Less,
        }
    }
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
        match self {
            Self::Int8(a) if !a.is_null(row) => CellValue::Int(a.value(row) as i64),
            Self::Int16(a) if !a.is_null(row) => CellValue::Int(a.value(row) as i64),
            Self::Int32(a) if !a.is_null(row) => CellValue::Int(a.value(row) as i64),
            Self::Int64(a) if !a.is_null(row) => CellValue::Int(a.value(row)),
            Self::UInt8(a) if !a.is_null(row) => CellValue::Int(a.value(row) as i64),
            Self::UInt16(a) if !a.is_null(row) => CellValue::Int(a.value(row) as i64),
            Self::UInt32(a) if !a.is_null(row) => CellValue::Int(a.value(row) as i64),
            Self::UInt64(a) if !a.is_null(row) => CellValue::Int(a.value(row) as i64),
            Self::Float32(a) if !a.is_null(row) => CellValue::Float(a.value(row) as f64),
            Self::Float64(a) if !a.is_null(row) => CellValue::Float(a.value(row)),
            Self::Bool(a) if !a.is_null(row) => CellValue::Bool(a.value(row)),
            Self::Date32(a) if !a.is_null(row) => CellValue::Date32(a.value(row)),
            Self::Utf8(a) if !a.is_null(row) => CellValue::Str(a.value(row)),
            Self::LargeUtf8(a) if !a.is_null(row) => CellValue::Str(a.value(row)),
            _ => CellValue::Null,
        }
    }

    /// Maps fixed-width scalar values to an order-preserving [`OrderKey`] (`None` if null).
    #[inline(always)]
    fn scalar_sort_key(&self, row: usize) -> Option<OrderKey> {
        match self {
            Self::Int8(a) if !a.is_null(row) => Some(OrderKey::from_signed(a.value(row) as i64)),
            Self::Int16(a) if !a.is_null(row) => Some(OrderKey::from_signed(a.value(row) as i64)),
            Self::Int32(a) if !a.is_null(row) => Some(OrderKey::from_signed(a.value(row) as i64)),
            Self::Int64(a) if !a.is_null(row) => Some(OrderKey::from_signed(a.value(row))),
            Self::UInt8(a) if !a.is_null(row) => Some(OrderKey::from_unsigned(a.value(row) as u64)),
            Self::UInt16(a) if !a.is_null(row) => {
                Some(OrderKey::from_unsigned(a.value(row) as u64))
            }
            Self::UInt32(a) if !a.is_null(row) => {
                Some(OrderKey::from_unsigned(a.value(row) as u64))
            }
            Self::UInt64(a) if !a.is_null(row) => Some(OrderKey::from_unsigned(a.value(row))),
            Self::Float32(a) if !a.is_null(row) => Some(OrderKey::from_f64(a.value(row) as f64)),
            Self::Float64(a) if !a.is_null(row) => Some(OrderKey::from_f64(a.value(row))),
            Self::Bool(a) if !a.is_null(row) => Some(OrderKey::from_unsigned(a.value(row) as u64)),
            Self::Date32(a) if !a.is_null(row) => Some(OrderKey::from_signed(a.value(row) as i64)),
            _ => None,
        }
    }

    #[inline(always)]
    fn str_val(&self, row: usize) -> Option<&'a str> {
        match self {
            Self::Utf8(a) if !a.is_null(row) => Some(a.value(row)),
            Self::LargeUtf8(a) if !a.is_null(row) => Some(a.value(row)),
            _ => None,
        }
    }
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

/// Maps a global row index into `(batch_idx, row_offset)` via binary search over `batch_offsets`.
#[inline(always)]
fn locate_global_row(batch_offsets: &[usize], global_idx: usize) -> (usize, usize) {
    let b_idx = match batch_offsets.binary_search(&global_idx) {
        Ok(i) => i,
        Err(i) => i.saturating_sub(1),
    };
    (b_idx, global_idx - batch_offsets[b_idx])
}

/// Pure `try_fold` collector computing `(non_empty_batches, cumulative_offsets, total_rows)`.
fn collect_batches_with_offsets<E>(
    iter: impl IntoIterator<Item = std::result::Result<RecordBatch, E>>,
) -> std::result::Result<(Vec<RecordBatch>, Vec<usize>, usize), E> {
    let (batches, mut offsets, total) = iter.into_iter().try_fold(
        (Vec::new(), Vec::new(), 0usize),
        |(mut bs, mut offs, mut tot), res| {
            let b = res?;
            if b.num_rows() > 0 {
                offs.push(tot);
                tot += b.num_rows();
                bs.push(b);
            }
            Ok((bs, offs, tot))
        },
    )?;
    offsets.push(total);
    Ok((batches, offsets, total))
}

/// Lazily slices an iterator of `RecordBatch`es so total yielded rows never exceed `max_rows`.
fn capped_batches(
    batches: &[RecordBatch],
    max_rows: usize,
) -> impl Iterator<Item = RecordBatch> + '_ {
    batches.iter().scan(max_rows, |remaining, batch| {
        if *remaining == 0 {
            return None;
        }
        let take = (*remaining).min(batch.num_rows());
        *remaining -= take;
        if take == 0 {
            Some(None)
        } else if take < batch.num_rows() {
            Some(Some(batch.slice(0, take)))
        } else {
            Some(Some(batch.clone()))
        }
    })
    .flatten()
}

// ---------------------------------------------------------------------------
// Random-Access PagedQuery & Lazy QueryStream
// ---------------------------------------------------------------------------

/// Random-access viewport query result held per active paged WebSocket connection.
/// Computes filtering/sorting once (using Rayon-parallel key-packed Top-K or O(1) sorted fast
/// paths), then serves any `[start, end)` page in sub-millisecond time.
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
    /// Compact packed [`RowLoc`] indices (8 bytes/row).
    Indexed {
        batches: Arc<Vec<RecordBatch>>,
        locs: Vec<RowLoc>,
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
                    let (mut b_idx, offset_in_first) = locate_global_row(batch_offsets, start);
                    let first_avail = batches[b_idx].num_rows() - offset_in_first;
                    if len <= first_avail {
                        // Single-batch O(1) zero-copy slice!
                        return Ok(Some(batches[b_idx].slice(offset_in_first, len)));
                    }
                    let mut pairs = Vec::with_capacity(len);
                    let mut rem = len;
                    let mut row_off = offset_in_first;
                    while rem > 0 && b_idx < batches.len() {
                        let avail = batches[b_idx].num_rows() - row_off;
                        let take_n = rem.min(avail);
                        pairs.extend((row_off..(row_off + take_n)).map(|r| (b_idx, r)));
                        rem -= take_n;
                        b_idx += 1;
                        row_off = 0;
                    }
                    let refs: Vec<&RecordBatch> = batches.iter().collect();
                    Ok(Some(interleave_record_batch(&refs, &pairs)?))
                } else {
                    let pairs: Vec<(usize, usize)> = (start..clamped_end)
                        .map(|pos| locate_global_row(batch_offsets, source_total_rows - 1 - pos))
                        .collect();
                    Ok(Some(gather_pairs(batches, &pairs)?))
                }
            }

            PagedSource::Indexed { batches, locs } => {
                let slice = &locs[start..clamped_end];
                Ok(Some(gather_packed(batches, slice)?))
            }
        }
    }

    /// Wraps an already-filtered/sorted sequence of Arrow `RecordBatch`es as a `PagedQuery`.
    pub fn from_batches(schema: Arc<Schema>, batches: Vec<RecordBatch>) -> Self {
        let Ok((non_empty, batch_offsets, total_rows)) =
            collect_batches_with_offsets::<std::convert::Infallible>(batches.into_iter().map(Ok));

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
    let Some(&(first_b, _)) = pairs.first() else {
        bail!("gather_pairs called with empty pairs slice");
    };
    if pairs.iter().all(|&(b, _)| b == first_b) {
        let row_ids = UInt32Array::from_iter_values(pairs.iter().map(|&(_, r)| r as u32));
        Ok(take_record_batch(&batches[first_b], &row_ids)?)
    } else {
        let refs: Vec<&RecordBatch> = batches.iter().collect();
        Ok(interleave_record_batch(&refs, pairs)?)
    }
}

fn gather_packed(batches: &[RecordBatch], locs: &[RowLoc]) -> Result<RecordBatch> {
    let Some(&first) = locs.first() else {
        bail!("gather_packed called with empty locs slice");
    };
    let first_b = first.batch_idx();
    if locs.iter().all(|loc| loc.batch_idx() == first_b) {
        let row_ids = UInt32Array::from_iter_values(locs.iter().map(|loc| loc.row_idx_u32()));
        Ok(take_record_batch(&batches[first_b], &row_ids)?)
    } else {
        let pairs: Vec<(usize, usize)> = locs.iter().map(|loc| loc.unpack()).collect();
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
        if self.limit.is_some_and(|lim| self.emitted >= lim) {
            return Ok(None);
        }

        let max_rows = self
            .limit
            .map_or(self.chunk_size, |lim| self.chunk_size.min(lim - self.emitted));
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
                let matched = filter_batch_indices(&batches[cur_idx], predicates, grid_filters);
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

// ---------------------------------------------------------------------------
// DataCatalog Implementation
// ---------------------------------------------------------------------------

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
        let dir = std::fs::read_dir(&self.data_dir)
            .with_context(|| format!("failed to read data_dir {}", self.data_dir.display()))?;

        let by_stem = dir
            .flatten()
            .filter_map(|entry| {
                let meta = entry.metadata().ok()?;
                if !meta.is_file() {
                    return None;
                }
                let fname = entry.file_name().to_str()?.to_owned();
                DatasetSource::parse(&fname).ok()?;
                Some((fname, meta.len()))
            })
            .fold(
                BTreeMap::<String, (Option<u64>, Option<u64>)>::new(),
                |mut acc, (fname, size)| {
                    if let Some(stem) = fname.strip_suffix(".parquet") {
                        acc.entry(stem.to_owned()).or_default().0 = Some(size);
                    } else if let Some(stem) = fname.strip_suffix(".csv") {
                        acc.entry(stem.to_owned()).or_default().1 = Some(size);
                    }
                    acc
                },
            );

        let discovered = by_stem
            .into_iter()
            .filter_map(|(stem, (pq_sz, csv_sz))| {
                let (dataset, format, size_bytes) = match (pq_sz, csv_sz) {
                    (Some(sz), Some(_)) => (format!("{stem}.csv"), "parquet", sz),
                    (Some(sz), None) => (format!("{stem}.parquet"), "parquet", sz),
                    (None, Some(sz)) => (format!("{stem}.csv"), "csv", sz),
                    (None, None) => return None,
                };
                let alias = canonical_alias(&dataset, &stem);
                Some(DiscoveredDataset {
                    dataset,
                    alias,
                    format: format.to_owned(),
                    size_bytes,
                })
            })
            .collect();
        Ok(discovered)
    }

    /// Returns `(sql_alias, dataset_source)` pairs for every safe `.parquet` / `.csv` file in
    /// `data_dir` so DataFusion SQL Workbench & Arrow Flight dynamically discover dropped files.
    pub fn sql_logical_tables(&self) -> Vec<(String, String)> {
        match self.list_datasets() {
            Ok(list) if !list.is_empty() => {
                list.into_iter().map(|d| (d.alias, d.dataset)).collect()
            }
            _ => crate::authz::SQL_LOGICAL_TABLES
                .iter()
                .map(|&(a, s)| (a.to_owned(), s.to_owned()))
                .collect(),
        }
    }

    pub fn cached_dataset_count(&self) -> usize {
        self.cache.read().map(|g| g.len()).unwrap_or(0)
    }

    /// Evicts any cached table & paged query results for `dataset_name` (and its stem companion).
    pub fn invalidate(&self, dataset_name: &str) {
        let stem = dataset_name
            .strip_suffix(".parquet")
            .or_else(|| dataset_name.strip_suffix(".csv"))
            .unwrap_or(dataset_name);
        let csv_name = format!("{stem}.csv");
        let pq_name = format!("{stem}.parquet");
        if let Ok(mut guard) = self.cache.write() {
            guard.remove(dataset_name);
            guard.remove(&csv_name);
            guard.remove(&pq_name);
        }
        if let Ok(mut guard) = self.query_cache.write() {
            guard.retain(|(ds, _), _| ds != dataset_name && ds != &csv_name && ds != &pq_name);
        }
    }

    /// Validates a `.csv` or `.parquet` upload payload in memory, atomically persists it into
    /// `data_dir`, and invalidates any stale catalog cache entries so it is immediately queryable.
    pub fn save_uploaded_dataset(
        &self,
        raw_name: &str,
        bytes: axum::body::Bytes,
    ) -> std::result::Result<UploadedDataset, UploadError> {
        if bytes.is_empty() {
            return Err(UploadError::EmptyPayload);
        }
        let source = DatasetSource::parse(raw_name)
            .map_err(|e| UploadError::InvalidName(e.to_string()))?;

        let (schema, row_count) = match source.format() {
            query_core::DatasetFormat::Parquet => {
                if bytes.len() < 8
                    || &bytes[..4] != b"PAR1"
                    || &bytes[bytes.len() - 4..] != b"PAR1"
                {
                    return Err(UploadError::CorruptParquet(
                        "missing PAR1 magic header/footer".into(),
                    ));
                }
                let builder =
                    ParquetRecordBatchReaderBuilder::try_new(bytes.clone()).map_err(|e| {
                        UploadError::CorruptParquet(format!("failed to read Parquet metadata: {e}"))
                    })?;
                let schema = builder.schema().clone();
                let rows = builder.metadata().file_metadata().num_rows().max(0) as usize;
                (schema, rows)
            }
            query_core::DatasetFormat::Csv => {
                std::str::from_utf8(&bytes)
                    .map_err(|e| UploadError::CorruptCsv(format!("non-UTF-8 CSV: {e}")))?;
                let mut cursor = std::io::Cursor::new(bytes.as_ref());
                let (raw_schema, _) = arrow_csv::reader::Format::default()
                    .with_header(true)
                    .infer_schema(&mut cursor, Some(1024))
                    .map_err(|e| UploadError::CorruptCsv(e.to_string()))?;
                if raw_schema.fields().is_empty() {
                    return Err(UploadError::CorruptCsv("CSV has no header columns".into()));
                }
                let fields: Vec<arrow_schema::Field> = raw_schema
                    .fields()
                    .iter()
                    .map(|f| {
                        if matches!(f.data_type(), DataType::Null) {
                            arrow_schema::Field::new(f.name(), DataType::Utf8, true)
                        } else {
                            (**f).clone()
                        }
                    })
                    .collect();
                let schema = Arc::new(Schema::new(fields));
                let reader = arrow_csv::ReaderBuilder::new(schema.clone())
                    .with_header(true)
                    .build(std::io::Cursor::new(bytes.as_ref()))
                    .map_err(|e| UploadError::CorruptCsv(e.to_string()))?;
                let mut rows = 0usize;
                for batch in reader {
                    let b = batch.map_err(|e| UploadError::CorruptCsv(e.to_string()))?;
                    rows += b.num_rows();
                }
                (schema, rows)
            }
        };

        let file_name = source.as_str().to_owned();
        let target_path = self.data_dir.join(&file_name);
        let tmp_name = format!(
            ".upload-{}-{}.tmp",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_nanos())
                .unwrap_or(0)
        );
        let tmp_path = self.data_dir.join(tmp_name);
        std::fs::write(&tmp_path, bytes.as_ref())?;
        if let Err(err) = std::fs::rename(&tmp_path, &target_path) {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(UploadError::Io(err));
        }

        self.invalidate(&file_name);

        let stem = source.stem();
        let alias = canonical_alias(&file_name, stem);
        let format = match source.format() {
            query_core::DatasetFormat::Parquet => "parquet",
            query_core::DatasetFormat::Csv => "csv",
        };
        let columns = schema.fields().iter().map(|f| f.name().clone()).collect();
        Ok(UploadedDataset {
            uploaded: true,
            dataset: file_name,
            alias,
            format: format.to_owned(),
            size_bytes: bytes.len() as u64,
            row_count,
            columns,
        })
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
        DatasetSource::parse(source)?;
        if source.ends_with(".parquet") {
            return Ok(Some(self.data_dir.join(source)));
        }
        Ok(source
            .strip_suffix(".csv")
            .map(|stem| self.data_dir.join(format!("{stem}.parquet")))
            .filter(|p| p.is_file()))
    }

    /// Returns cached Arrow `(Schema, Vec<RecordBatch>)` for zero-copy DataFusion `MemTable` registration.
    pub fn cached_schema_and_batches(&self, source: &str) -> Result<(Arc<Schema>, Vec<RecordBatch>)> {
        let table = self.load_table(source)?;
        Ok((table.schema, (*table.batches).clone()))
    }

    /// Exports any Arrow `RecordBatch`es as CSV bytes (capped at `MAX_EXPORT_ROWS`).
    pub fn export_batches_to_csv(batches: &[RecordBatch]) -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        {
            let mut writer = arrow_csv::WriterBuilder::new()
                .with_header(true)
                .build(&mut buf);
            for batch in capped_batches(batches, MAX_EXPORT_ROWS) {
                writer.write(&batch)?;
            }
        }
        Ok(buf)
    }

    /// Exports any Arrow `RecordBatch`es as Zstd-compressed Apache Parquet bytes.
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
            for batch in capped_batches(batches, MAX_EXPORT_ROWS) {
                writer.write(&batch)?;
            }
            writer.close()?;
        }
        Ok(buf)
    }

    /// Exports any Arrow `RecordBatch`es as a zero-copy Apache Arrow IPC Stream.
    pub fn export_batches_to_arrow_ipc(
        schema: Arc<Schema>,
        batches: &[RecordBatch],
    ) -> Result<Vec<u8>> {
        let mut buf = Vec::new();
        {
            let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut buf, &schema)?;
            for batch in capped_batches(batches, MAX_EXPORT_ROWS) {
                writer.write(&batch)?;
            }
            writer.finish()?;
        }
        Ok(buf)
    }

    /// Exports the exact authorized filtered/sorted slice as Zstd-compressed Parquet bytes.
    #[cfg(test)]
    pub fn export_filtered_parquet(&self, source: &str, filter_json: &str) -> Result<Vec<u8>> {
        let paged = self.open_paged_cached(source, filter_json)?;
        let schema = paged.schema();
        let total = paged.total_rows().min(MAX_EXPORT_ROWS);
        let batches: Vec<RecordBatch> = (0..total)
            .step_by(65_536)
            .filter_map(|offset| paged.slice_page(offset, (offset + 65_536).min(total)).transpose())
            .collect::<Result<_>>()?;
        Self::export_batches_to_parquet(schema, &batches)
    }

    /// Converts Arrow `RecordBatch`es into typed JSON row objects (capped at `max_rows`)
    /// for stateless `POST /api/query?format=json|ndjson` responses.
    pub fn export_batches_to_json_rows(
        schema: &Schema,
        batches: &[RecordBatch],
        max_rows: usize,
    ) -> Vec<serde_json::Value> {
        let field_names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        capped_batches(batches, max_rows)
            .flat_map(|batch| {
                let cols: Vec<TypedCol<'_>> = (0..batch.num_columns())
                    .map(|c| TypedCol::from_array(batch.column(c).as_ref()))
                    .collect();
                (0..batch.num_rows())
                    .map(|r| {
                        let obj: serde_json::Map<String, serde_json::Value> = field_names
                            .iter()
                            .enumerate()
                            .map(|(c, &name)| (name.to_owned(), cell_to_json(cols[c].cell(r))))
                            .collect();
                        serde_json::Value::Object(obj)
                    })
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    /// Shared ticket-keyed `PagedQuery` cache (bounded 32 entries, 60s TTL).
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
        DatasetSource::parse(source)?;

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
                let (batches, batch_offsets, total_rows) =
                    collect_batches_with_offsets(builder.build()?)?;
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
                let (batches, batch_offsets, total_rows) =
                    collect_batches_with_offsets(csv_reader)?;
                (schema, batches, batch_offsets, total_rows)
            };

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

    /// Prepares a random-access `PagedQuery` using Rayon-parallel key-packed Top-K / bucket sort /
    /// O(1) pre-sorted fast paths.
    pub fn open_paged(&self, source: &str, filter_json: &str) -> Result<PagedQuery> {
        let table = self.load_table(source)?;
        let spec = QuerySpec::parse_json(filter_json)?;
        let limit = spec.limit.map(|l| l.get());
        let (compiled_preds, resolved_grid_filters) = compile_filters(&table.schema, &spec);

        let sort_cols: Vec<(usize, bool)> = spec
            .effective_sort()
            .iter()
            .filter_map(|s| {
                table
                    .schema
                    .index_of(&s.col)
                    .ok()
                    .map(|idx| (idx, s.dir.is_desc()))
            })
            .collect();

        let unfiltered = compiled_preds.is_empty() && resolved_grid_filters.is_empty();

        // Fast path 1: Unfiltered & unsorted OR single-column sort on a pre-sorted column.
        if unfiltered
            && (sort_cols.is_empty()
                || (sort_cols.len() == 1 && table.sorted_asc_cols[sort_cols[0].0]))
        {
            let reverse = sort_cols.first().is_some_and(|&(_, desc)| desc);
            let effective_rows = limit.map_or(table.total_rows, |l| l.min(table.total_rows));
            return Ok(PagedQuery {
                schema: table.schema,
                total_rows: effective_rows,
                source: PagedSource::ZeroCopyRange {
                    batches: table.batches,
                    batch_offsets: table.batch_offsets,
                    source_total_rows: table.total_rows,
                    reverse,
                },
            });
        }

        // Fast path 2: Filtered but unsorted (Rayon-parallel per-batch filter).
        if sort_cols.is_empty() {
            let locs = parallel_filter_locs(
                &table.batches,
                &compiled_preds,
                &resolved_grid_filters,
                limit,
            );
            let total_rows = locs.len();
            return Ok(PagedQuery {
                schema: table.schema,
                total_rows,
                source: PagedSource::Indexed {
                    batches: table.batches,
                    locs,
                },
            });
        }

        // Fast path 3: Single-column or multi-column parallel sort.
        let locs = match sort_cols.as_slice() {
            &[(col_idx, desc)] => {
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
            }
            _ => parallel_multi_col_sort(
                &table.batches,
                &sort_cols,
                &compiled_preds,
                &resolved_grid_filters,
                limit,
            ),
        };

        let total_rows = locs.len();
        Ok(PagedQuery {
            schema: table.schema,
            total_rows,
            source: PagedSource::Indexed {
                batches: table.batches,
                locs,
            },
        })
    }

    /// Opens a lazy streaming Arrow `QueryStream` for `mode=stream`.
    pub fn open_stream(&self, source: &str, filter_json: &str) -> Result<QueryStream> {
        let table = self.load_table(source)?;
        let spec = QuerySpec::parse_json(filter_json)?;

        let chunk_size = spec.resolved_batch_size().get();
        let limit = spec.limit.map(|l| l.get());
        let (compiled_preds, resolved_grid_filters) = compile_filters(&table.schema, &spec);

        if spec.effective_sort().is_empty() {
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

        let paged = self.open_paged(source, filter_json)?;
        Ok(QueryStream {
            schema: paged.schema(),
            chunk_size,
            limit,
            emitted: 0,
            mode: StreamMode::PagedBacked { paged, offset: 0 },
        })
    }

    #[cfg(test)]
    pub fn aggregate_by(
        &self,
        source: &str,
        filter_json: &str,
        group_by: &str,
        value_col: Option<&str>,
    ) -> Result<(Arc<Schema>, Option<RecordBatch>, usize)> {
        let state = self.open_aggregate_state(source, filter_json, group_by, value_col)?;
        let batch = state.to_record_batch()?;
        Ok((state.schema(), batch, state.total_rows()))
    }

    /// Returns the dataset's schema, a representative strided sample batch (up to 512 rows),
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
        let pairs: Vec<(usize, usize)> = (0..sample_n)
            .map(|i| {
                let global_idx = if sample_n == 1 {
                    0
                } else {
                    (i * (table.total_rows - 1)) / (sample_n - 1)
                };
                locate_global_row(&table.batch_offsets, global_idx)
            })
            .collect();
        let sample = gather_pairs(&table.batches, &pairs)?;
        Ok((table.schema, Some(sample), table.total_rows))
    }

    /// Filters a single incoming Arrow `RecordBatch` (e.g. a live CDC tick).
    pub fn filter_single_batch(
        &self,
        batch: &RecordBatch,
        filter_json: &str,
    ) -> Result<Option<RecordBatch>> {
        if batch.num_rows() == 0 {
            return Ok(None);
        }
        let spec = QuerySpec::parse_json(filter_json)?;
        let schema = batch.schema();
        let (compiled_preds, resolved_grid_filters) = compile_filters(&schema, &spec);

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
        Ok(Some(take_record_batch(batch, &UInt32Array::from(idxs))?))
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
        let val_idx = value_col
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .and_then(|name| table.schema.index_of(name).ok());

        let spec = QuerySpec::parse_json(filter_json)?;
        let limit = spec.limit.map(|l| l.get());
        let (compiled_preds, resolved_grid_filters) = compile_filters(&table.schema, &spec);

        let has_sort = !spec.effective_sort().is_empty();
        let unfiltered = compiled_preds.is_empty() && resolved_grid_filters.is_empty();

        let (counts_map, total_matched) = match limit {
            Some(_) if has_sort => {
                let paged = self.open_paged(source, filter_json)?;
                aggregate_paged(&paged, group_idx, val_idx)
            }
            Some(lim) => aggregate_sequential_limit(
                &table.batches,
                group_idx,
                val_idx,
                &compiled_preds,
                &resolved_grid_filters,
                lim,
            ),
            None => aggregate_parallel(
                &table.batches,
                group_idx,
                val_idx,
                unfiltered,
                &compiled_preds,
                &resolved_grid_filters,
            ),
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
        stream.chunk_size = query_core::BatchSize::clamped(batch_size).get();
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
            let key = group_key_for_row(&g_col, row);
            let val = numeric_val_for_row(v_col.as_ref(), row);
            let entry = self.counts.entry(key).or_insert((0, 0.0));
            entry.0 = (entry.0 + sign).max(0);
            entry.1 = (entry.1 + sign_f * val).max(0.0);
        }
        self.counts.retain(|_, (c, _)| *c > 0);
        self.total_rows = if sign >= 0 {
            self.total_rows.saturating_add(batch.num_rows())
        } else {
            self.total_rows.saturating_sub(batch.num_rows())
        };
    }

    pub fn to_record_batch(&self) -> Result<Option<RecordBatch>> {
        if self.counts.is_empty() {
            return Ok(None);
        }
        let entries = cap_top_groups(
            self.counts
                .iter()
                .map(|(group, &(count, total))| GroupRow {
                    group: group.clone(),
                    count,
                    total,
                })
                .collect(),
            20,
        );

        let groups = StringArray::from_iter_values(entries.iter().map(|e| e.group.as_str()));
        let counts = Int64Array::from_iter_values(entries.iter().map(|e| e.count));
        let totals = Float64Array::from_iter_values(entries.iter().map(|e| e.total));

        let batch = RecordBatch::try_new(
            self.agg_schema.clone(),
            vec![Arc::new(groups), Arc::new(counts), Arc::new(totals)],
        )?;
        Ok(Some(batch))
    }
}

// ---------------------------------------------------------------------------
// Rayon Parallel Filtering, Sorting & Aggregation Pipelines
// ---------------------------------------------------------------------------

fn shard_batch_size(num_batches: usize) -> usize {
    let workers = rayon::current_num_threads().min(num_batches).max(1);
    num_batches.div_ceil(workers)
}

/// Checks each scalar column across all batches in parallel to identify monotonically
/// non-decreasing (non-null) columns (e.g. `trade_id`, `instrument_id`).
fn detect_sorted_asc_columns(schema: &Schema, batches: &[RecordBatch]) -> Vec<bool> {
    if batches.is_empty() {
        return vec![false; schema.fields().len()];
    }
    schema
        .fields()
        .par_iter()
        .enumerate()
        .map(|(col_idx, field)| {
            if !is_scalar_sortable(field.data_type()) {
                return false;
            }
            let mut prev: Option<OrderKey> = None;
            for batch in batches {
                let col = TypedCol::from_array(batch.column(col_idx).as_ref());
                for row in 0..batch.num_rows() {
                    let Some(k) = col.scalar_sort_key(row) else {
                        return false;
                    };
                    if prev.is_some_and(|p| k < p) {
                        return false;
                    }
                    prev = Some(k);
                }
            }
            true
        })
        .collect()
}

fn parallel_filter_locs(
    batches: &[RecordBatch],
    predicates: &[CompiledPredicate],
    grid_filters: &[(usize, serde_json::Value)],
    limit: Option<usize>,
) -> Vec<RowLoc> {
    if batches.len() <= 1 {
        let mut out = Vec::new();
        for (b_idx, batch) in batches.iter().enumerate() {
            for r in filtered_row_indices(batch, predicates, grid_filters) {
                out.push(RowLoc::pack(b_idx, r));
                if limit.is_some_and(|lim| out.len() >= lim) {
                    return out;
                }
            }
        }
        return out;
    }

    let parts: Vec<Vec<RowLoc>> = if limit.is_none() {
        // Per-batch Rayon work stealing (~65k rows/batch) balances data skew,
        // container CFS CPU throttling, NUMA/CCX variance, and heterogeneous cores
        // across Linux x86_64 (AMD/Intel), Linux ARM64, and macOS.
        batches
            .par_iter()
            .enumerate()
            .map(|(b_idx, batch)| {
                let mut it = filtered_row_indices(batch, predicates, grid_filters)
                    .map(|r| RowLoc::pack(b_idx, r));
                let Some(first) = it.next() else {
                    return Vec::new();
                };
                let mut local = Vec::with_capacity(256);
                local.push(first);
                local.extend(it);
                local
            })
            .collect()
    } else {
        let chunk_batches = shard_batch_size(batches.len());
        batches
            .par_chunks(chunk_batches)
            .enumerate()
            .map(|(w_idx, slice)| {
                let start_b = w_idx * chunk_batches;
                let mut local = Vec::with_capacity(4_096);
                for (rel_b, batch) in slice.iter().enumerate() {
                    let b_idx = start_b + rel_b;
                    local.extend(
                        filtered_row_indices(batch, predicates, grid_filters)
                            .map(|r| RowLoc::pack(b_idx, r)),
                    );
                    if let Some(lim) = limit
                        && local.len() >= lim
                    {
                        local.truncate(lim);
                        break;
                    }
                }
                local
            })
            .collect()
    };

    concat_capped(parts, limit)
}

#[derive(Copy, Clone, Eq, PartialEq)]
struct KeyLoc {
    key: OrderKey,
    /// `0` for non-null, `1` for null (ensures nulls always sort last regardless of ASC/DESC).
    null_rank: u8,
    loc: RowLoc,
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

/// Rayon-parallel key-packed Top-K selection (`select_nth_unstable`) + parallel pairwise merge.
fn parallel_scalar_sort(
    batches: &[RecordBatch],
    col_idx: usize,
    desc: bool,
    predicates: &[CompiledPredicate],
    grid_filters: &[(usize, serde_json::Value)],
    limit: Option<usize>,
) -> Vec<RowLoc> {
    let unfiltered = predicates.is_empty() && grid_filters.is_empty();
    let chunk_batches = shard_batch_size(batches.len());

    let mut shards: Vec<Vec<KeyLoc>> = batches
        .par_chunks(chunk_batches)
        .enumerate()
        .map(|(w_idx, slice)| {
            let start_b = w_idx * chunk_batches;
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
                    local.extend((0..batch.num_rows()).map(|r| make_key_loc(&col, b_idx, r, desc)));
                } else {
                    local.extend(
                        filtered_row_indices(batch, predicates, grid_filters)
                            .map(|r| make_key_loc(&col, b_idx, r, desc)),
                    );
                }
            }

            if let Some(k) = limit {
                if local.len() > k {
                    local.select_nth_unstable(k);
                    local.truncate(k);
                }
            } else {
                local.sort_unstable();
            }
            local
        })
        .collect();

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
            key: if desc { k.invert() } else { k },
            null_rank: 0,
            loc: RowLoc::pack(b_idx, r),
        },
        None => KeyLoc {
            key: OrderKey::MAX,
            null_rank: 1,
            loc: RowLoc::pack(b_idx, r),
        },
    }
}

/// Pairwise Rayon-parallel merge of pre-sorted shards into a single sorted `Vec<RowLoc>`.
fn kway_merge_key_locs(mut shards: Vec<Vec<KeyLoc>>) -> Vec<RowLoc> {
    while shards.len() > 1 {
        let mut it = shards.into_iter();
        let pairs: Vec<(Vec<KeyLoc>, Option<Vec<KeyLoc>>)> =
            std::iter::from_fn(|| it.next().map(|a| (a, it.next()))).collect();
        shards = pairs
            .into_par_iter()
            .map(|(a, b_opt)| match b_opt {
                None => a,
                Some(b) => merge_two_sorted(a, b),
            })
            .collect();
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

/// Rayon-parallel low-cardinality dictionary counting sort for `Utf8` columns.
/// Falls back to comparison sort if distinct values exceed `MAX_BUCKET_CARDINALITY`.
fn parallel_string_sort(
    batches: &[RecordBatch],
    col_idx: usize,
    desc: bool,
    predicates: &[CompiledPredicate],
    grid_filters: &[(usize, serde_json::Value)],
    limit: Option<usize>,
) -> Vec<RowLoc> {
    let unfiltered = predicates.is_empty() && grid_filters.is_empty();
    let chunk_batches = shard_batch_size(batches.len());

    type BucketShard = (HashMap<String, Vec<RowLoc>>, Vec<RowLoc>);
    let raw_shards: Vec<Option<BucketShard>> = batches
        .par_chunks(chunk_batches)
        .enumerate()
        .map(|(w_idx, slice)| {
            let start_b = w_idx * chunk_batches;
            let mut buckets: HashMap<String, Vec<RowLoc>> = HashMap::new();
            let mut nulls: Vec<RowLoc> = Vec::new();
            for (rel_b, batch) in slice.iter().enumerate() {
                let b_idx = start_b + rel_b;
                let col = TypedCol::from_array(batch.column(col_idx).as_ref());
                let mut push_str = |r: usize, sv: &str| -> bool {
                    let loc = RowLoc::pack(b_idx, r);
                    if let Some(vec) = buckets.get_mut(sv) {
                        vec.push(loc);
                    } else {
                        if buckets.len() >= MAX_BUCKET_CARDINALITY {
                            return false;
                        }
                        buckets.insert(sv.to_owned(), vec![loc]);
                    }
                    true
                };
                if unfiltered {
                    match col {
                        TypedCol::Utf8(arr) if arr.nulls().is_none() => {
                            for r in 0..arr.len() {
                                if !push_str(r, arr.value(r)) {
                                    return None;
                                }
                            }
                        }
                        _ => {
                            for r in 0..batch.num_rows() {
                                match col.str_val(r) {
                                    Some(sv) => {
                                        if !push_str(r, sv) {
                                            return None;
                                        }
                                    }
                                    None => nulls.push(RowLoc::pack(b_idx, r)),
                                }
                            }
                        }
                    }
                } else {
                    for r in filtered_row_indices(batch, predicates, grid_filters) {
                        match col.str_val(r) {
                            Some(sv) => {
                                if !push_str(r, sv) {
                                    return None;
                                }
                            }
                            None => nulls.push(RowLoc::pack(b_idx, r)),
                        }
                    }
                }
            }
            Some((buckets, nulls))
        })
        .collect();

    let Some(shards) = raw_shards.into_iter().collect::<Option<Vec<_>>>() else {
        return parallel_multi_col_sort(batches, &[(col_idx, desc)], predicates, grid_filters, limit);
    };

    let mut keys: Vec<String> = shards
        .iter()
        .flat_map(|(map, _)| map.keys().cloned())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if desc {
        keys.reverse();
    }

    let total_rows: usize = shards
        .iter()
        .map(|(m, n)| m.values().map(Vec::len).sum::<usize>() + n.len())
        .sum();
    let cap = limit.map_or(total_rows, |l| l.min(total_rows));
    let mut out = Vec::with_capacity(cap);

    'keys: for key in &keys {
        for (map, _) in &shards {
            if let Some(locs) = map.get(key)
                && extend_capped(&mut out, locs, limit)
            {
                break 'keys;
            }
        }
    }
    for (_, nulls) in &shards {
        if extend_capped(&mut out, nulls, limit) {
            break;
        }
    }
    out
}

/// Multi-column / high-cardinality fallback sort (Rayon filter + hoisted column compare + Top-K).
fn parallel_multi_col_sort(
    batches: &[RecordBatch],
    sort_cols: &[(usize, bool)],
    predicates: &[CompiledPredicate],
    grid_filters: &[(usize, serde_json::Value)],
    limit: Option<usize>,
) -> Vec<RowLoc> {
    let unfiltered = predicates.is_empty() && grid_filters.is_empty();
    let mut locs: Vec<RowLoc> = if unfiltered {
        batches
            .iter()
            .enumerate()
            .flat_map(|(b_idx, batch)| (0..batch.num_rows()).map(move |r| RowLoc::pack(b_idx, r)))
            .collect()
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

    let cmp = |&a: &RowLoc, &b: &RowLoc| {
        let (ba, ra) = a.unpack();
        let (bb, rb) = b.unpack();
        for (per_batch, desc) in &hoisted {
            let ord = compare_cells(&per_batch[ba].cell(ra), &per_batch[bb].cell(rb));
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

fn concat_capped(parts: Vec<Vec<RowLoc>>, limit: Option<usize>) -> Vec<RowLoc> {
    let total_len: usize = parts.iter().map(Vec::len).sum();
    let cap = limit.map_or(total_len, |l| l.min(total_len));
    let mut out = Vec::with_capacity(cap);
    for part in parts {
        if extend_capped(&mut out, &part, limit) {
            break;
        }
    }
    out
}

/// Appends `src` to `out` up to `limit`; returns `true` when `limit` has been reached.
#[inline]
fn extend_capped(out: &mut Vec<RowLoc>, src: &[RowLoc], limit: Option<usize>) -> bool {
    match limit {
        Some(lim) => {
            let rem = lim.saturating_sub(out.len());
            if rem == 0 {
                return true;
            }
            out.extend_from_slice(&src[..src.len().min(rem)]);
            out.len() >= lim
        }
        None => {
            out.extend_from_slice(src);
            false
        }
    }
}

#[inline(always)]
fn numeric_val_for_row(vcol: Option<&TypedCol<'_>>, row: usize) -> f64 {
    vcol.map_or(1.0, |vc| match vc.cell(row) {
        CellValue::Int(v) => v as f64,
        CellValue::Float(v) => v,
        _ => 0.0,
    })
}

#[inline(always)]
fn group_key_for_row(gcol: &TypedCol<'_>, row: usize) -> String {
    if let Some(s) = gcol.str_val(row) {
        s.to_owned()
    } else {
        match gcol.cell(row) {
            CellValue::Null => "(null)".to_owned(),
            other => cell_to_display_string(&other),
        }
    }
}

#[inline(always)]
fn add_row_to_agg(
    map: &mut HashMap<String, (i64, f64)>,
    gcol: &TypedCol<'_>,
    vcol: Option<&TypedCol<'_>>,
    row: usize,
) {
    let val = numeric_val_for_row(vcol, row);
    if let Some(s) = gcol.str_val(row) {
        if let Some(entry) = map.get_mut(s) {
            entry.0 += 1;
            entry.1 += val;
            return;
        }
        map.insert(s.to_owned(), (1, val));
        return;
    }
    let key = group_key_for_row(gcol, row);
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
    if batches.is_empty() {
        return (HashMap::new(), 0);
    }
    let chunk_batches = shard_batch_size(batches.len());
    batches
        .par_chunks(chunk_batches)
        .map(|slice| {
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
                    for r in filtered_row_indices(batch, predicates, grid_filters) {
                        count += 1;
                        add_row_to_agg(&mut local, &gcol, vcol.as_ref(), r);
                    }
                }
            }
            (local, count)
        })
        .reduce(
            || (HashMap::new(), 0usize),
            |(mut left, l_cnt), (right, r_cnt)| {
                for (k, (cnt, sum)) in right {
                    let entry = left.entry(k).or_insert((0, 0.0));
                    entry.0 += cnt;
                    entry.1 += sum;
                }
                (left, l_cnt + r_cnt)
            },
        )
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
            for r in filtered_row_indices(batch, predicates, grid_filters).take(limit - total) {
                add_row_to_agg(&mut map, &gcol, vcol.as_ref(), r);
                total += 1;
            }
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
                for batch in capped_batches(batches, total) {
                    let gcol = TypedCol::from_array(batch.column(group_idx).as_ref());
                    let vcol = val_idx.map(|vi| TypedCol::from_array(batch.column(vi).as_ref()));
                    for r in 0..batch.num_rows() {
                        add_row_to_agg(&mut map, &gcol, vcol.as_ref(), r);
                    }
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
                    let (b_idx, r_idx) =
                        locate_global_row(batch_offsets, source_total_rows - 1 - pos);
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
                let (b_idx, r_idx) = loc.unpack();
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

// ---------------------------------------------------------------------------
// Predicate Compilation & Evaluation
// ---------------------------------------------------------------------------

fn canonical_alias(dataset: &str, stem: &str) -> String {
    match dataset {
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
    }
}

fn cell_to_json(cell: CellValue<'_>) -> serde_json::Value {
    match cell {
        CellValue::Null => serde_json::Value::Null,
        CellValue::Int(n) => serde_json::json!(n),
        CellValue::Float(f) if f.is_finite() => serde_json::json!(f),
        CellValue::Float(_) => serde_json::Value::Null,
        CellValue::Bool(b) => serde_json::Value::Bool(b),
        CellValue::Date32(d) => serde_json::Value::String(date32_to_iso(d)),
        CellValue::Str(s) => serde_json::Value::String(s.to_owned()),
    }
}

fn compile_filters(
    schema: &Schema,
    spec: &QuerySpec,
) -> (Vec<CompiledPredicate>, Vec<(usize, serde_json::Value)>) {
    let preds = spec
        .predicates
        .iter()
        .filter_map(|p| compile_predicate(schema, p))
        .collect();
    let grid_filters = spec
        .grid_query
        .as_ref()
        .into_iter()
        .flat_map(|gq| gq.filter.iter())
        .filter_map(|(col, val)| schema.index_of(col).ok().map(|idx| (idx, val.clone())))
        .collect();
    (preds, grid_filters)
}

fn parse_cmp_op(op: PredicateOp) -> Option<CmpOp> {
    match op {
        PredicateOp::Eq => Some(CmpOp::Eq),
        PredicateOp::Ne => Some(CmpOp::Ne),
        PredicateOp::Lt => Some(CmpOp::Lt),
        PredicateOp::Lte => Some(CmpOp::Lte),
        PredicateOp::Gt => Some(CmpOp::Gt),
        PredicateOp::Gte => Some(CmpOp::Gte),
        _ => None,
    }
}

fn compile_predicate(schema: &Schema, pred: &Predicate) -> Option<CompiledPredicate> {
    let col = schema.index_of(&pred.col).ok()?;
    let dt = schema.field(col).data_type();
    match pred.op {
        PredicateOp::IsNull => return Some(CompiledPredicate::IsNull(col)),
        PredicateOp::IsNotNull => return Some(CompiledPredicate::IsNotNull(col)),
        PredicateOp::In => {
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

    if let Some(cmp) = parse_cmp_op(pred.op) {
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
                    return Some(CompiledPredicate::IntCmp {
                        col,
                        op: cmp,
                        target,
                    });
                }
            }
            DataType::Float32 | DataType::Float64 => {
                if let Ok(target) = pred.val.trim().parse::<f64>() {
                    return Some(CompiledPredicate::FloatCmp {
                        col,
                        op: cmp,
                        target,
                    });
                }
            }
            DataType::Boolean => {
                if let Ok(target) = pred.val.trim().to_ascii_lowercase().parse::<bool>()
                    && matches!(cmp, CmpOp::Eq | CmpOp::Ne)
                {
                    return Some(CompiledPredicate::BoolEq {
                        col,
                        expected: target ^ matches!(cmp, CmpOp::Ne),
                    });
                }
            }
            DataType::Date32 => {
                if let Some(target) = parse_iso_to_date32(&pred.val) {
                    return Some(CompiledPredicate::DateCmp {
                        col,
                        op: cmp,
                        target,
                    });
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
        op: pred.op,
        val: pred.val.clone(),
    })
}

/// Self-contained per-batch bound predicate with column reference & nullability hoisted ONCE
/// per batch, eliminating `Vec<TypedCol>` allocation, slice bounds checks, `TypedCol` enum
/// dispatch, and null bitmap probes on non-null Arrow columns inside the inner row loop.
enum BoundPredicate<'a> {
    IsNull(TypedCol<'a>),
    IsNotNull(TypedCol<'a>),
    StrEqAsciiNonNull {
        col: &'a StringArray,
        needle: &'a str,
    },
    StrEqAsciiNullable {
        col: &'a StringArray,
        needle: &'a str,
    },
    StrNeAsciiNonNull {
        col: &'a StringArray,
        needle: &'a str,
    },
    StrNeAsciiNullable {
        col: &'a StringArray,
        needle: &'a str,
    },
    StrInNonNull {
        col: &'a StringArray,
        values_lower: &'a [String],
    },
    Int64CmpNonNull {
        col: &'a Int64Array,
        op: CmpOp,
        target: i64,
    },
    Float64CmpNonNull {
        col: &'a Float64Array,
        op: CmpOp,
        target: f64,
    },
    BoolEqNonNull {
        col: &'a BooleanArray,
        expected: bool,
    },
    DateCmpNonNull {
        col: &'a Date32Array,
        op: CmpOp,
        target: i32,
    },
    Fallback {
        col: TypedCol<'a>,
        pred: &'a CompiledPredicate,
    },
}

impl<'a> BoundPredicate<'a> {
    fn bind(batch: &'a RecordBatch, pred: &'a CompiledPredicate) -> Self {
        let col_idx = pred.col_idx();
        let typed = TypedCol::from_array(batch.column(col_idx).as_ref());
        match pred {
            CompiledPredicate::IsNull(_) => Self::IsNull(typed),
            CompiledPredicate::IsNotNull(_) => Self::IsNotNull(typed),
            CompiledPredicate::StrEq { raw, .. } if raw.is_ascii() => match typed {
                TypedCol::Utf8(a) if a.nulls().is_none() => Self::StrEqAsciiNonNull {
                    col: a,
                    needle: raw.as_str(),
                },
                TypedCol::Utf8(a) => Self::StrEqAsciiNullable {
                    col: a,
                    needle: raw.as_str(),
                },
                _ => Self::Fallback { col: typed, pred },
            },
            CompiledPredicate::StrNe { raw, .. } if raw.is_ascii() => match typed {
                TypedCol::Utf8(a) if a.nulls().is_none() => Self::StrNeAsciiNonNull {
                    col: a,
                    needle: raw.as_str(),
                },
                TypedCol::Utf8(a) => Self::StrNeAsciiNullable {
                    col: a,
                    needle: raw.as_str(),
                },
                _ => Self::Fallback { col: typed, pred },
            },
            CompiledPredicate::StrIn { values_lower, .. } => match typed {
                TypedCol::Utf8(a) if a.nulls().is_none() => Self::StrInNonNull {
                    col: a,
                    values_lower: values_lower.as_slice(),
                },
                _ => Self::Fallback { col: typed, pred },
            },
            CompiledPredicate::IntCmp { op, target, .. } => match typed {
                TypedCol::Int64(a) if a.nulls().is_none() => Self::Int64CmpNonNull {
                    col: a,
                    op: *op,
                    target: *target,
                },
                _ => Self::Fallback { col: typed, pred },
            },
            CompiledPredicate::FloatCmp { op, target, .. } => match typed {
                TypedCol::Float64(a) if a.nulls().is_none() => Self::Float64CmpNonNull {
                    col: a,
                    op: *op,
                    target: *target,
                },
                _ => Self::Fallback { col: typed, pred },
            },
            CompiledPredicate::BoolEq { expected, .. } => match typed {
                TypedCol::Bool(a) if a.nulls().is_none() => Self::BoolEqNonNull {
                    col: a,
                    expected: *expected,
                },
                _ => Self::Fallback { col: typed, pred },
            },
            CompiledPredicate::DateCmp { op, target, .. } => match typed {
                TypedCol::Date32(a) if a.nulls().is_none() => Self::DateCmpNonNull {
                    col: a,
                    op: *op,
                    target: *target,
                },
                _ => Self::Fallback { col: typed, pred },
            },
            _ => Self::Fallback { col: typed, pred },
        }
    }

    #[inline(always)]
    fn matches(&self, row: usize) -> bool {
        match self {
            Self::IsNull(c) => c.is_null(row),
            Self::IsNotNull(c) => !c.is_null(row),
            Self::StrEqAsciiNonNull { col, needle } => col.value(row).eq_ignore_ascii_case(needle),
            Self::StrEqAsciiNullable { col, needle } => {
                !col.is_null(row) && col.value(row).eq_ignore_ascii_case(needle)
            }
            Self::StrNeAsciiNonNull { col, needle } => !col.value(row).eq_ignore_ascii_case(needle),
            Self::StrNeAsciiNullable { col, needle } => {
                !col.is_null(row) && !col.value(row).eq_ignore_ascii_case(needle)
            }
            Self::StrInNonNull { col, values_lower } => {
                let s = col.value(row);
                values_lower.iter().any(|v| s.eq_ignore_ascii_case(v))
            }
            Self::Int64CmpNonNull { col, op, target } => op.eval_ord(col.value(row).cmp(target)),
            Self::Float64CmpNonNull { col, op, target } => {
                let v = col.value(row);
                match op {
                    CmpOp::Eq => (v - *target).abs() < 1e-9,
                    CmpOp::Ne => (v - *target).abs() >= 1e-9,
                    CmpOp::Lt => v < *target,
                    CmpOp::Lte => v <= *target,
                    CmpOp::Gt => v > *target,
                    CmpOp::Gte => v >= *target,
                }
            }
            Self::BoolEqNonNull { col, expected } => col.value(row) == *expected,
            Self::DateCmpNonNull { col, op, target } => op.eval_ord(col.value(row).cmp(target)),
            Self::Fallback { col, pred } => eval_compiled_predicate(*col, row, pred),
        }
    }
}

/// Lazy row-index filter pipeline hoisting self-contained per-batch column bindings
/// (`BoundPredicate`) and avoiding intermediate `Vec<u32>` heap allocations.
fn filtered_row_indices<'a>(
    batch: &'a RecordBatch,
    predicates: &'a [CompiledPredicate],
    grid_filters: &'a [(usize, serde_json::Value)],
) -> impl Iterator<Item = usize> + 'a {
    let bound: Vec<BoundPredicate<'a>> = predicates
        .iter()
        .map(|pred| BoundPredicate::bind(batch, pred))
        .collect();
    let bound_grid: Vec<(TypedCol<'a>, &'a serde_json::Value)> = grid_filters
        .iter()
        .map(|(col_idx, spec)| (TypedCol::from_array(batch.column(*col_idx).as_ref()), spec))
        .collect();

    (0..batch.num_rows()).filter(move |&row| {
        bound.iter().all(|pred| pred.matches(row))
            && bound_grid
                .iter()
                .all(|(col, spec)| eval_grid_filter(&col.cell(row), spec))
    })
}

fn filter_batch_indices(
    batch: &RecordBatch,
    predicates: &[CompiledPredicate],
    grid_filters: &[(usize, serde_json::Value)],
) -> Vec<u32> {
    filtered_row_indices(batch, predicates, grid_filters)
        .map(|row| row as u32)
        .collect()
}

#[inline(always)]
fn eval_compiled_predicate(col: TypedCol<'_>, row: usize, pred: &CompiledPredicate) -> bool {
    match pred {
        CompiledPredicate::IsNull(_) => col.is_null(row),
        CompiledPredicate::IsNotNull(_) => !col.is_null(row),
        CompiledPredicate::StrIn { values_lower, .. } => col
            .str_val(row)
            .is_some_and(|s| values_lower.iter().any(|v| s.eq_ignore_ascii_case(v))),
        CompiledPredicate::StrEq {
            needle_lower, raw, ..
        } => col
            .str_val(row)
            .is_some_and(|s| s == raw.as_str() || s.eq_ignore_ascii_case(needle_lower)),
        CompiledPredicate::StrNe {
            needle_lower, raw, ..
        } => col
            .str_val(row)
            .is_some_and(|s| !(s == raw.as_str() || s.eq_ignore_ascii_case(needle_lower))),
        CompiledPredicate::IntCmp { op, target, .. } => match col.cell(row) {
            CellValue::Int(v) => op.eval_ord(v.cmp(target)),
            _ => false,
        },
        CompiledPredicate::FloatCmp { op, target, .. } => match col.cell(row) {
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
        CompiledPredicate::BoolEq { expected, .. } => match col {
            TypedCol::Bool(a) => !a.is_null(row) && a.value(row) == *expected,
            _ => false,
        },
        CompiledPredicate::DateCmp { op, target, .. } => match col {
            TypedCol::Date32(a) => !a.is_null(row) && op.eval_ord(a.value(row).cmp(target)),
            _ => false,
        },
        CompiledPredicate::Generic { op, val, .. } => {
            let cell = col.cell(row);
            !matches!(cell, CellValue::Null)
                && eval_text_op(&cell_to_display_string(&cell), *op, val)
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

fn eval_text_op(hay: &str, op: PredicateOp, needle: &str) -> bool {
    let h = hay.to_lowercase();
    let n = needle.to_lowercase();
    match op {
        PredicateOp::Eq => h == n,
        PredicateOp::Ne => h != n,
        PredicateOp::Lt => h < n,
        PredicateOp::Lte => h <= n,
        PredicateOp::Gt => h > n,
        PredicateOp::Gte => h >= n,
        PredicateOp::Contains => h.contains(&n),
        PredicateOp::NotContains => !h.contains(&n),
        PredicateOp::StartsWith => h.starts_with(&n),
        PredicateOp::EndsWith => h.ends_with(&n),
        PredicateOp::In | PredicateOp::IsNull | PredicateOp::IsNotNull => true,
    }
}

fn eval_grid_filter(val: &CellValue<'_>, spec: &serde_json::Value) -> bool {
    if let Some(op) = spec.get("operator").and_then(|v| v.as_str()) {
        let c1 = spec
            .get("condition1")
            .is_none_or(|c| eval_grid_condition(val, c));
        let c2 = spec
            .get("condition2")
            .is_none_or(|c| eval_grid_condition(val, c));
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
        return matches!(val, CellValue::Null) || matches!(val, CellValue::Str(s) if s.is_empty());
    }
    if op == "notBlank" {
        return !matches!(val, CellValue::Null) && !matches!(val, CellValue::Str(s) if s.is_empty());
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
    let Some(mapped_op) = PredicateOp::parse_wire(op) else {
        return true;
    };
    eval_text_op(&cell_to_display_string(val), mapped_op, needle)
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
        let handles: Vec<_> = (0..16)
            .map(|_| {
                let cat = catalog.clone();
                let b = barrier.clone();
                std::thread::spawn(move || {
                    b.wait();
                    let (_, batches) = cat.query_batches("equity-000.csv", "", 64).unwrap();
                    let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
                    assert_eq!(rows, 255);
                })
            })
            .collect();
        for h in handles {
            h.join().unwrap();
        }
        assert_eq!(catalog.parse_count.load(AtomicOrdering::SeqCst), 1);
    }

    #[test]
    fn f64_order_key_preserves_signed_ordering() {
        let vals = [
            f64::NEG_INFINITY,
            -100.5,
            -0.01,
            -0.0,
            0.0,
            0.01,
            1.0,
            445.0,
            f64::INFINITY,
        ];
        for w in vals.windows(2) {
            assert!(OrderKey::from_f64(w[0]) <= OrderKey::from_f64(w[1]));
        }
        assert_eq!(OrderKey::from_f64(-0.0), OrderKey::from_f64(0.0));
    }

    #[test]
    fn aggregates_groups_respecting_filters() {
        let catalog = workspace_catalog();
        let (_, batch_opt, total) = catalog
            .aggregate_by(
                "equity-000.csv",
                "",
                "share_class",
                Some("shares_outstanding"),
            )
            .unwrap();
        assert_eq!(total, 255);
        let batch = batch_opt.unwrap();
        assert_eq!(batch.num_rows(), 4);
        let groups = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let counts = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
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
        assert!(
            list.iter()
                .any(|d| d.alias == "equities" && d.dataset == "equity-000.csv")
        );
        assert!(
            list.iter()
                .any(|d| d.alias == "accounts" && d.dataset == "account-000.csv")
        );
        assert!(
            list.iter()
                .any(|d| d.alias == "venues" && d.dataset == "venues-000.csv")
        );
        let trades: Vec<_> = list.iter().filter(|d| d.alias == "trades").collect();
        assert_eq!(
            trades.len(),
            1,
            "trades-10m.parquet and trades-10m.csv should deduplicate"
        );
    }

    #[test]
    fn save_uploaded_dataset_validates_csv_parquet_invalidates_cache_and_rejects_bad_inputs() {
        let dir = std::env::temp_dir().join(format!(
            "roc_upload_test_{}_{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let catalog = DataCatalog::new(&dir);

        // 1. Valid CSV upload
        let csv1 = axum::body::Bytes::from_static(b"id,symbol,price\n1,AAPL,195.5\n2,MSFT,420.0\n");
        let up1 = catalog.save_uploaded_dataset("custom_quotes.csv", csv1).unwrap();
        assert!(up1.uploaded);
        assert_eq!(up1.alias, "custom_quotes");
        assert_eq!(up1.format, "csv");
        assert_eq!(up1.row_count, 2);
        assert_eq!(up1.columns, vec!["id", "symbol", "price"]);

        // Prime cache then overwrite with 3 rows and verify cache invalidates immediately.
        let (_, b1) = catalog.cached_schema_and_batches("custom_quotes.csv").unwrap();
        assert_eq!(b1.iter().map(RecordBatch::num_rows).sum::<usize>(), 2);
        let csv2 = axum::body::Bytes::from_static(
            b"id,symbol,price\n1,AAPL,195.5\n2,MSFT,420.0\n3,NVDA,130.0\n",
        );
        let up2 = catalog.save_uploaded_dataset("custom_quotes.csv", csv2).unwrap();
        assert_eq!(up2.row_count, 3);
        let (schema2, b2) = catalog.cached_schema_and_batches("custom_quotes.csv").unwrap();
        assert_eq!(b2.iter().map(RecordBatch::num_rows).sum::<usize>(), 3);

        // 2. Valid Parquet upload roundtrip
        let pq_bytes = DataCatalog::export_batches_to_parquet(schema2, &b2).unwrap();
        let up_pq = catalog
            .save_uploaded_dataset("quotes_snap.parquet", axum::body::Bytes::from(pq_bytes))
            .unwrap();
        assert_eq!(up_pq.format, "parquet");
        assert_eq!(up_pq.row_count, 3);
        assert_eq!(up_pq.alias, "quotes_snap");

        // 3. Rejections: empty, path traversal, bad extension, corrupt parquet
        assert!(matches!(
            catalog.save_uploaded_dataset("empty.csv", axum::body::Bytes::new()),
            Err(UploadError::EmptyPayload)
        ));
        assert!(matches!(
            catalog.save_uploaded_dataset("../escape.csv", axum::body::Bytes::from_static(b"a\n1\n")),
            Err(UploadError::InvalidName(_))
        ));
        assert!(matches!(
            catalog.save_uploaded_dataset("bad.sh", axum::body::Bytes::from_static(b"echo hi")),
            Err(UploadError::InvalidName(_))
        ));
        assert!(matches!(
            catalog.save_uploaded_dataset("bad.parquet", axum::body::Bytes::from_static(b"not parquet")),
            Err(UploadError::CorruptParquet(_))
        ));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
