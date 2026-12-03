//! Schema-agnostic real-time CDC / live tick broadcaster (`0x02 Upsert` & `0x03 Remove`).
//!
//! Functional Core (`SyntheticFeed` + `XorShift64`) separated cleanly from the Tokio
//! async broadcaster shell (`LiveFeed`):
//! - Inspects any dataset's Arrow schema and samples real values from batch 0.
//! - Emits incremental `RecordBatch` ticks (~400ms) ONLY while at least one WebSocket
//!   client is subscribed (zero CPU when idle).

use crate::catalog::DataCatalog;
use anyhow::Result;
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, BooleanArray, Float32Array, Float64Array, Int64Array,
    PrimitiveArray, RecordBatch, StringArray, UInt64Array,
    types::{
        Date32Type, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type,
        UInt64Type,
    },
};
use arrow_schema::{DataType, Schema};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::sync::broadcast;

const LIVE_CHANNEL_CAPACITY: usize = 32;
const TICK_INTERVAL_MS: u64 = 400;
const ROWS_PER_TICK: usize = 8;
const MAX_RECENT_UPSERTS: usize = 24;

#[derive(Clone)]
pub struct LiveDelta {
    pub upsert: RecordBatch,
    pub remove: Option<RecordBatch>,
}

// ---------------------------------------------------------------------------
// Functional Core: Deterministic PRNG & Pure Synthetic CDC Generator
// ---------------------------------------------------------------------------

#[derive(Debug, Copy, Clone)]
struct XorShift64(u64);

impl XorShift64 {
    fn from_seed(seed: u64) -> Self {
        Self(seed | 1)
    }

    fn from_clock() -> Self {
        let seed = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0x9e37_79b9_7f4a_7c15);
        Self::from_seed(seed)
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
}

/// Pure, deterministic CDC tick generator testable without timers or Tokio tasks.
struct SyntheticFeed {
    schema: Arc<Schema>,
    sample: Option<RecordBatch>,
    id_col_idx: Option<usize>,
    next_id: i64,
    rng: XorShift64,
    recent: VecDeque<RecordBatch>,
    tick_num: u64,
}

impl SyntheticFeed {
    fn new(
        schema: Arc<Schema>,
        sample: Option<RecordBatch>,
        total_rows: usize,
        rng: XorShift64,
    ) -> Self {
        let id_col_idx = schema
            .fields()
            .iter()
            .position(|f| matches!(f.data_type(), DataType::Int64 | DataType::UInt64));
        Self {
            schema,
            sample,
            id_col_idx,
            next_id: (total_rows as i64).max(1_000_000) + 1,
            rng,
            recent: VecDeque::with_capacity(MAX_RECENT_UPSERTS),
            tick_num: 0,
        }
    }

    fn next_tick(&mut self, num_rows: usize) -> Result<LiveDelta> {
        self.tick_num += 1;
        let upsert = self.synthesize_batch(num_rows)?;

        // Every 3rd tick, cancel 1 older live row to exercise `0x03 Remove` CDC frames.
        let remove = if self.tick_num.is_multiple_of(3) {
            self.recent.pop_front().map(|old| old.slice(0, 1))
        } else {
            None
        };
        if self.recent.len() >= MAX_RECENT_UPSERTS {
            self.recent.pop_front();
        }
        self.recent.push_back(upsert.clone());

        Ok(LiveDelta { upsert, remove })
    }

    fn synthesize_batch(&mut self, num_rows: usize) -> Result<RecordBatch> {
        let sample_rows = self.sample.as_ref().map_or(0, RecordBatch::num_rows);
        let pick_indices: Vec<usize> = (0..num_rows)
            .map(|_| {
                if sample_rows > 0 {
                    (self.rng.next_u64() as usize) % sample_rows
                } else {
                    0
                }
            })
            .collect();

        let id_start = self.next_id;
        if self.id_col_idx.is_some() {
            self.next_id += num_rows as i64;
        }

        let columns: Vec<ArrayRef> = self
            .schema
            .fields()
            .iter()
            .enumerate()
            .map(|(col_idx, field)| {
                let src_col = self.sample.as_ref().map(|b| b.column(col_idx));
                let is_id_col = self.id_col_idx == Some(col_idx);
                build_column(
                    field.data_type(),
                    src_col,
                    &pick_indices,
                    is_id_col.then_some(id_start),
                    &mut self.rng,
                )
            })
            .collect();

        Ok(RecordBatch::try_new(self.schema.clone(), columns)?)
    }
}

fn build_column(
    dtype: &DataType,
    src_col: Option<&ArrayRef>,
    pick_indices: &[usize],
    id_start: Option<i64>,
    rng: &mut XorShift64,
) -> ArrayRef {
    let num_rows = pick_indices.len();
    match dtype {
        DataType::Int64 => match id_start {
            Some(start) => Arc::new(Int64Array::from_iter_values(
                start..(start + num_rows as i64),
            )),
            None => sample_primitive::<Int64Type>(src_col, pick_indices, 100),
        },
        DataType::UInt64 => match id_start {
            Some(start) => {
                let s = start.max(0) as u64;
                Arc::new(UInt64Array::from_iter_values(s..(s + num_rows as u64)))
            }
            None => sample_primitive::<UInt64Type>(src_col, pick_indices, 100),
        },
        DataType::Int32 => sample_primitive::<Int32Type>(src_col, pick_indices, 0),
        DataType::Int16 => sample_primitive::<Int16Type>(src_col, pick_indices, 0),
        DataType::Int8 => sample_primitive::<Int8Type>(src_col, pick_indices, 0),
        DataType::UInt32 => sample_primitive::<UInt32Type>(src_col, pick_indices, 0),
        DataType::UInt16 => sample_primitive::<UInt16Type>(src_col, pick_indices, 0),
        DataType::UInt8 => sample_primitive::<UInt8Type>(src_col, pick_indices, 0),
        DataType::Date32 => sample_primitive::<Date32Type>(src_col, pick_indices, 20_000),
        DataType::Float64 => {
            let src = src_col.and_then(|c| c.as_any().downcast_ref::<Float64Array>());
            let vals = pick_indices.iter().map(|&idx| {
                let base = src
                    .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                    .unwrap_or(100.0);
                // Small realistic ±0.5% market tick jitter rounded to cents.
                let jitter_bps = ((rng.next_u64() % 101) as f64 - 50.0) / 10_000.0;
                (((base * (1.0 + jitter_bps)) * 100.0).round() / 100.0).max(0.01)
            });
            Arc::new(Float64Array::from_iter_values(vals))
        }
        DataType::Float32 => {
            let src = src_col.and_then(|c| c.as_any().downcast_ref::<Float32Array>());
            let vals = pick_indices.iter().map(|&idx| {
                let base = src
                    .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                    .unwrap_or(100.0);
                let jitter_bps = ((rng.next_u64() % 101) as f32 - 50.0) / 10_000.0;
                ((base * (1.0 + jitter_bps)) * 100.0).round() / 100.0
            });
            Arc::new(Float32Array::from_iter_values(vals))
        }
        DataType::Boolean => {
            let src = src_col.and_then(|c| c.as_any().downcast_ref::<BooleanArray>());
            let vals = pick_indices.iter().map(|&idx| {
                Some(
                    src.and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                        .unwrap_or(false),
                )
            });
            Arc::new(BooleanArray::from_iter(vals))
        }
        _ => {
            let src = src_col.and_then(|c| c.as_any().downcast_ref::<StringArray>());
            let vals = pick_indices
                .iter()
                .map(|&idx| src.and_then(|a| (!a.is_null(idx)).then(|| a.value(idx))));
            Arc::new(StringArray::from_iter(vals))
        }
    }
}

fn sample_primitive<T: ArrowPrimitiveType>(
    src_col: Option<&ArrayRef>,
    pick_indices: &[usize],
    default: T::Native,
) -> ArrayRef {
    let src = src_col.and_then(|c| c.as_any().downcast_ref::<PrimitiveArray<T>>());
    let vals = pick_indices.iter().map(|&idx| {
        src.and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
            .unwrap_or(default)
    });
    Arc::new(PrimitiveArray::<T>::from_iter_values(vals))
}

// ---------------------------------------------------------------------------
// Imperative Shell: Tokio Broadcast Lifecycle
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct LiveFeed {
    channels: Arc<Mutex<HashMap<String, broadcast::Sender<LiveDelta>>>>,
}

impl LiveFeed {
    pub fn new() -> Self {
        Self {
            channels: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn active_subscriber_count(&self) -> u64 {
        self.channels
            .lock()
            .map(|map| map.values().map(|tx| tx.receiver_count() as u64).sum())
            .unwrap_or(0)
    }

    /// Subscribes to live CDC ticks for `dataset`, lazily spawning a per-dataset
    /// producer task that shuts down automatically when all subscribers disconnect.
    pub fn subscribe(
        &self,
        dataset: &str,
        catalog: DataCatalog,
    ) -> Result<broadcast::Receiver<LiveDelta>> {
        let mut map = self.channels.lock().unwrap();
        if let Some(tx) = map.get(dataset)
            && tx.receiver_count() > 0
        {
            return Ok(tx.subscribe());
        }

        let (schema, sample_opt, total_rows) = catalog.sample_schema_and_batch(dataset)?;
        let (tx, rx) = broadcast::channel(LIVE_CHANNEL_CAPACITY);
        map.insert(dataset.to_owned(), tx.clone());
        drop(map);

        let ds_owned = dataset.to_owned();
        let channels_ref = self.channels.clone();

        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(TICK_INTERVAL_MS));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            let mut synth = SyntheticFeed::new(schema, sample_opt, total_rows, XorShift64::from_clock());
            let mut idle_ticks: u8 = 0;

            loop {
                ticker.tick().await;
                if tx.receiver_count() == 0 {
                    idle_ticks += 1;
                    if idle_ticks >= 2 {
                        break;
                    }
                    continue;
                }
                idle_ticks = 0;

                if let Ok(delta) = synth.next_tick(ROWS_PER_TICK) {
                    let _ = tx.send(delta);
                }
            }

            if let Ok(mut map) = channels_ref.lock()
                && map.get(&ds_owned).is_some_and(|cur| cur.receiver_count() == 0)
            {
                map.remove(&ds_owned);
            }
        });

        Ok(rx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::Field;

    #[test]
    fn synthetic_feed_core_is_deterministic_and_emits_remove_every_third_tick() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("price", DataType::Float64, false),
            Field::new("sym", DataType::Utf8, true),
        ]));
        let sample = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(Float64Array::from(vec![100.0, 200.0])),
                Arc::new(StringArray::from(vec!["AAPL", "MSFT"])),
            ],
        )
        .unwrap();

        let mut feed = SyntheticFeed::new(schema, Some(sample), 50, XorShift64::from_seed(42));
        let d1 = feed.next_tick(4).unwrap();
        let d2 = feed.next_tick(4).unwrap();
        let d3 = feed.next_tick(4).unwrap();

        assert_eq!(d1.upsert.num_rows(), 4);
        assert!(d1.remove.is_none());
        assert!(d2.remove.is_none());
        let rem = d3.remove.expect("3rd tick emits remove batch");
        assert_eq!(rem.num_rows(), 1);

        // Monotonic ID assignment across ticks starting at 1_000_001
        let ids1 = d1.upsert.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        let ids2 = d2.upsert.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(ids1.value(0), 1_000_001);
        assert_eq!(ids2.value(0), 1_000_005);
    }

    #[tokio::test]
    async fn live_feed_synthesizes_schema_matching_upserts_and_removes() {
        let catalog = DataCatalog::new("..");
        let feed = LiveFeed::new();
        let mut rx = feed
            .subscribe("equity-000.csv", catalog)
            .expect("subscribe equity live feed");

        let mut saw_upsert = false;
        let mut saw_remove = false;
        for _ in 0..4 {
            let delta = tokio::time::timeout(Duration::from_secs(3), rx.recv())
                .await
                .expect("tick timeout")
                .expect("delta");
            if delta.upsert.num_rows() == ROWS_PER_TICK {
                saw_upsert = true;
            }
            if delta.remove.as_ref().is_some_and(|r| r.num_rows() == 1) {
                saw_remove = true;
            }
        }
        assert!(saw_upsert);
        assert!(saw_remove);
    }
}
