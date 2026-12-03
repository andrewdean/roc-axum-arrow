//! Schema-agnostic real-time CDC / live tick broadcaster (`0x02 Upsert` & `0x03 Remove`).
//!
//! Works with any dataset in `DataCatalog` without hardcoding dataset columns:
//! inspects the dataset's Arrow schema and samples real values from batch 0, then
//! emits incremental `RecordBatch` ticks (~400ms) ONLY while at least one WebSocket
//! client is subscribed (zero CPU when idle).

use crate::catalog::DataCatalog;
use anyhow::Result;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Date32Array, Float32Array, Float64Array, Int8Array, Int16Array,
    Int32Array, Int64Array, RecordBatch, StringArray, UInt8Array, UInt16Array, UInt32Array,
    UInt64Array,
};
use arrow_schema::{DataType, Schema};
use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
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

#[derive(Clone)]
pub struct LiveFeed {
    channels: Arc<Mutex<HashMap<String, broadcast::Sender<LiveDelta>>>>,
    live_subscribers: Arc<AtomicU64>,
}

impl LiveFeed {
    pub fn new() -> Self {
        Self {
            channels: Arc::new(Mutex::new(HashMap::new())),
            live_subscribers: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn active_subscriber_count(&self) -> u64 {
        let map = self.channels.lock().unwrap();
        map.values().map(|tx| tx.receiver_count() as u64).sum()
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
        let sub_counter = self.live_subscribers.clone();
        sub_counter.fetch_add(1, Ordering::Relaxed);

        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(TICK_INTERVAL_MS));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            let mut next_id = (total_rows as i64).max(1_000_000) + 1;
            let mut rng = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_nanos() as u64)
                .unwrap_or(0x9e37_79b9_7f4a_7c15)
                | 1;
            let mut recent: VecDeque<RecordBatch> = VecDeque::with_capacity(MAX_RECENT_UPSERTS);
            let mut tick_num: u64 = 0;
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
                tick_num += 1;

                let Ok(upsert) = synthesize_batch(
                    &schema,
                    sample_opt.as_ref(),
                    ROWS_PER_TICK,
                    &mut next_id,
                    &mut rng,
                ) else {
                    continue;
                };

                // Every 3rd tick, cancel 1 older live row to exercise `0x03 Remove` CDC frames.
                let remove = if tick_num % 3 == 0 {
                    recent.pop_front().map(|old| old.slice(0, 1))
                } else {
                    None
                };
                if recent.len() >= MAX_RECENT_UPSERTS {
                    recent.pop_front();
                }
                recent.push_back(upsert.clone());

                let _ = tx.send(LiveDelta { upsert, remove });
            }

            if let Ok(mut map) = channels_ref.lock() {
                if map.get(&ds_owned).is_some_and(|cur| cur.receiver_count() == 0) {
                    map.remove(&ds_owned);
                }
            }
            sub_counter.fetch_sub(1, Ordering::Relaxed);
        });

        Ok(rx)
    }
}

fn next_u64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

fn synthesize_batch(
    schema: &Arc<Schema>,
    sample: Option<&RecordBatch>,
    num_rows: usize,
    next_id: &mut i64,
    rng: &mut u64,
) -> Result<RecordBatch> {
    let sample_rows = sample.map_or(0, RecordBatch::num_rows);
    let pick_indices: Vec<usize> = (0..num_rows)
        .map(|_| {
            if sample_rows > 0 {
                (next_u64(rng) as usize) % sample_rows
            } else {
                0
            }
        })
        .collect();

    let mut id_assigned = false;
    let mut columns: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len());

    for (col_idx, field) in schema.fields().iter().enumerate() {
        let src_col = sample.map(|b| b.column(col_idx));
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
                            .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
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
                    Arc::new(UInt64Array::from_iter_values(
                        start..(start + num_rows as u64),
                    ))
                } else {
                    let vals = pick_indices.iter().map(|&idx| {
                        src_col
                            .and_then(|c| c.as_any().downcast_ref::<UInt64Array>())
                            .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                            .unwrap_or(100)
                    });
                    Arc::new(UInt64Array::from_iter_values(vals))
                }
            }
            DataType::Int32 => {
                let vals = pick_indices.iter().map(|&idx| {
                    src_col
                        .and_then(|c| c.as_any().downcast_ref::<Int32Array>())
                        .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                        .unwrap_or(0)
                });
                Arc::new(Int32Array::from_iter_values(vals))
            }
            DataType::Int16 => {
                let vals = pick_indices.iter().map(|&idx| {
                    src_col
                        .and_then(|c| c.as_any().downcast_ref::<Int16Array>())
                        .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                        .unwrap_or(0)
                });
                Arc::new(Int16Array::from_iter_values(vals))
            }
            DataType::Int8 => {
                let vals = pick_indices.iter().map(|&idx| {
                    src_col
                        .and_then(|c| c.as_any().downcast_ref::<Int8Array>())
                        .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                        .unwrap_or(0)
                });
                Arc::new(Int8Array::from_iter_values(vals))
            }
            DataType::UInt32 => {
                let vals = pick_indices.iter().map(|&idx| {
                    src_col
                        .and_then(|c| c.as_any().downcast_ref::<UInt32Array>())
                        .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                        .unwrap_or(0)
                });
                Arc::new(UInt32Array::from_iter_values(vals))
            }
            DataType::UInt16 => {
                let vals = pick_indices.iter().map(|&idx| {
                    src_col
                        .and_then(|c| c.as_any().downcast_ref::<UInt16Array>())
                        .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                        .unwrap_or(0)
                });
                Arc::new(UInt16Array::from_iter_values(vals))
            }
            DataType::UInt8 => {
                let vals = pick_indices.iter().map(|&idx| {
                    src_col
                        .and_then(|c| c.as_any().downcast_ref::<UInt8Array>())
                        .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                        .unwrap_or(0)
                });
                Arc::new(UInt8Array::from_iter_values(vals))
            }
            DataType::Float64 => {
                let mut vals = Vec::with_capacity(num_rows);
                for &idx in &pick_indices {
                    let base = src_col
                        .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
                        .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                        .unwrap_or(100.0);
                    // Small realistic ±0.5% market tick jitter rounded to cents.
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
                        .and_then(|c| c.as_any().downcast_ref::<Float32Array>())
                        .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                        .unwrap_or(100.0);
                    let jitter_bps = ((next_u64(rng) % 101) as f32 - 50.0) / 10_000.0;
                    vals.push(((base * (1.0 + jitter_bps)) * 100.0).round() / 100.0);
                }
                Arc::new(Float32Array::from(vals))
            }
            DataType::Boolean => {
                let vals = pick_indices.iter().map(|&idx| {
                    src_col
                        .and_then(|c| c.as_any().downcast_ref::<BooleanArray>())
                        .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                        .unwrap_or(false)
                });
                Arc::new(BooleanArray::from_iter(vals.map(Some)))
            }
            DataType::Date32 => {
                let vals = pick_indices.iter().map(|&idx| {
                    src_col
                        .and_then(|c| c.as_any().downcast_ref::<Date32Array>())
                        .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx)))
                        .unwrap_or(20_000)
                });
                Arc::new(Date32Array::from_iter_values(vals))
            }
            _ => {
                let vals: Vec<Option<String>> = pick_indices
                    .iter()
                    .map(|&idx| {
                        src_col
                            .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                            .and_then(|a| (!a.is_null(idx)).then(|| a.value(idx).to_owned()))
                    })
                    .collect();
                Arc::new(StringArray::from(vals))
            }
        };
        columns.push(arr);
    }

    Ok(RecordBatch::try_new(schema.clone(), columns)?)
}

#[cfg(test)]
mod tests {
    use super::*;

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
