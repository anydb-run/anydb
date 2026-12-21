#![cfg_attr(docsrs, feature(doc_cfg))]

//! Raw three-dimensional usage accounting in two time-first tables.
//!
//! Workers accumulate [`anydb_base::RawUsageDelta`] in a plain `!Send`
//! `ihash::HashMap<(OrgId, DatabaseId, hour), RawUsageDelta>` and hand it to
//! the Infra core through an `hio::chan` ring. One [`UnifiedUsageBatch`] owns
//! the cumulative state and one `boot_epoch`; `TiKvUsageStore` blind-overwrites
//! only dirty keys in one engine keyspace with zero `BatchGet` reads and zero
//! cross-keyspace transactions.

mod bucket;
mod cancel;
mod error;
mod key;
mod progress;
mod sink;
mod storage;
mod store;
mod tikv;

pub use bucket::{
  CHECKPOINT_VALUE_LEN, DAY_MS, HOUR_MS, RAW_VALUE_LEN, UsageRow, UsageTarget, decode_raw_delta,
  encode_raw_delta,
};
pub use error::{Error, Result};
pub use key::{
  CHECKPOINT_KEY_LEN, RAW_KEY_LEN, RawUsageKey, SYS_USAGE_RAW_HOURLY,
  SYS_USAGE_STORAGE_CHECKPOINT, SYS_USAGE_TABLE_END, checkpoint_key, decode_checkpoint_key,
  decode_raw_hour, decode_raw_hourly_key, raw_hour_range, raw_hourly_key, raw_retention_range,
  table_range,
};
pub use progress::{SETTLE_GRACE_MS, settleable_hour_from_ms};
pub use sink::{
  BILLING_HARD_CAP, BILLING_HIGH_WATER_CAP, BILLING_ROTATE_CAP,
  DEFAULT_USAGE_FLUSH_INTERVAL_MS, FlushDone, FlushJob, LOCAL_USAGE_FLUSH_THRESHOLD,
  LOCAL_USAGE_HARD_CAP, LocalUsageBatch, LocalUsageKey, LocalUsageMap, UnifiedUsageBatch,
  UsageBucketKey, UsageCollector, UsageReceiver, UsageSender, UsageSink, boot_epoch_from, channel,
  channel_pair, channel_with_id, current_hour_ms,
};
pub use storage::{StorageCheckpoint, fold_delta};
pub use store::UsageStore;
pub use tikv::{
  ENGINE_CNT, MAX_CAS_ROUND, REQUEST_SOURCE, TiKvUsageStore, WRITE_BATCH_CNT, WRITE_CONCURRENCY,
};
