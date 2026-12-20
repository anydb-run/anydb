#![cfg_attr(docsrs, feature(doc_cfg))]

//! Real-time multi-engine SaaS billing usage accounting.
//!
//! Each SQL worker accumulates one fixed-size [`anydb_base::UsageSlice`] and
//! hands it to the Infra core through an `hio::chan` ring with [`UsageSink`].
//! Node-owned CPU and storage hourly rows include `(node_id, boot_epoch)` in
//! their keys so [`TiKvUsageStore`] persists dirty rows via pure blind
//! overwrite in concurrent 1PC-sized batches with zero `BatchGet` reads and zero
//! cross-node CAS conflicts.

mod bucket;
mod cancel;
mod codec;
mod cpu;
mod error;
mod key;
mod owner;
mod progress;
mod query;
mod rollup;
mod sink;
mod storage;
mod store;
mod tikv;

pub use bucket::{
  BucketKind, DAY_MS, HOUR_MS, UsageCounter, UsageKey, UsageRow, UsageTarget, UsageTotal,
};
pub use codec::{
  ENGINE_TAG_ORG, USAGE_ENVELOPE_VERSION, USAGE_VALUE_LEN, decode_total_value, decode_value,
  encode_total_value, encode_value,
};
pub use cpu::UsagePeriod;
pub use error::{Error, Result};
pub use key::{
  ACTIVE_SHARD_CNT, OrgKeyPart, SYS_USAGE_ACTIVE_BUCKET, SYS_USAGE_CPU_HOURLY,
  SYS_USAGE_ENGINE_DAILY, SYS_USAGE_ENGINE_HOURLY, SYS_USAGE_ORG_DAILY, SYS_USAGE_ORG_HOURLY,
  SYS_USAGE_STORAGE_GAP, SYS_USAGE_STORAGE_HOURLY, active_bucket_key, active_shard,
  active_shard_range, decode_active_key, decode_engine_key, decode_org_key, engine_daily_key,
  engine_hourly_key, org_daily_key, org_hourly_key, org_retention_range, org_window_range,
  table_range,
};
pub use owner::UsageOwner;
pub use progress::{SETTLE_GRACE_MS, settleable_hour_from_ms};
pub use query::UsageFilter;
pub use rollup::{DEFAULT_ACTIVE_SEEN_CAP, UsageRollup, UsageRollupCfg, UsageView};
pub use sink::{
  BILLING_HIGH_WATER_CAP, BILLING_ROTATE_CAP, DEFAULT_FLUSH_DRAIN_LIMIT, FlushDone, FlushJob,
  LOCAL_USAGE_FLUSH_THRESHOLD, LOCAL_USAGE_HARD_CAP, LocalUsageBatch, LocalUsageKey,
  LocalUsageMap, LocalUsageValue, UsageBgFlusher, UsageBgSweeper, UsageCollector, UsageReceiver,
  UsageSender, UsageSink, boot_epoch_from, channel, channel_pair, channel_with_id,
};
pub use storage::{
  SYS_USAGE_STORAGE_CHECKPOINT, SYS_USAGE_TABLE_END, Share, StorageBatch, StorageGap,
  StorageGapKind, StorageObject, StorageOpening, StoragePeriod, StorageReport, StorageState,
  StorageTransition, StorageTxn, StorageUsage,
};
pub use store::UsageStore;
pub use tikv::{
  ENGINE_CNT, MAX_CAS_ROUND, REQUEST_SOURCE, TiKvUsageStore, WRITE_BATCH_CNT, WRITE_CONCURRENCY,
};
