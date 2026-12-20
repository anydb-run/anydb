#![cfg_attr(docsrs, feature(doc_cfg))]

//! Real-time multi-engine SaaS billing usage accounting.
//!
//! Each SQL worker accumulates one fixed-size [`anydb_base::UsageSlice`] and
//! hands it to the Infra core through an `hio::chan` ring with
//! [`UsageSink`]. The Infra core folds every slice into a [`UsageRollup`],
//! which keeps per-engine hourly and daily buckets plus cross-engine org
//! totals. [`UsageRollup::row_li_for`] encodes rows for `<prefix>_<engine>` and
//! `<prefix>_sys`, while [`UsageRollup::render_json`] and
//! [`UsageRollup::render_prometheus`] back the admin `/v1/usage` and
//! `/metrics` responses. [`TiKvUsageStore`] persists a batch idempotently under
//! one [`FlushToken`], so a retried flush never bills the same delta twice.

mod bucket;
mod cancel;
mod codec;
mod cpu;
mod error;
mod gap;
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
pub use gap::{GapEvidence, GapRecovery, OperatorId, OperatorIdentity, RecoveryReport};
pub use key::{
  ACTIVE_SHARD_CNT, FLUSH_STATE_HEADER_LEN, FlushState, InterruptedBatch, OrgKeyPart,
  RecoveryAudit, SYS_USAGE_ACTIVE_BUCKET, SYS_USAGE_CPU_HOURLY, SYS_USAGE_ENGINE_DAILY,
  SYS_USAGE_ENGINE_HOURLY, SYS_USAGE_FLUSH_SEQ, SYS_USAGE_ORG_DAILY, SYS_USAGE_ORG_HOURLY,
  SYS_USAGE_STORAGE_GAP, SYS_USAGE_STORAGE_HOURLY, active_bucket_key, active_shard,
  active_shard_range, decode_active_key, decode_engine_key, decode_flush_state, decode_org_key,
  engine_daily_key, engine_hourly_key, flush_seq_key, flush_shard, org_daily_key, org_hourly_key,
  org_retention_range, org_window_range, table_range,
};
pub use owner::UsageOwner;
pub use progress::{MeterWriter, Progress, SourceProgress};
pub use query::UsageFilter;
pub use rollup::{UsageRollup, UsageRollupCfg};
pub use sink::{
  DEFAULT_FLUSH_DRAIN_LIMIT, LOCAL_USAGE_FLUSH_THRESHOLD, LOCAL_USAGE_HARD_CAP, LocalUsageBatch,
  LocalUsageKey, LocalUsageMap, LocalUsageValue, UsageCollector, UsageReceiver, UsageSender,
  UsageSink, boot_epoch_from, channel, channel_pair, channel_with_id,
};
pub use storage::{
  STORAGE_THRESHOLD, SYS_USAGE_STORAGE_CHECKPOINT, SYS_USAGE_TABLE_END, Share, StorageBatch,
  StorageGap, StorageGapKind, StorageObject, StorageOpening, StoragePeriod, StorageReport,
  StorageState, StorageTransition, StorageTxn, StorageUsage,
};
pub use store::{FlushToken, UsageStore};
pub use tikv::{ENGINE_CNT, MAX_CAS_ROUND, REQUEST_SOURCE, TiKvUsageStore};
