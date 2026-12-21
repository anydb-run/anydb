#![cfg_attr(docsrs, feature(doc_cfg))]

//! Usage accounting with independent business and metadata ledgers, three-tier
//! materialized summaries and lazy hourly byte-hour settlement.
//!
//! Workers aggregate [`anydb_base::RawUsageDelta`] by
//! `(org, db, session user, hour)` and metadata deltas through the separate
//! [`LocalMetaUsageMap`]. The Infra collector blind-overwrites dirty rows in
//! one engine keyspace with zero `BatchGet` reads; the sealed-hour folder folds
//! old rows into database, user and organization summaries in bounded
//! transactions.

mod bucket;
mod cancel;
mod error;
mod fold;
mod key;
mod meta;
mod ops;
mod progress;
mod sink;
mod store;
mod summary;
mod tikv;

pub use bucket::{
  DAY_MS, HOUR_MS, META_VALUE_LEN, RAW_VALUE_LEN, UsageRow, UsageTarget, decode_meta_delta,
  decode_raw_delta, encode_meta_delta, encode_raw_delta,
};
pub use error::{Error, Result};
pub use key::{
  DB_SUMMARY_KEY_LEN, META_LEDGER_KEY_LEN, MetaUsageKey, ORG_SUMMARY_KEY_LEN, RAW_KEY_LEN,
  RawUsageKey, SYS_USAGE_DB_SUMMARY, SYS_USAGE_META_LEDGER, SYS_USAGE_ORG_SUMMARY,
  SYS_USAGE_RAW_HOURLY, SYS_USAGE_TABLE_END, SYS_USAGE_USER_SUMMARY, USER_SUMMARY_KEY_LEN,
  db_summary_key, decode_db_summary_key, decode_meta_hour, decode_meta_hourly_key,
  decode_meta_ledger_key, decode_org_summary_key, decode_raw_hour, decode_raw_hourly_key,
  decode_user_summary_key, meta_hour_range, meta_hourly_key, meta_ledger_key, meta_retention_range,
  month_end_hour, month_of_hour, month_start_hour, next_month, org_summary_key, prev_month,
  raw_hour_range, raw_hourly_key, raw_retention_range, table_range, user_summary_key,
};
pub use meta::{
  LOCAL_META_FLUSH_THRESHOLD, LOCAL_META_HARD_CAP, LocalMetaUsageBatch, LocalMetaUsageKey,
  LocalMetaUsageMap, META_HARD_CAP, META_HIGH_WATER_CAP, META_ROTATE_CAP, UnifiedMetaUsageBatch,
};
pub use ops::UsageCtx;
pub use progress::{SETTLE_GRACE_MS, settleable_hour_from_ms};
pub use sink::{
  BILLING_HARD_CAP, BILLING_HIGH_WATER_CAP, BILLING_ROTATE_CAP, DEFAULT_USAGE_FLUSH_INTERVAL_MS,
  FlushDone, FlushJob, LOCAL_USAGE_FLUSH_THRESHOLD, LOCAL_USAGE_HARD_CAP, LocalUsageBatch,
  LocalUsageKey, LocalUsageMap, UnifiedUsageBatch, UsageBucketKey, UsageCollector, UsageReceiver,
  UsageSender, UsageSink, boot_epoch_from, channel, channel_pair, channel_with_id, current_hour_ms,
};
pub use store::UsageStore;
pub use summary::{
  DB_SUMMARY_VALUE_LEN, DbSummary, MONTH_SUMMARY_VALUE_LEN, MonthSummary, ORG_MONTH_VALUE_LEN,
  ORG_SPACE_VALUE_LEN, OrgMonthSummary, OrgSpaceSummary, USER_MONTH_VALUE_LEN,
  USER_SPACE_VALUE_LEN, UserMonthSummary, UserSpaceSummary, apply_signed_count,
};
pub use tikv::{
  ENGINE_CNT, MAX_CAS_ROUND, REQUEST_SOURCE, TiKvUsageStore, WRITE_BATCH_CNT, WRITE_CONCURRENCY,
};
