//! Usage accounting over R03 `usage_delta` (6), `usage_meta_delta` (23),
//! `usage_rollup` (12), and `usage_pub` (13) static tables.

#![forbid(unsafe_code)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod bucket;
mod cancel;
mod error;
mod fold;
mod key;
mod kv;
mod meta;
mod ops;
mod reconcile;
mod sink;
mod store;
mod summary;
mod table;

pub use bucket::{
  DAY_MS, HOUR_MS, SETTLE_GRACE_MS, UsageRow, UsageTarget, delta_to_usage_row, meta_delta_from_row,
  meta_delta_to_row, raw_delta_from_row, settleable_hour_from_ms,
};
pub use error::{Error, Result};
pub use key::{
  GRANULARITY_LIFETIME, GRANULARITY_META_EXTRA, GRANULARITY_MONTH, GRANULARITY_MONTH_WRITE,
  SUBJECT_DB, SUBJECT_TENANT, SUBJECT_USER, UsageRollupGranularity, UsageSubjectKind,
  all_colocated_range, decode_usage_delta_row, decode_usage_meta_delta_row, decode_usage_pub_row,
  decode_usage_rollup_row, encode_usage_delta_row, encode_usage_meta_delta_row,
  encode_usage_pub_row, encode_usage_rollup_row, month_end_hour, month_of_hour, month_start_hour,
  next_month, parse_colocated_usage_key, prev_month, tenant_table_range, usage_delta_key,
  usage_meta_delta_key, usage_pub_key, usage_rollup_key,
};
pub use kv::{
  ENGINE_CNT, KvUsageStore, MAX_CAS_ROUND, REQUEST_SOURCE, WRITE_BATCH_CNT, WRITE_CONCURRENCY,
};
pub use meta::{
  LOCAL_META_FLUSH_THRESHOLD, LOCAL_META_HARD_CAP, LocalMetaUsageBatch, LocalMetaUsageKey,
  LocalMetaUsageMap, META_HARD_CAP, META_HIGH_WATER_CAP, META_ROTATE_CAP, UnifiedMetaUsageBatch,
};
pub use ops::{
  UsageCtx, month_summary_from_rollups, normalize_quota_policies, try_org_space_from_rollups,
  try_user_space_from_rollups,
};
pub use reconcile::{
  BottommostStockEntry, BottommostStockReport, BucketIncarnationReport, BucketReconcileOutcome,
  GRANULARITY_RECONCILE_WM, PrefixRecalcReport, PrefixRecalcReq, PrefixStockKind, ReconcileOutcome,
  namespace_bytes_to_usage_deltas,
};
pub use sink::{
  BILLING_HARD_CAP, BILLING_HIGH_WATER_CAP, BILLING_ROTATE_CAP, DEFAULT_USAGE_FLUSH_INTERVAL_MS,
  FlushAt, LOCAL_USAGE_FLUSH_THRESHOLD, LOCAL_USAGE_HARD_CAP, LocalUsageBatch, LocalUsageKey,
  LocalUsageMap, UnifiedUsageBatch, UsageBucketKey, UsageCollector, UsageReceiver, UsageSender,
  UsageSink, boot_epoch_from, channel, channel_pair, channel_with_id, current_hour_ms,
};
pub use store::UsageStore;
pub use summary::{
  DB_SUMMARY_VALUE_LEN, DbSummary, MONTH_SUMMARY_VALUE_LEN, MonthSummary, MultiEngineSpaceSummary,
  ORG_MONTH_VALUE_LEN, ORG_SPACE_VALUE_LEN, OrgSpaceSummary, QuotaGateStatus, TenantQuotaPolicy,
  USER_MONTH_VALUE_LEN, USER_SPACE_VALUE_LEN, UserSpaceSummary, apply_signed_count,
};
