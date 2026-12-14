#![cfg_attr(docsrs, feature(doc_cfg))]

//! Real-time multi-engine SaaS billing usage accounting.
//!
//! Each SQL worker accumulates one fixed-size [`anydb_base::UsageSlice`] and
//! hands it to the Infra core through an `hio::chan` ring with
//! [`UsageSink`]. The Infra core folds every slice into a [`UsageRollup`],
//! which keeps per-engine hourly and daily buckets plus cross-engine tenant
//! totals. [`UsageRollup::row_li_for`] encodes rows for `<prefix>_<engine>` and
//! `<prefix>_sys`, while [`UsageRollup::render_json`] and
//! [`UsageRollup::render_prometheus`] back the admin `/v1/usage` and
//! `/metrics` responses. [`TiKvUsageStore`] persists a batch idempotently under
//! one [`FlushToken`], so a retried flush never bills the same delta twice.

mod bucket;
mod cancel;
mod codec;
mod error;
mod key;
mod query;
mod rollup;
mod sink;
mod store;
mod tikv;

pub use bucket::{
  BucketKind, DAY_MS, HOUR_MS, UsageCounter, UsageKey, UsageRow, UsageTarget, UsageTotal,
};
pub use codec::{
  ENGINE_TAG_TENANT, USAGE_ENVELOPE_VERSION, USAGE_VALUE_LEN, decode_total_value, decode_value,
  encode_total_value, encode_value,
};
pub use error::{Error, Result};
pub use key::{
  ACTIVE_SHARD_CNT, FLUSH_STATE_HEADER_LEN, FlushState, SYS_USAGE_ACTIVE_BUCKET,
  SYS_USAGE_ENGINE_DAILY, SYS_USAGE_ENGINE_HOURLY, SYS_USAGE_FLUSH_SEQ, SYS_USAGE_TENANT_DAILY,
  SYS_USAGE_TENANT_HOURLY, TenantKeyPart, active_bucket_key, active_shard, active_shard_range,
  decode_active_key, decode_engine_key, decode_flush_state, decode_tenant_key, engine_daily_key,
  engine_hourly_key, flush_seq_key, flush_shard, table_range, tenant_daily_key, tenant_hourly_key,
  tenant_retention_range, tenant_window_range,
};
pub use query::UsageFilter;
pub use rollup::{UsageRollup, UsageRollupCfg};
pub use sink::{
  DEFAULT_FLUSH_DRAIN_LIMIT, UsageCollector, UsageReceiver, UsageSender, UsageSink,
  boot_epoch_from, channel, channel_pair, channel_with_id,
};
pub use store::{FlushToken, UsageStore};
pub use tikv::{ENGINE_CNT, MAX_CAS_ROUND, REQUEST_SOURCE, TiKvUsageStore};
