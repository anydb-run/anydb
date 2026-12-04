//! Logical key layout of engine-local and `<prefix>_sys` usage buckets.
//!
//! Every row follows `b't' || encode_i64(table_id) || b"_r"` and then fixed
//! big-endian identifiers. Engine rows lead with `(tenant, db, role, bucket)`
//! and end with `(engine, node)`, while tenant rollups omit the engine and node
//! so a prefix scan returns every engine contribution in one range.

use anydb_tuple::{PREFIX_LEN, RECORD_PREFIX_SEP, TABLE_PREFIX, encode_i64};

use crate::bucket::UsageKey;

/// Hourly buckets in one engine keyspace `<prefix>_<engine>`.
pub const SYS_USAGE_ENGINE_HOURLY: i64 = 192;
/// Daily buckets in one engine keyspace `<prefix>_<engine>`.
pub const SYS_USAGE_ENGINE_DAILY: i64 = 193;
/// Hourly tenant rollup in `<prefix>_sys`.
pub const SYS_USAGE_TENANT_HOURLY: i64 = 194;
/// Daily tenant rollup in `<prefix>_sys`.
pub const SYS_USAGE_TENANT_DAILY: i64 = 195;

fn table_prefix(table_id: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(PREFIX_LEN);
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(table_id));
  out.extend_from_slice(&RECORD_PREFIX_SEP);
  out
}

fn push_key(key: &UsageKey, out: &mut Vec<u8>) {
  out.extend_from_slice(&key.tenant_id.to_be_bytes());
  out.extend_from_slice(&key.db_id.to_be_bytes());
  out.extend_from_slice(&key.role_id.to_be_bytes());
}

/// Key of one engine hourly bucket.
#[must_use]
pub fn engine_hourly_key(key: &UsageKey, bucket_hour: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_USAGE_ENGINE_HOURLY);
  push_key(key, &mut out);
  out.extend_from_slice(&bucket_hour.to_be_bytes());
  out.push(key.engine as u8);
  out.extend_from_slice(&key.node_id.to_be_bytes());
  out
}

/// Key of one engine daily bucket.
#[must_use]
pub fn engine_daily_key(key: &UsageKey, bucket_day: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_USAGE_ENGINE_DAILY);
  push_key(key, &mut out);
  out.extend_from_slice(&bucket_day.to_be_bytes());
  out.push(key.engine as u8);
  out.extend_from_slice(&key.node_id.to_be_bytes());
  out
}

/// Key of one cross-engine tenant hourly rollup.
#[must_use]
pub fn tenant_hourly_key(tenant_id: u64, db_id: u64, role_id: u64, bucket_hour: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_USAGE_TENANT_HOURLY);
  out.extend_from_slice(&tenant_id.to_be_bytes());
  out.extend_from_slice(&db_id.to_be_bytes());
  out.extend_from_slice(&role_id.to_be_bytes());
  out.extend_from_slice(&bucket_hour.to_be_bytes());
  out
}

/// Key of one cross-engine tenant daily rollup.
#[must_use]
pub fn tenant_daily_key(tenant_id: u64, db_id: u64, role_id: u64, bucket_day: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_USAGE_TENANT_DAILY);
  out.extend_from_slice(&tenant_id.to_be_bytes());
  out.extend_from_slice(&db_id.to_be_bytes());
  out.extend_from_slice(&role_id.to_be_bytes());
  out.extend_from_slice(&bucket_day.to_be_bytes());
  out
}
