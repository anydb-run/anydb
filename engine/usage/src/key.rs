//! Logical key layout of engine-local and `<prefix>_sys` usage buckets.
//!
//! Every row follows `b't' || encode_i64(table_id) || b"_r"` and then fixed
//! big-endian identifiers. Both layouts lead with `(tenant, bucket)` so a
//! tenant billing window and a retention sweep are one contiguous TiKV range:
//!
//! - engine row: `(tenant, bucket, engine, db, role, node)`;
//! - tenant row: `(tenant, bucket, node)`.
//!
//! The bucket after the tenant is what lets a scan push the time window and a
//! delete range drop expired buckets without touching another tenant.

use anydb_base::{EngineKind, KeyBound, KeyRange};
use anydb_tuple::{ID_LEN, KeyBuf, PREFIX_LEN, RECORD_PREFIX_SEP, TABLE_PREFIX, encode_i64};

use crate::bucket::UsageKey;

/// Hourly buckets in one engine keyspace `<prefix>_<engine>`.
pub const SYS_USAGE_ENGINE_HOURLY: i64 = 192;
/// Daily buckets in one engine keyspace `<prefix>_<engine>`.
pub const SYS_USAGE_ENGINE_DAILY: i64 = 193;
/// Hourly tenant total in `<prefix>_sys`.
pub const SYS_USAGE_TENANT_HOURLY: i64 = 194;
/// Daily tenant total in `<prefix>_sys`.
pub const SYS_USAGE_TENANT_DAILY: i64 = 195;

/// Length of one engine row tail after the table prefix.
const ENGINE_TAIL_LEN: usize = 8 + 8 + 1 + 8 + 8 + 4;
/// Length of one tenant row tail after the table prefix.
const TENANT_TAIL_LEN: usize = 8 + 8 + 1 + 8 + 8 + 4;
/// Exact length of one engine row key.
const ENGINE_KEY_LEN: usize = PREFIX_LEN + ENGINE_TAIL_LEN;
/// Exact length of one tenant row key.
const TENANT_KEY_LEN: usize = PREFIX_LEN + TENANT_TAIL_LEN;

/// Builds `b't' || encode_i64(table_id) || b"_r"` with exact tail capacity.
fn table_prefix_with(table_id: i64, tail_len: usize) -> KeyBuf {
  let mut out = KeyBuf::with_capacity(PREFIX_LEN + tail_len);
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(table_id));
  out.extend_from_slice(&RECORD_PREFIX_SEP);
  out
}

/// Prefix of one table with a tenant id after it.
fn tenant_prefix_with(table_id: i64, tenant_id: u64, tail_len: usize) -> KeyBuf {
  let mut out = table_prefix_with(table_id, ID_LEN + tail_len);
  out.extend_from_slice(&tenant_id.to_be_bytes());
  out
}

/// Key of one engine hourly bucket.
#[must_use]
pub fn engine_hourly_key(key: &UsageKey, bucket_hour: u64) -> KeyBuf {
  engine_key(SYS_USAGE_ENGINE_HOURLY, key, bucket_hour)
}

/// Key of one engine daily bucket.
#[must_use]
pub fn engine_daily_key(key: &UsageKey, bucket_day: u64) -> KeyBuf {
  engine_key(SYS_USAGE_ENGINE_DAILY, key, bucket_day)
}

/// Key of one engine bucket of `table_id`.
fn engine_key(table_id: i64, key: &UsageKey, bucket: u64) -> KeyBuf {
  let mut out = tenant_prefix_with(table_id, key.tenant_id, 8 + 1 + 8 + 8 + 4);
  out.extend_from_slice(&bucket.to_be_bytes());
  out.push(key.engine as u8);
  out.extend_from_slice(&key.db_id.to_be_bytes());
  out.extend_from_slice(&key.role_id.to_be_bytes());
  out.extend_from_slice(&key.node_id.to_be_bytes());
  out
}

/// Key of one cross-engine tenant hourly total.
///
/// Role and database identifiers stay engine-scoped, so the engine is part of
/// the key: PostgreSQL and Valkey `(db=1, role=1)` never collide.
#[must_use]
pub fn tenant_hourly_key(
  tenant_id: u64,
  bucket_hour: u64,
  engine: EngineKind,
  db_id: u64,
  role_id: u64,
  node_id: u32,
) -> KeyBuf {
  tenant_key(
    SYS_USAGE_TENANT_HOURLY,
    TenantBucketId {
      tenant_id,
      bucket: bucket_hour,
      engine,
      db_id,
      role_id,
      node_id,
    },
  )
}

/// Key of one cross-engine tenant daily total.
#[must_use]
pub fn tenant_daily_key(
  tenant_id: u64,
  bucket_day: u64,
  engine: EngineKind,
  db_id: u64,
  role_id: u64,
  node_id: u32,
) -> KeyBuf {
  tenant_key(
    SYS_USAGE_TENANT_DAILY,
    TenantBucketId {
      tenant_id,
      bucket: bucket_day,
      engine,
      db_id,
      role_id,
      node_id,
    },
  )
}

/// Identity components of one tenant total bucket key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct TenantBucketId {
  tenant_id: u64,
  bucket: u64,
  engine: EngineKind,
  db_id: u64,
  role_id: u64,
  node_id: u32,
}

/// Key of one tenant total bucket of `table_id`.
fn tenant_key(table_id: i64, id: TenantBucketId) -> KeyBuf {
  let mut out = tenant_prefix_with(table_id, id.tenant_id, 8 + 1 + 8 + 8 + 4);
  out.extend_from_slice(&id.bucket.to_be_bytes());
  out.push(id.engine as u8);
  out.extend_from_slice(&id.db_id.to_be_bytes());
  out.extend_from_slice(&id.role_id.to_be_bytes());
  out.extend_from_slice(&id.node_id.to_be_bytes());
  out
}

/// Decodes the table id, identity and bucket of one engine row key.
#[must_use]
pub fn decode_engine_key(key: &[u8]) -> Option<(i64, UsageKey, u64)> {
  if key.len() != ENGINE_KEY_LEN {
    return None;
  }
  let table_id = table_id_of(key)?;
  let tenant_id = u64_at(key, PREFIX_LEN)?;
  let bucket = u64_at(key, PREFIX_LEN + 8)?;
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + 16)?)?;
  let db_id = u64_at(key, PREFIX_LEN + 17)?;
  let role_id = u64_at(key, PREFIX_LEN + 25)?;
  let node_id = u32_at(key, PREFIX_LEN + 33)?;
  Some((
    table_id,
    UsageKey {
      engine,
      node_id,
      tenant_id,
      db_id,
      role_id,
    },
    bucket,
  ))
}

/// Parsed identity of one tenant total key.
pub type TenantKeyParts = (i64, u64, u64, EngineKind, u64, u64, u32);

/// Decodes the identity of one tenant total key.
#[must_use]
pub fn decode_tenant_key(key: &[u8]) -> Option<TenantKeyParts> {
  if key.len() != TENANT_KEY_LEN {
    return None;
  }
  let table_id = table_id_of(key)?;
  let tenant_id = u64_at(key, PREFIX_LEN)?;
  let bucket = u64_at(key, PREFIX_LEN + 8)?;
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + 16)?)?;
  let db_id = u64_at(key, PREFIX_LEN + 17)?;
  let role_id = u64_at(key, PREFIX_LEN + 25)?;
  let node_id = u32_at(key, PREFIX_LEN + 33)?;
  Some((table_id, tenant_id, bucket, engine, db_id, role_id, node_id))
}

/// Half-open range of every engine row of one tenant inside `[begin, end)`.
#[must_use]
pub fn engine_tenant_window_range(
  table_id: i64,
  tenant_id: u64,
  begin_bucket: u64,
  end_bucket: u64,
) -> KeyRange {
  tenant_window_range(table_id, tenant_id, begin_bucket, end_bucket)
}

/// Half-open range of every tenant total row of one tenant inside `[begin, end)`.
#[must_use]
pub fn tenant_window_range(
  table_id: i64,
  tenant_id: u64,
  begin_bucket: u64,
  end_bucket: u64,
) -> KeyRange {
  let begin = tenant_prefix_with(table_id, tenant_id, 8);
  let mut end = begin.clone();
  end.extend_from_slice(&end_bucket.to_be_bytes());
  let mut begin = begin;
  begin.extend_from_slice(&begin_bucket.to_be_bytes());
  KeyRange::with_bound(
    KeyBound::Included(begin.to_vec()),
    KeyBound::Excluded(end.to_vec()),
  )
}

/// Half-open range of every row of one tenant up to but excluding `end_bucket`.
#[must_use]
pub fn tenant_retention_range(table_id: i64, tenant_id: u64, end_bucket: u64) -> KeyRange {
  tenant_window_range(table_id, tenant_id, 0, end_bucket)
}

/// Whole-table range used by cross-tenant retention sweeps.
#[must_use]
pub fn table_range(table_id: i64) -> KeyRange {
  let begin = table_prefix_with(table_id, 0);
  let mut end = KeyBuf::with_capacity(1 + ID_LEN);
  end.push(TABLE_PREFIX);
  end.extend_from_slice(&encode_i64(table_id));
  KeyRange::with_bound(
    KeyBound::Included(begin.to_vec()),
    KeyBound::Excluded(end.to_vec()),
  )
}

/// Physical table id encoded at the start of `key`.
fn table_id_of(key: &[u8]) -> Option<i64> {
  if key.len() < PREFIX_LEN || key.first().copied()? != TABLE_PREFIX {
    return None;
  }
  if key.get(1 + ID_LEN..PREFIX_LEN)? != RECORD_PREFIX_SEP {
    return None;
  }
  anydb_tuple::decode_i64(key.get(1..1 + ID_LEN)?).ok()
}

/// Reads one big-endian `u64` at `offset`.
fn u64_at(key: &[u8], offset: usize) -> Option<u64> {
  let raw: [u8; 8] = key.get(offset..offset + 8)?.try_into().ok()?;
  Some(u64::from_be_bytes(raw))
}

/// Reads one big-endian `u32` at `offset`.
fn u32_at(key: &[u8], offset: usize) -> Option<u32> {
  let raw: [u8; 4] = key.get(offset..offset + 4)?.try_into().ok()?;
  Some(u32::from_be_bytes(raw))
}
