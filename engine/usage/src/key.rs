//! Logical key layout of engine-local and `<prefix>_sys` usage buckets.
//!
//! Every row follows `b't' || encode_i64(table_id) || b"_r"` and then fixed
//! big-endian identifiers. The table prefix and the whole-table range come from
//! [`anydb_catalog`], so this module never re-derives a bound: the old local
//! builder produced an inverted `begin > end` interval that scanned nothing.
//!
//! - engine row: `(tenant, bucket, engine, db, role, node)`;
//! - tenant row: `(tenant, bucket, node)`;
//! - flush sequence row: `(target, node, boot_epoch)`.
//!
//! Every row leads with the tenant or node so a billing window, a retention
//! sweep and an idempotency lookup stay one contiguous TiKV range.

use core::mem::size_of;

use anydb_base::{EngineKind, KeyBound, KeyRange};
use anydb_catalog::table_id_of;
use anydb_tuple::{ID_LEN, KeyBuf, PREFIX_LEN, RECORD_PREFIX_SEP, push_record_prefix};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::bucket::{UsageKey, UsageTarget};

/// Hourly buckets in one engine keyspace `<prefix>_<engine>`.
pub const SYS_USAGE_ENGINE_HOURLY: i64 = 192;
/// Daily buckets in one engine keyspace `<prefix>_<engine>`.
pub const SYS_USAGE_ENGINE_DAILY: i64 = 193;
/// Hourly tenant total in `<prefix>_sys`.
pub const SYS_USAGE_TENANT_HOURLY: i64 = 194;
/// Daily tenant total in `<prefix>_sys`.
pub const SYS_USAGE_TENANT_DAILY: i64 = 195;
/// Committed idempotency sequence of one `(target, node, boot_epoch)`.
pub const SYS_USAGE_FLUSH_SEQ: i64 = 196;

/// Engine row tail width: tenant, bucket, engine tag, db, role and node.
const ENGINE_TAIL_LEN: usize = 8 + 8 + 1 + 8 + 8 + 8;
/// Tenant row tail width: tenant, bucket and node.
const TENANT_TAIL_LEN: usize = 8 + 8 + 8;
/// Flush sequence row tail width: target tag, node and boot epoch.
const FLUSH_TAIL_LEN: usize = 1 + 8 + 8;

/// Fixed big-endian tail of one engine bucket row.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct EngineTail {
  tenant_id: U64,
  bucket: U64,
  engine: u8,
  db_id: U64,
  role_id: U64,
  node_id: U64,
}

const _: () = assert!(size_of::<EngineTail>() == ENGINE_TAIL_LEN);

/// Fixed big-endian tail of one tenant total row.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct TenantTail {
  tenant_id: U64,
  bucket: U64,
  node_id: U64,
}

const _: () = assert!(size_of::<TenantTail>() == TENANT_TAIL_LEN);

/// Fixed big-endian tail of one flush sequence row.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct FlushTail {
  target: u8,
  node_id: U64,
  boot_epoch: U64,
}

const _: () = assert!(size_of::<FlushTail>() == FLUSH_TAIL_LEN);

/// Exact length of one engine row key.
const ENGINE_KEY_LEN: usize = PREFIX_LEN + ENGINE_TAIL_LEN;
/// Exact length of one tenant row key.
const TENANT_KEY_LEN: usize = PREFIX_LEN + TENANT_TAIL_LEN;

/// Builds one record prefix with exact tail capacity.
///
/// The prefix is written directly into the inline key buffer, so no temporary
/// heap vector is allocated for the common engine and tenant key widths.
fn prefix_with(table_id: i64, tail_len: usize) -> KeyBuf {
  let mut out = KeyBuf::with_capacity(PREFIX_LEN + tail_len);
  push_record_prefix(&mut out, table_id);
  out
}

/// Prefix of one table with a tenant id after it.
fn tenant_prefix_with(table_id: i64, tenant_id: u64, tail_len: usize) -> KeyBuf {
  let mut out = prefix_with(table_id, ID_LEN + tail_len);
  out.extend_from_slice(U64::new(tenant_id).as_bytes());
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
  let mut out = prefix_with(table_id, ENGINE_TAIL_LEN);
  out.extend_from_slice(
    EngineTail {
      tenant_id: U64::new(key.tenant_id),
      bucket: U64::new(bucket),
      engine: key.engine as u8,
      db_id: U64::new(key.db_id),
      role_id: U64::new(key.role_id),
      node_id: U64::new(key.node_id),
    }
    .as_bytes(),
  );
  out
}

/// Key of one cross-engine tenant hourly total.
///
/// The engine, database and role are aggregated away: the tenant total is the
/// documented three-tuple `(tenant_id, bucket, node_id)`.
#[must_use]
pub fn tenant_hourly_key(tenant_id: u64, bucket_hour: u64, node_id: u64) -> KeyBuf {
  tenant_key(SYS_USAGE_TENANT_HOURLY, tenant_id, bucket_hour, node_id)
}

/// Key of one cross-engine tenant daily total.
#[must_use]
pub fn tenant_daily_key(tenant_id: u64, bucket_day: u64, node_id: u64) -> KeyBuf {
  tenant_key(SYS_USAGE_TENANT_DAILY, tenant_id, bucket_day, node_id)
}

/// Key of one tenant total bucket of `table_id`.
fn tenant_key(table_id: i64, tenant_id: u64, bucket: u64, node_id: u64) -> KeyBuf {
  let mut out = prefix_with(table_id, TENANT_TAIL_LEN);
  out.extend_from_slice(
    TenantTail {
      tenant_id: U64::new(tenant_id),
      bucket: U64::new(bucket),
      node_id: U64::new(node_id),
    }
    .as_bytes(),
  );
  out
}

/// Discriminant byte of one flush target inside the shared sequence key.
#[inline]
const fn target_tag(target: UsageTarget) -> u8 {
  match target {
    UsageTarget::Sys => 0,
    UsageTarget::Engine(engine) => (engine as u8).saturating_add(1),
  }
}

/// Key of the committed idempotency sequence of one `(target, node, boot_epoch)`.
///
/// The target discriminant keeps `Sys` and every engine namespace separate when
/// a deployment routes both through the same backend, so committing one target
/// never advances the sequence observed by another.
#[must_use]
pub fn flush_seq_key(target: UsageTarget, node_id: u64, boot_epoch: u64) -> KeyBuf {
  let mut out = prefix_with(SYS_USAGE_FLUSH_SEQ, FLUSH_TAIL_LEN);
  out.extend_from_slice(
    FlushTail {
      target: target_tag(target),
      node_id: U64::new(node_id),
      boot_epoch: U64::new(boot_epoch),
    }
    .as_bytes(),
  );
  out
}

/// Decodes the table id, identity and bucket of one engine row key.
#[must_use]
pub fn decode_engine_key(key: &[u8]) -> Option<(i64, UsageKey, u64)> {
  if key.len() != ENGINE_KEY_LEN {
    return None;
  }
  let table_id = record_table_id(key)?;
  if !matches!(table_id, SYS_USAGE_ENGINE_HOURLY | SYS_USAGE_ENGINE_DAILY) {
    return None;
  }
  let tail = EngineTail::ref_from_bytes(key.get(PREFIX_LEN..)?).ok()?;
  let engine = EngineKind::from_tag(tail.engine)?;
  Some((
    table_id,
    UsageKey {
      engine,
      node_id: tail.node_id.get(),
      tenant_id: tail.tenant_id.get(),
      db_id: tail.db_id.get(),
      role_id: tail.role_id.get(),
    },
    tail.bucket.get(),
  ))
}

/// Parsed identity of one tenant total key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TenantKeyPart {
  /// Table that owns the row.
  pub table_id: i64,
  /// Tenant identifier.
  pub tenant_id: u64,
  /// Bucket identifier, hourly or daily.
  pub bucket: u64,
  /// Cluster node identifier.
  pub node_id: u64,
}

/// Decodes the identity of one tenant total key.
#[must_use]
pub fn decode_tenant_key(key: &[u8]) -> Option<TenantKeyPart> {
  if key.len() != TENANT_KEY_LEN {
    return None;
  }
  let table_id = record_table_id(key)?;
  if !matches!(table_id, SYS_USAGE_TENANT_HOURLY | SYS_USAGE_TENANT_DAILY) {
    return None;
  }
  let tail = TenantTail::ref_from_bytes(key.get(PREFIX_LEN..)?).ok()?;
  Some(TenantKeyPart {
    table_id,
    tenant_id: tail.tenant_id.get(),
    bucket: tail.bucket.get(),
    node_id: tail.node_id.get(),
  })
}

/// Half-open range of every tenant row of one tenant inside `[begin, end)`.
#[must_use]
pub fn tenant_window_range(
  table_id: i64,
  tenant_id: u64,
  begin_bucket: u64,
  end_bucket: u64,
) -> KeyRange {
  let prefix = tenant_prefix_with(table_id, tenant_id, 8);
  let mut begin = prefix.clone();
  begin.extend_from_slice(U64::new(begin_bucket).as_bytes());
  let mut end = prefix;
  end.extend_from_slice(U64::new(end_bucket).as_bytes());
  KeyRange::with_bound(
    KeyBound::Included(begin.to_vec()),
    KeyBound::Excluded(end.to_vec()),
  )
}

/// Half-open range of every tenant row up to but excluding `end_bucket`.
#[must_use]
pub fn tenant_retention_range(table_id: i64, tenant_id: u64, end_bucket: u64) -> KeyRange {
  tenant_window_range(table_id, tenant_id, 0, end_bucket)
}

/// Whole-table range used by cross-tenant retention sweeps.
#[must_use]
pub fn table_range(table_id: i64) -> KeyRange {
  anydb_catalog::table_range(table_id)
}

/// Physical table id encoded at the start of `key`, with the `_r` separator.
fn record_table_id(key: &[u8]) -> Option<i64> {
  if key.get(1 + ID_LEN..PREFIX_LEN)? != RECORD_PREFIX_SEP {
    return None;
  }
  table_id_of(key)
}
