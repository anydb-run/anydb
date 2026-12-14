//! Logical key layout of engine-local and `<prefix>_sys` usage buckets.
//!
//! Every row follows `b't' || encode_i64(table_id) || b"_r"` and then fixed
//! big-endian identifiers. The table prefix and the whole-table range come from
//! [`anydb_catalog`], so this module never re-derives a bound: the old local
//! builder produced an inverted `begin > end` interval that scanned nothing.
//!
//! - engine row: `(tenant, bucket, engine, db, role, node)`;
//! - tenant row: `(tenant, bucket, node)`;
//! - active directory row: `(shard, bucket, tenant)`;
//! - flush sequence row: `(shard, target, node)`.
//!
//! Every row leads with the tenant or node so a billing window, a retention
//! sweep and an idempotency lookup stay one contiguous TiKV range.

use core::mem::size_of;

use anydb_base::{EngineKind, KeyBound, KeyRange, splitmix64};
use anydb_catalog::{ZONE_USAGE_BEGIN, ZONE_USAGE_END, table_id_of};
use anydb_tuple::{ID_LEN, KeyBuf, PREFIX_LEN, RECORD_PREFIX_SEP, push_record_prefix};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::{
  bucket::{UsageKey, UsageTarget},
  error::{Error, Result},
};

/// Hourly buckets in one engine keyspace `<prefix>_<engine>`.
pub const SYS_USAGE_ENGINE_HOURLY: i64 = 192;
/// Daily buckets in one engine keyspace `<prefix>_<engine>`.
pub const SYS_USAGE_ENGINE_DAILY: i64 = 193;
/// Hourly tenant total in `<prefix>_sys`.
pub const SYS_USAGE_TENANT_HOURLY: i64 = 194;
/// Daily tenant total in `<prefix>_sys`.
pub const SYS_USAGE_TENANT_DAILY: i64 = 195;
/// Committed idempotency state of one `(target, node)` writer.
pub const SYS_USAGE_FLUSH_SEQ: i64 = 196;
/// Lightweight per-hour activity directory that bounds time-range sweeps.
pub const SYS_USAGE_ACTIVE_BUCKET: i64 = 197;
/// Number of shards that spread the tenant hash of the activity directory.
pub const ACTIVE_SHARD_CNT: usize = 16;

const _: () = assert!(SYS_USAGE_ENGINE_HOURLY >= ZONE_USAGE_BEGIN);
const _: () = assert!(SYS_USAGE_ENGINE_DAILY >= ZONE_USAGE_BEGIN);
const _: () = assert!(SYS_USAGE_TENANT_HOURLY >= ZONE_USAGE_BEGIN);
const _: () = assert!(SYS_USAGE_TENANT_DAILY >= ZONE_USAGE_BEGIN);
const _: () = assert!(SYS_USAGE_FLUSH_SEQ >= ZONE_USAGE_BEGIN);
const _: () = assert!(SYS_USAGE_ACTIVE_BUCKET >= ZONE_USAGE_BEGIN);
const _: () = assert!(SYS_USAGE_ENGINE_HOURLY < ZONE_USAGE_END);
const _: () = assert!(SYS_USAGE_ENGINE_DAILY < ZONE_USAGE_END);
const _: () = assert!(SYS_USAGE_TENANT_HOURLY < ZONE_USAGE_END);
const _: () = assert!(SYS_USAGE_TENANT_DAILY < ZONE_USAGE_END);
const _: () = assert!(SYS_USAGE_FLUSH_SEQ < ZONE_USAGE_END);
const _: () = assert!(SYS_USAGE_ACTIVE_BUCKET < ZONE_USAGE_END);

/// Engine row tail width: tenant, bucket, engine tag, db, role and node.
const ENGINE_TAIL_LEN: usize = 8 + 8 + 1 + 8 + 8 + 8;
/// Tenant row tail width: tenant, bucket and node.
const TENANT_TAIL_LEN: usize = 8 + 8 + 8;
/// Active directory row tail width: shard, bucket and tenant.
const ACTIVE_TAIL_LEN: usize = 1 + 8 + 8;
/// Flush sequence row tail width: shard, target tag and node.
const FLUSH_TAIL_LEN: usize = 1 + 1 + 8;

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

/// Fixed big-endian tail of one active directory row.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct ActiveTail {
  shard: u8,
  bucket: U64,
  tenant_id: U64,
}

const _: () = assert!(size_of::<ActiveTail>() == ACTIVE_TAIL_LEN);

/// Fixed big-endian tail of one flush sequence row.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct FlushTail {
  shard: u8,
  target: u8,
  node_id: U64,
}

const _: () = assert!(size_of::<FlushTail>() == FLUSH_TAIL_LEN);

/// Exact length of one engine row key.
const ENGINE_KEY_LEN: usize = PREFIX_LEN + ENGINE_TAIL_LEN;
/// Exact length of one tenant row key.
const TENANT_KEY_LEN: usize = PREFIX_LEN + TENANT_TAIL_LEN;
/// Exact length of one active directory key.
const ACTIVE_KEY_LEN: usize = PREFIX_LEN + ACTIVE_TAIL_LEN;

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

/// Shard of one tenant in the activity directory.
///
/// A four-bit hash keeps the directory in sixteen contiguous key ranges, so a
/// time sweep reads at most sixteen cursors regardless of the tenant count.
#[inline]
#[must_use]
pub const fn active_shard(tenant_id: u64) -> u8 {
  (splitmix64(tenant_id) & (ACTIVE_SHARD_CNT as u64 - 1)) as u8
}

/// Key of one tenant activity marker in one hourly bucket.
#[must_use]
pub fn active_bucket_key(tenant_id: u64, bucket_hour: u64) -> KeyBuf {
  let mut out = prefix_with(SYS_USAGE_ACTIVE_BUCKET, ACTIVE_TAIL_LEN);
  out.extend_from_slice(
    ActiveTail {
      shard: active_shard(tenant_id),
      bucket: U64::new(bucket_hour),
      tenant_id: U64::new(tenant_id),
    }
    .as_bytes(),
  );
  out
}

/// Decodes the tenant and hourly bucket of one activity marker key.
#[must_use]
pub fn decode_active_key(key: &[u8]) -> Option<(u64, u64)> {
  if key.len() != ACTIVE_KEY_LEN || record_table_id(key)? != SYS_USAGE_ACTIVE_BUCKET {
    return None;
  }
  let Ok(tail) = ActiveTail::ref_from_bytes(key.get(PREFIX_LEN..)?) else {
    return None;
  };
  (tail.shard == active_shard(tail.tenant_id.get()))
    .then_some((tail.tenant_id.get(), tail.bucket.get()))
}

/// Half-open range of one shard between two hourly buckets.
#[must_use]
pub fn active_shard_range(shard: u8, begin_bucket: u64, end_bucket: u64) -> KeyRange {
  let mut prefix = prefix_with(SYS_USAGE_ACTIVE_BUCKET, 1 + 8);
  prefix.push(shard);
  let mut begin = prefix.clone();
  begin.extend_from_slice(U64::new(begin_bucket).as_bytes());
  let mut end = prefix;
  end.extend_from_slice(U64::new(end_bucket).as_bytes());
  KeyRange::with_bound(
    KeyBound::Included(begin.to_vec()),
    KeyBound::Excluded(end.to_vec()),
  )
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
pub fn flush_seq_key(target: UsageTarget, node_id: u64) -> KeyBuf {
  let mut out = prefix_with(SYS_USAGE_FLUSH_SEQ, FLUSH_TAIL_LEN);
  out.extend_from_slice(
    FlushTail {
      shard: flush_shard(target, node_id),
      target: target_tag(target),
      node_id: U64::new(node_id),
    }
    .as_bytes(),
  );
  out
}

/// Shard of one `(target, node)` writer to spread the sequence rows.
#[inline]
#[must_use]
pub const fn flush_shard(target: UsageTarget, node_id: u64) -> u8 {
  let tag = match target {
    UsageTarget::Sys => 0_u64,
    UsageTarget::Engine(engine) => engine as u64 + 1,
  };
  (splitmix64(node_id ^ tag) & (ACTIVE_SHARD_CNT as u64 - 1)) as u8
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
  let Ok(tail) = EngineTail::ref_from_bytes(key.get(PREFIX_LEN..)?) else {
    return None;
  };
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
  let Ok(tail) = TenantTail::ref_from_bytes(key.get(PREFIX_LEN..)?) else {
    return None;
  };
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

/// Fixed prefix width of one flush state value: boot epoch and sequence.
pub const FLUSH_STATE_HEADER_LEN: usize = 8 + 8 + 4;

/// Committed idempotency state of one `(target, node)` writer.
///
/// The value lives in a single fixed key, so a restart overwrites the previous
/// boot epoch instead of leaking one row per boot. `chunk_mask` records which
/// chunks of `seq` already committed, letting a partial retry resume without
/// replaying a chunk twice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlushState {
  /// Epoch of the process that wrote this state.
  pub boot_epoch: u64,
  /// Sequence of the batch described by `chunk_mask`.
  pub seq: u64,
  /// Chunk count of that batch.
  pub chunk_cnt: u32,
  /// One bit per committed chunk, little-endian within each byte.
  pub chunk_mask: Vec<u8>,
}

impl FlushState {
  /// Builds an empty mask for one batch.
  #[must_use]
  pub fn new(boot_epoch: u64, seq: u64, chunk_cnt: u32) -> Self {
    Self {
      boot_epoch,
      seq,
      chunk_cnt,
      chunk_mask: vec![0; Self::mask_len(chunk_cnt)],
    }
  }

  /// Number of mask bytes needed for `chunk_cnt` chunks.
  #[inline]
  #[must_use]
  pub const fn mask_len(chunk_cnt: u32) -> usize {
    (chunk_cnt as usize).div_ceil(8)
  }

  /// Whether chunk `chunk_idx` of this exact batch already committed.
  #[inline]
  #[must_use]
  pub fn is_done(&self, seq: u64, chunk_idx: u32) -> bool {
    self.seq == seq
      && (chunk_idx as usize) < self.chunk_cnt as usize
      && self
        .chunk_mask
        .get(chunk_idx as usize / 8)
        .is_some_and(|byte| byte & (1 << (chunk_idx % 8)) != 0)
  }

  /// Marks one chunk of this batch committed.
  #[inline]
  pub fn mark(&mut self, chunk_idx: u32) {
    if let Some(byte) = self.chunk_mask.get_mut(chunk_idx as usize / 8) {
      *byte |= 1 << (chunk_idx % 8);
    }
  }

  /// Encodes this state as `boot_epoch || seq || chunk_cnt || chunk_mask`.
  #[must_use]
  pub fn encode(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(FLUSH_STATE_HEADER_LEN + self.chunk_mask.len());
    out.extend_from_slice(&self.boot_epoch.to_be_bytes());
    out.extend_from_slice(&self.seq.to_be_bytes());
    out.extend_from_slice(&self.chunk_cnt.to_be_bytes());
    out.extend_from_slice(&self.chunk_mask);
    out
  }
}

/// Decodes one flush state value.
///
/// # Errors
///
/// Returns [`Error::CorruptValue`] for a truncated header or a mask width that
/// does not match the declared chunk count.
pub fn decode_flush_state(raw: &[u8]) -> Result<FlushState> {
  let mut boot = [0_u8; 8];
  let mut seq = [0_u8; 8];
  let mut cnt = [0_u8; 4];
  boot.copy_from_slice(raw.get(..8).ok_or(Error::CorruptValue)?);
  seq.copy_from_slice(raw.get(8..16).ok_or(Error::CorruptValue)?);
  cnt.copy_from_slice(raw.get(16..20).ok_or(Error::CorruptValue)?);
  let chunk_cnt = u32::from_be_bytes(cnt);
  let chunk_mask = raw
    .get(FLUSH_STATE_HEADER_LEN..)
    .ok_or(Error::CorruptValue)?;
  if chunk_mask.len() != FlushState::mask_len(chunk_cnt) {
    return Err(Error::CorruptValue);
  }
  Ok(FlushState {
    boot_epoch: u64::from_be_bytes(boot),
    seq: u64::from_be_bytes(seq),
    chunk_cnt,
    chunk_mask: chunk_mask.to_vec(),
  })
}
