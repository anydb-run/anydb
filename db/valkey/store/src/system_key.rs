//! Reserved tenant-level system keys and their fixed zerocopy layouts.
//!
//! These keys live beside `SYS_VALKEY_GC`, never under a user `v{tid}` prefix.
//! Each layout is a `#[repr(C)]` `Unaligned` struct, so encoding and decoding use
//! `zerocopy` instead of hand-written byte offsets.

use core::mem::size_of;

use anydb_base::{TenantId, tso_physical_ms};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::{
  Error, Result,
  key::{
    ByteRange, SYS_VALKEY_DB_DIR, SYS_VALKEY_DB_MAP, SYS_VALKEY_DB_MAP_END, SYS_VALKEY_FUNC,
    SYS_VALKEY_GC, SYS_VALKEY_GC_END, SYS_VALKEY_PUBSUB, SYS_VALKEY_PUBSUB_END, SYS_VALKEY_SCRIPT,
    gc_queue_end as key_gc_queue_end,
  },
  phys_db::{DbSpace, PhysDb},
};

/// Width of a SHA-1 script digest.
pub const SHA1_LEN: usize = 20;
/// Background retention of one pub/sub registry row.
///
/// Rows older than this are reclaimed by the same bounded GC pass that drains
/// discarded container versions, so a disconnected channel does not leak.
pub const PUBSUB_RETENTION_MS: u64 = 60_000;

/// Fixed head of one tenant script cache key.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct ScriptKeyHead {
  pub(crate) tenant_id: U64,
  pub(crate) sha1: [u8; SHA1_LEN],
  pub(crate) flush_epoch: U64,
}

/// Fixed head of one function library key.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct FuncKeyHead {
  pub(crate) tenant_id: U64,
}

/// Fixed head of one pub/sub registry key.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct PubSubKeyHead {
  pub(crate) tenant_id: U64,
  pub(crate) is_shard: u8,
}

/// Fixed tail carrying the timestamp or sequence of one pub/sub entry.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct PubSubKeyTail {
  pub(crate) ts_seq: U64,
}

/// Fixed key of one logical-to-physical database map entry.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct DbMapKey {
  pub(crate) tenant_id: U64,
  pub(crate) logical_db_id: U64,
}

/// Fixed value of one logical-to-physical database map entry.
///
/// The v1 layout starts with `format_ver` and ends with `flags`, so a binding
/// records whether the physical range it names ever rotated and can therefore
/// own external rows. A later format may never reinterpret these two bytes.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct DbMapValue {
  pub(crate) format_ver: u8,
  pub(crate) space: u8,
  pub(crate) phys_db_id: U64,
  pub(crate) db_epoch: U64,
  pub(crate) flags: u8,
}

/// Current on-disk format version of one `SYS_VALKEY_DB_MAP` value.
pub const DB_MAP_FORMAT_VER_V1: u8 = 1;
/// The bound physical range may own rows outside the metadata interval.
pub const DB_MAP_FLAG_HAS_EXTERNAL: u8 = 0x01;

/// Fixed tenant head shared by the zero-copy system ranges.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub struct TenantKeyHead {
  /// Owning tenant.
  pub tenant_id: U64,
}

/// Resolved physical database of one tenant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DbMapEntry {
  /// Physical database backing the logical one.
  pub phys: PhysDb,
  /// Flush epoch observed at resolution time.
  pub db_epoch: u64,
}

impl DbMapEntry {
  /// Identity mapping used when the map row is absent.
  #[inline]
  #[must_use]
  pub const fn identity(logical_db_id: u64) -> Self {
    Self {
      phys: PhysDb::identity(logical_db_id),
      db_epoch: 0,
    }
  }
}

/// Builds the `SYS_VALKEY_DB_MAP` key of one logical database.
#[must_use]
pub fn db_map_key(tenant_id: TenantId, logical_db_id: u64) -> Vec<u8> {
  let head = DbMapKey {
    tenant_id: U64::new(tenant_id.get()),
    logical_db_id: U64::new(logical_db_id),
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_DB_MAP.len() + size_of::<DbMapKey>());
  out.extend_from_slice(SYS_VALKEY_DB_MAP);
  out.extend_from_slice(head.as_bytes());
  out
}

/// Builds the tenant directory epoch key of the logical database map.
///
/// The key lives beside the `SYS_VALKEY_DB_MAP` rows under its own reserved
/// prefix, so every raw map scan keeps decoding only fixed logical map keys.
/// First registration of a non-zero database and `FLUSHALL` both increment the
/// same key, so an optimistic transaction that scans the directory conflicts
/// with a concurrent first registration instead of letting the new database
/// escape the flush.
#[must_use]
pub fn db_dir_key(tenant_id: TenantId) -> Vec<u8> {
  let head = TenantKeyHead {
    tenant_id: U64::new(tenant_id.get()),
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_DB_DIR.len() + size_of::<TenantKeyHead>());
  out.extend_from_slice(SYS_VALKEY_DB_DIR);
  out.extend_from_slice(head.as_bytes());
  out
}

/// Encoded width of one tenant directory epoch value.
pub const DB_DIR_VALUE_LEN: usize = size_of::<U64>();

/// Encodes one tenant directory epoch.
#[must_use]
pub fn db_dir_encode(epoch: u64) -> [u8; DB_DIR_VALUE_LEN] {
  let value = U64::new(epoch);
  let mut out = [0_u8; DB_DIR_VALUE_LEN];
  out.copy_from_slice(value.as_bytes());
  out
}

/// Decodes one tenant directory epoch; a missing row is epoch zero.
pub fn db_dir_decode(raw: Option<&[u8]>) -> Result<u64> {
  let Some(raw) = raw else {
    return Ok(0);
  };
  let value = U64::read_from_bytes(raw).map_err(|_| Error::CorruptMeta)?;
  Ok(value.get())
}

/// Encoded width of one `SYS_VALKEY_DB_MAP` value.
pub const DB_MAP_VALUE_LEN: usize = size_of::<DbMapValue>();

/// Encodes the value of one `SYS_VALKEY_DB_MAP` row.
#[must_use]
pub fn db_map_encode(entry: DbMapEntry) -> [u8; DB_MAP_VALUE_LEN] {
  let value = DbMapValue {
    format_ver: DB_MAP_FORMAT_VER_V1,
    space: entry.phys.space().tag(),
    phys_db_id: U64::new(entry.phys.id()),
    db_epoch: U64::new(entry.db_epoch),
    flags: if entry.db_epoch == 0 {
      0
    } else {
      DB_MAP_FLAG_HAS_EXTERNAL
    },
  };
  let mut out = [0_u8; DB_MAP_VALUE_LEN];
  out.copy_from_slice(value.as_bytes());
  out
}

/// Decodes one `SYS_VALKEY_DB_MAP` value.
///
/// A missing row means the tenant never moved the database, so the identity
/// mapping applies. A present row that is not exactly one fixed record is
/// corrupt and must fail instead of silently reverting to identity.
pub fn db_map_decode(logical_db_id: u64, raw: Option<&[u8]>) -> Result<DbMapEntry> {
  let Some(raw) = raw else {
    return Ok(DbMapEntry::identity(logical_db_id));
  };
  let value = DbMapValue::read_from_bytes(raw).map_err(|_| Error::CorruptMeta)?;
  if value.format_ver != DB_MAP_FORMAT_VER_V1 {
    return Err(Error::CorruptMeta);
  }
  if (value.flags & DB_MAP_FLAG_HAS_EXTERNAL != 0) != (value.db_epoch.get() != 0) {
    return Err(Error::CorruptMeta);
  }
  let space = DbSpace::from_tag(value.space).ok_or(Error::CorruptMeta)?;
  let phys = match space {
    DbSpace::Identity => PhysDb::identity(value.phys_db_id.get()),
    DbSpace::Rotation => PhysDb::rotation(value.phys_db_id.get()),
  };
  Ok(DbMapEntry {
    phys,
    db_epoch: value.db_epoch.get(),
  })
}

/// Inclusive prefix and exclusive end of every `SYS_VALKEY_DB_MAP` row of one
/// tenant.
#[must_use]
pub fn db_map_tenant_range(tenant_id: TenantId) -> ByteRange {
  system_tenant_range(SYS_VALKEY_DB_MAP, SYS_VALKEY_DB_MAP_END, tenant_id)
}

/// Inclusive prefix and exclusive end of every GC queue row of one tenant.
#[must_use]
pub fn gc_tenant_range(tenant_id: TenantId) -> ByteRange {
  system_tenant_range(SYS_VALKEY_GC, SYS_VALKEY_GC_END, tenant_id)
}

/// Builds the exclusive end of one tenant/database GC queue.
#[must_use]
pub fn gc_queue_end(tenant_id: TenantId, phys: PhysDb) -> Vec<u8> {
  key_gc_queue_end(tenant_id, phys)
}

/// Builds one tenant-scoped system range without manual byte concatenation.
fn system_tenant_range(prefix: &[u8], end: &[u8], tenant_id: TenantId) -> ByteRange {
  let head = TenantKeyHead {
    tenant_id: U64::new(tenant_id.get()),
  };
  let mut begin = Vec::with_capacity(prefix.len() + size_of::<TenantKeyHead>());
  begin.extend_from_slice(prefix);
  begin.extend_from_slice(head.as_bytes());
  let end = if tenant_id.get() == u64::MAX {
    end.to_vec()
  } else {
    let head = TenantKeyHead {
      tenant_id: U64::new(tenant_id.get() + 1),
    };
    let mut out = Vec::with_capacity(prefix.len() + size_of::<TenantKeyHead>());
    out.extend_from_slice(prefix);
    out.extend_from_slice(head.as_bytes());
    out
  };
  (begin, end)
}

/// Builds the key of one tenant script cache entry.
#[must_use]
pub fn script_key(tenant_id: TenantId, sha1: &[u8; SHA1_LEN], flush_epoch: u64) -> Vec<u8> {
  let head = ScriptKeyHead {
    tenant_id: U64::new(tenant_id.get()),
    sha1: *sha1,
    flush_epoch: U64::new(flush_epoch),
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_SCRIPT.len() + size_of::<ScriptKeyHead>());
  out.extend_from_slice(SYS_VALKEY_SCRIPT);
  out.extend_from_slice(head.as_bytes());
  out
}

/// Builds the key of one tenant function library.
#[must_use]
pub fn func_key(tenant_id: TenantId, lib_name: &[u8]) -> Vec<u8> {
  let head = FuncKeyHead {
    tenant_id: U64::new(tenant_id.get()),
  };
  let mut out =
    Vec::with_capacity(SYS_VALKEY_FUNC.len() + size_of::<FuncKeyHead>() + lib_name.len());
  out.extend_from_slice(SYS_VALKEY_FUNC);
  out.extend_from_slice(head.as_bytes());
  out.extend_from_slice(lib_name);
  out
}

/// Builds the inclusive prefix of one tenant function library.
#[must_use]
pub fn func_prefix(tenant_id: TenantId) -> Vec<u8> {
  func_key(tenant_id, b"")
}

/// Builds one pub/sub registry key ordered by channel and timestamp.
#[must_use]
pub fn pubsub_key(tenant_id: TenantId, is_shard: bool, channel: &[u8], ts_seq: u64) -> Vec<u8> {
  let head = PubSubKeyHead {
    tenant_id: U64::new(tenant_id.get()),
    is_shard: u8::from(is_shard),
  };
  let tail = PubSubKeyTail {
    ts_seq: U64::new(ts_seq),
  };
  let mut out = Vec::with_capacity(
    SYS_VALKEY_PUBSUB.len()
      + size_of::<PubSubKeyHead>()
      + channel.len()
      + size_of::<PubSubKeyTail>(),
  );
  out.extend_from_slice(SYS_VALKEY_PUBSUB);
  out.extend_from_slice(head.as_bytes());
  out.extend_from_slice(channel);
  out.extend_from_slice(tail.as_bytes());
  out
}

/// Whether one pub/sub registry row is older than the retention window.
///
/// The registry key carries the raw PD TSO (`physical << 18 | logical`), not a
/// local wall clock, so the retention deadline is derived from its physical
/// milliseconds. A high-frequency publisher therefore never shifts the
/// physical clock and cannot starve the GC pass.
#[inline]
#[must_use]
pub fn pubsub_expired(ts_seq: u64, now_ms: u64) -> bool {
  now_ms.saturating_sub(tso_physical_ms(ts_seq)) >= PUBSUB_RETENTION_MS
}

/// Inclusive prefix of every pub/sub row of one tenant.
#[must_use]
pub fn pubsub_prefix(tenant_id: TenantId) -> Vec<u8> {
  let head = TenantKeyHead {
    tenant_id: U64::new(tenant_id.get()),
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_PUBSUB.len() + size_of::<TenantKeyHead>());
  out.extend_from_slice(SYS_VALKEY_PUBSUB);
  out.extend_from_slice(head.as_bytes());
  out
}

/// Exclusive end of every pub/sub row of one tenant.
#[must_use]
pub fn pubsub_end(tenant_id: TenantId) -> Vec<u8> {
  if tenant_id.get() == u64::MAX {
    return SYS_VALKEY_PUBSUB_END.to_vec();
  }
  pubsub_prefix(TenantId::new(tenant_id.get() + 1))
}

/// Decoded `(tenant, is_shard, channel, timestamp)` of one pub/sub key.
pub type PubSubKeyParts<'a> = (TenantId, bool, &'a [u8], u64);

/// Decodes one pub/sub key.
///
/// The fixed big-endian head and tail are decoded with `zerocopy`, so no caller
/// repeats the channel boundaries by hand.
#[must_use]
pub fn parse_pubsub_key(key: &[u8]) -> Option<PubSubKeyParts<'_>> {
  let raw = key.strip_prefix(SYS_VALKEY_PUBSUB)?;
  let head_len = size_of::<PubSubKeyHead>();
  let tail_len = size_of::<PubSubKeyTail>();
  if raw.len() < head_len.saturating_add(tail_len) {
    return None;
  }
  let (head_raw, rest) = raw.split_at(head_len);
  let head = PubSubKeyHead::ref_from_bytes(head_raw).ok()?;
  if head.is_shard > 1 {
    return None;
  }
  let channel_end = rest.len().checked_sub(tail_len)?;
  let (channel, tail_raw) = rest.split_at(channel_end);
  let tail = PubSubKeyTail::ref_from_bytes(tail_raw).ok()?;
  Some((
    TenantId::new(head.tenant_id.get()),
    head.is_shard == 1,
    channel,
    tail.ts_seq.get(),
  ))
}

/// Decoded `(tenant, logical database)` of one `SYS_VALKEY_DB_MAP` key.
#[must_use]
pub fn parse_db_map_key(key: &[u8]) -> Option<(TenantId, u64)> {
  let raw = key.strip_prefix(SYS_VALKEY_DB_MAP)?;
  let head = DbMapKey::ref_from_bytes(raw).ok()?;
  Some((
    TenantId::new(head.tenant_id.get()),
    head.logical_db_id.get(),
  ))
}

/// Tenant carried by one fixed-prefix system key.
///
/// Every `SYS_VALKEY_{FUNC,SCRIPT,...}` key starts with the prefix followed by
/// an eight-byte big-endian tenant id, so a CDC consumer can scope an
/// invalidation without repeating the offset.
#[must_use]
pub fn system_key_tenant(prefix: &[u8], key: &[u8]) -> Option<TenantId> {
  let raw = key.strip_prefix(prefix)?;
  let (head, _) = U64::ref_from_prefix(raw).ok()?;
  Some(TenantId::new(head.get()))
}

/// Timestamp or sequence carried by one pub/sub registry key.
#[must_use]
pub fn pubsub_key_ts(key: &[u8]) -> Option<u64> {
  let raw = key.strip_prefix(SYS_VALKEY_PUBSUB)?;
  if raw.len() < size_of::<PubSubKeyHead>() + size_of::<PubSubKeyTail>() {
    return None;
  }
  let tail = raw.get(raw.len() - size_of::<PubSubKeyTail>()..)?;
  let (tail, _) = PubSubKeyTail::ref_from_prefix(tail).ok()?;
  Some(tail.ts_seq.get())
}
