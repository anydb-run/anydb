//! Versioned physical key layout shared by every Valkey container.
//!
//! The version precedes the sub-key tag so all external rows of one container
//! fall inside the contiguous `[V{ver}, V{ver + 1})` interval that lazy GC
//! destroys in one pass. Metadata rows of one database share the `M...N`
//! interval, and the GC queue lives in its own `SYS_VALKEY_GC` namespace that
//! user keys can never reach.

use anydb_base::{DatabaseId, TenantId};
use ihash::hash64;
use zerocopy::{
  FromBytes, Immutable, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

/// Meta key tag.
pub(crate) const META_TAG: u8 = b'M';
/// Exclusive end tag of the metadata interval.
pub(crate) const META_END_TAG: u8 = b'N';
/// Versioned sub-key tag.
pub(crate) const VERSION_TAG: u8 = b'V';
/// Exclusive end tag of the final version.
pub(crate) const VERSION_END_TAG: u8 = b'W';
/// End tag of the data sub-key family.
pub(crate) const DATA_END_TAG: u8 = b'E';
/// End tag of the secondary index sub-key family.
pub(crate) const INDEX_END_TAG: u8 = b'J';
/// Leading byte of every Valkey logical user key.
pub(crate) const PREFIX: u8 = b'v';
/// Width of the key hash embedded in a meta key.
pub const KEY_HASH_LEN: usize = 8;
/// Canonical type name reported by `TYPE` for JSON documents.
pub const JSON_TYPE_NAME: &str = "ReJSON-RL";

/// Logical half-open range bounds.
pub type ByteRange = (Vec<u8>, Vec<u8>);

/// Key/value pair exchanged by multi-key string commands.
pub type KeyValue = (Vec<u8>, Vec<u8>);

/// Largest member count still stored inline in the metadata row.
pub const INLINE_MAX_ITEMS: usize = 64;
/// Largest byte count of an inline container payload.
///
/// A string up to this size lives entirely inside the metadata row, so `GET`
/// costs one `Get`; larger values fan out into [`STRING_CHUNK_BYTES`] rows.
pub const INLINE_MAX_BYTES: usize = STRING_CHUNK_BYTES;
/// Largest byte count of an inline hash, set or sorted-set payload.
///
/// These containers stay compact on the metadata row even though a plain
/// string may use the full [`INLINE_MAX_BYTES`] budget.
pub const CONTAINER_INLINE_MAX_BYTES: usize = 256;
/// Size of one external string chunk.
pub const STRING_CHUNK_BYTES: usize = 65_536;

/// Encoding tag of a list stored inline in its metadata row.
pub const LIST_ENC_INLINE: u8 = 0;
/// Encoding tag of a list stored in versioned chunk rows.
pub const LIST_ENC_CHUNKED: u8 = 1;
/// Encoding tag of a list served by the lock-free AutoID append path.
pub const LIST_ENC_AUTOID: u8 = 2;
/// Length mode of a list whose length lives in the 64 counter shards.
pub const LIST_LEN_MODE_SHARDED: u8 = 1;
/// Largest string accepted by the engine, matching the RESP bulk limit.
pub const STRING_MAX_BYTES: usize = 512 * 1024 * 1024;
/// Number of hot-counter shards per container.
pub const COUNTER_SHARD_CNT: u8 = 64;

/// Dedicated lazy GC queue prefix, disjoint from every user `v{tid}` key.
pub const SYS_VALKEY_GC: &[u8] = b"SYS_VALKEY_GC";
/// Exclusive upper bound of the GC queue prefix.
pub const SYS_VALKEY_GC_END: &[u8] = b"SYS_VALKEY_GD";

/// Container kind stored in a [`crate::ValkeyMeta`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ValkeyType {
  /// String value.
  String = 0,
  /// Hash field map.
  Hash = 1,
  /// Set member map.
  Set = 2,
  /// Sorted set.
  ZSet = 3,
  /// List.
  List = 4,
  /// Stream.
  Stream = 5,
  /// Bitmap.
  Bitmap = 6,
  /// HyperLogLog registers.
  Hll = 7,
  /// Pub/sub channel registry.
  PubSub = 9,
  /// JSON document.
  Json = 10,
}

impl ValkeyType {
  /// Wire tag persisted in the metadata header.
  #[inline]
  #[must_use]
  pub const fn tag(self) -> u8 {
    self as u8
  }

  /// Decodes a persisted tag.
  #[inline]
  #[must_use]
  pub const fn from_tag(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::String),
      1 => Some(Self::Hash),
      2 => Some(Self::Set),
      3 => Some(Self::ZSet),
      4 => Some(Self::List),
      5 => Some(Self::Stream),
      6 => Some(Self::Bitmap),
      7 => Some(Self::Hll),
      9 => Some(Self::PubSub),
      10 => Some(Self::Json),
      _ => None,
    }
  }

  /// Canonical type name reported by `TYPE` and client introspection.
  #[inline]
  #[must_use]
  pub const fn type_name(self) -> &'static str {
    match self {
      Self::String => "string",
      Self::Hash => "hash",
      Self::Set => "set",
      Self::ZSet => "zset",
      Self::List => "list",
      Self::Stream => "stream",
      Self::Bitmap => "string",
      Self::Hll => "string",
      Self::PubSub => "pubsub",
      Self::Json => JSON_TYPE_NAME,
    }
  }
}

/// Tag distinguishing the external row families of one container version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum SubTag {
  /// Primary data row.
  Data = b'D',
  /// Secondary index row.
  Index = b'I',
  /// Adaptive BCT bucket row.
  Bct = b'T',
  /// Sharded counter row.
  Counter = b'C',
  /// Stream consumer group or PEL row.
  Group = b'G',
}

impl SubTag {
  /// Persisted tag byte.
  #[inline]
  #[must_use]
  pub const fn tag(self) -> u8 {
    self as u8
  }

  /// Decodes a persisted tag byte.
  #[inline]
  #[must_use]
  pub const fn from_tag(raw: u8) -> Option<Self> {
    match raw {
      b'D' => Some(Self::Data),
      b'I' => Some(Self::Index),
      b'T' => Some(Self::Bct),
      b'C' => Some(Self::Counter),
      b'G' => Some(Self::Group),
      _ => None,
    }
  }
}

/// Deterministic 8-byte hash embedded in a meta key.
#[inline]
#[must_use]
pub fn key_hash8(key: &[u8]) -> [u8; KEY_HASH_LEN] {
  hash64(key).to_be_bytes()
}

/// Builds the `v{tid}` prefix of one tenant namespace.
#[must_use]
pub fn tenant_prefix(tenant_id: TenantId) -> Vec<u8> {
  let mut out = Vec::with_capacity(9);
  out.push(PREFIX);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out
}

/// Builds the exclusive end of one tenant namespace.
#[must_use]
pub fn tenant_end(tenant_id: TenantId) -> Vec<u8> {
  if tenant_id.get() == u64::MAX {
    return vec![PREFIX + 1];
  }
  tenant_prefix(TenantId::new(tenant_id.get() + 1))
}

#[repr(C)]
#[derive(FromBytes, Immutable, KnownLayout, Unaligned)]
struct UserDbPrefix {
  tag: u8,
  tenant_id: U64,
  db_id: U64,
}

/// Extracts the logical database identifier from one physical user key of `tenant_id`.
#[must_use]
pub fn parse_db_id_from_user_key(tenant_id: TenantId, key: &[u8]) -> Option<u64> {
  let (head, _) = UserDbPrefix::ref_from_prefix(key).ok()?;
  if head.tag != PREFIX || head.tenant_id.get() != tenant_id.get() {
    return None;
  }
  Some(head.db_id.get())
}

/// Builds the `v{tid}{did}` prefix of one database namespace.
#[must_use]
pub fn db_prefix(tenant_id: TenantId, db_id: DatabaseId) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + 16);
  out.push(PREFIX);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(&db_id.get().to_be_bytes());
  out
}

/// Builds the exclusive end of one database namespace.
///
/// The next database of the same tenant bounds the range; the last database
/// falls back to the next tenant, and the final tenant ends after `v`.
#[must_use]
pub fn db_end(tenant_id: TenantId, db_id: DatabaseId) -> Vec<u8> {
  if db_id.get() != u64::MAX {
    return db_prefix(tenant_id, DatabaseId::new(db_id.get() + 1));
  }
  if tenant_id.get() == u64::MAX {
    return vec![PREFIX + 1];
  }
  let mut out = Vec::with_capacity(9);
  out.push(PREFIX);
  out.extend_from_slice(&(tenant_id.get() + 1).to_be_bytes());
  out
}

/// Builds the inclusive start of the metadata interval of one database.
#[must_use]
pub fn meta_db_prefix(tenant_id: TenantId, db_id: DatabaseId) -> Vec<u8> {
  let mut out = db_prefix(tenant_id, db_id);
  out.push(META_TAG);
  out
}

/// Builds the exclusive end of the metadata interval of one database.
#[must_use]
pub fn meta_db_end(tenant_id: TenantId, db_id: DatabaseId) -> Vec<u8> {
  let mut out = db_prefix(tenant_id, db_id);
  out.push(META_END_TAG);
  out
}

/// Builds the inclusive start of one container version interval.
#[must_use]
pub fn version_start(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Vec<u8> {
  let mut out = db_prefix(tenant_id, db_id);
  out.push(VERSION_TAG);
  out.extend_from_slice(&version.to_be_bytes());
  out
}

/// Builds the exclusive end of one container version interval.
#[must_use]
pub fn version_end(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Vec<u8> {
  let mut out = db_prefix(tenant_id, db_id);
  if version == u64::MAX {
    out.push(VERSION_END_TAG);
    return out;
  }
  out.push(VERSION_TAG);
  out.extend_from_slice(&(version + 1).to_be_bytes());
  out
}

/// Builds `v{tid}{did}M{hash8}{key}`.
#[must_use]
pub fn meta_key(tenant_id: TenantId, db_id: DatabaseId, key: &[u8]) -> Vec<u8> {
  meta_key_hashed(tenant_id, db_id, &key_hash8(key), key)
}

/// Builds a meta key from an already computed hash.
#[must_use]
pub(crate) fn meta_key_hashed(
  tenant_id: TenantId,
  db_id: DatabaseId,
  hash8: &[u8; KEY_HASH_LEN],
  key: &[u8],
) -> Vec<u8> {
  let mut out = db_prefix(tenant_id, db_id);
  out.reserve(1 + KEY_HASH_LEN + key.len());
  out.push(META_TAG);
  out.extend_from_slice(hash8);
  out.extend_from_slice(key);
  out
}

/// Builds `v{tid}{did}V{ver}{tag}{payload}`.
#[must_use]
pub fn sub_key(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  tag: SubTag,
  payload: &[u8],
) -> Vec<u8> {
  let mut out = db_prefix(tenant_id, db_id);
  out.reserve(1 + 8 + 1 + payload.len());
  out.push(VERSION_TAG);
  out.extend_from_slice(&version.to_be_bytes());
  out.push(tag.tag());
  out.extend_from_slice(payload);
  out
}

/// Builds the data row of one string chunk.
#[must_use]
pub fn chunk_key(tenant_id: TenantId, db_id: DatabaseId, version: u64, idx: u32) -> Vec<u8> {
  sub_key(tenant_id, db_id, version, SubTag::Data, &idx.to_be_bytes())
}

/// Builds the inclusive start of the data rows of one version.
#[must_use]
pub(crate) fn chunk_start(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Vec<u8> {
  chunk_key(tenant_id, db_id, version, 0)
}

/// Builds the exclusive end of the data rows of one version.
#[must_use]
pub(crate) fn chunk_end(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Vec<u8> {
  let mut out = db_prefix(tenant_id, db_id);
  out.push(VERSION_TAG);
  out.extend_from_slice(&version.to_be_bytes());
  out.push(DATA_END_TAG);
  out
}

/// Maps a logical counter key onto one of the 64 shards.
#[inline]
#[must_use]
pub fn counter_shard_of(key: &[u8]) -> u8 {
  (hash64(key) % u64::from(COUNTER_SHARD_CNT)) as u8
}

/// Builds the sharded counter row of one container member key.
#[must_use]
pub fn counter_shard_key(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  key: &[u8],
) -> Vec<u8> {
  sub_key(
    tenant_id,
    db_id,
    version,
    SubTag::Counter,
    &[counter_shard_of(key)],
  )
}

/// Builds the data row of one hash field.
#[must_use]
pub fn hash_field_key(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  field: &[u8],
) -> Vec<u8> {
  sub_key(tenant_id, db_id, version, SubTag::Data, field)
}

/// Builds the inclusive start of the hash field rows of one version.
#[must_use]
pub fn hash_data_start(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Vec<u8> {
  sub_key(tenant_id, db_id, version, SubTag::Data, b"")
}

/// Builds the exclusive end of every data row of one version.
#[must_use]
pub fn hash_data_end(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Vec<u8> {
  chunk_end(tenant_id, db_id, version)
}

/// Builds one secondary field-expiry index row of a hash version.
///
/// The big-endian deadline prefixes the field bytes so every expiring field of
/// one version forms the ordered interval `[I{0}, I{now + 1})` for expired rows.
#[must_use]
pub fn hash_index_key(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  expire_at_ms: u64,
  field: &[u8],
) -> Vec<u8> {
  let mut payload = Vec::with_capacity(8 + field.len());
  payload.extend_from_slice(&expire_at_ms.to_be_bytes());
  payload.extend_from_slice(field);
  sub_key(tenant_id, db_id, version, SubTag::Index, &payload)
}

/// Builds the inclusive start of every field-expiry index row of one version.
#[must_use]
pub fn hash_index_start(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Vec<u8> {
  sub_key(tenant_id, db_id, version, SubTag::Index, b"")
}

/// Builds the counter row of one explicit shard slot.
#[must_use]
pub fn counter_slot_key(tenant_id: TenantId, db_id: DatabaseId, version: u64, slot: u8) -> Vec<u8> {
  sub_key(tenant_id, db_id, version, SubTag::Counter, &[slot])
}

/// Builds the primary `D` membership row of one set member.
#[must_use]
pub fn set_data_key(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  member: &[u8],
) -> Vec<u8> {
  sub_key(tenant_id, db_id, version, SubTag::Data, member)
}

/// Builds the inclusive start of the set membership rows of one version.
#[must_use]
pub fn set_data_start(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Vec<u8> {
  sub_key(tenant_id, db_id, version, SubTag::Data, b"")
}

/// Builds the exclusive end of the set membership rows of one version.
#[must_use]
pub fn set_data_end(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Vec<u8> {
  chunk_end(tenant_id, db_id, version)
}

/// Builds one `I` sampling-index row from its random rank, member hash and
/// member bytes.
///
/// The random rank prefixes the member hash so every index row of a version is
/// uniformly spread over the 64-bit rank space for O(1) random `Seek` sampling.
/// The member bytes terminate the payload, so two distinct members that share a
/// rank and a 64-bit hash still occupy two distinct rows instead of overwriting
/// each other.
#[must_use]
pub fn set_index_key(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  rank_be: &[u8; 8],
  hash8: &[u8; KEY_HASH_LEN],
  member: &[u8],
) -> Vec<u8> {
  let mut payload = Vec::with_capacity(16 + member.len());
  payload.extend_from_slice(rank_be);
  payload.extend_from_slice(hash8);
  payload.extend_from_slice(member);
  sub_key(tenant_id, db_id, version, SubTag::Index, &payload)
}

/// Builds the seek point of one random rank inside a set sampling index.
#[must_use]
pub fn set_index_seek_key(
  tenant_id: TenantId,
  db_id: DatabaseId,
  version: u64,
  rank_be: &[u8; 8],
) -> Vec<u8> {
  sub_key(tenant_id, db_id, version, SubTag::Index, rank_be)
}

/// Builds the inclusive start of the set sampling index of one version.
#[must_use]
pub fn set_index_start(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Vec<u8> {
  sub_key(tenant_id, db_id, version, SubTag::Index, b"")
}

/// Builds the exclusive end of the set sampling index of one version.
#[must_use]
pub fn set_index_end(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Vec<u8> {
  let mut out = db_prefix(tenant_id, db_id);
  out.push(VERSION_TAG);
  out.extend_from_slice(&version.to_be_bytes());
  out.push(INDEX_END_TAG);
  out
}

/// Builds the GC queue prefix of one tenant and database.
#[must_use]
pub fn gc_queue_prefix(tenant_id: TenantId, db_id: DatabaseId) -> Vec<u8> {
  let mut out = Vec::with_capacity(SYS_VALKEY_GC.len() + 16);
  out.extend_from_slice(SYS_VALKEY_GC);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(&db_id.get().to_be_bytes());
  out
}

/// Builds the exclusive end of one tenant/database GC queue.
#[must_use]
pub fn gc_queue_end(tenant_id: TenantId, db_id: DatabaseId) -> Vec<u8> {
  let mut out = gc_queue_prefix(tenant_id, db_id);
  out.extend_from_slice(&[0xFF; 9]);
  out
}

/// Builds one lazy GC queue key.
#[must_use]
pub fn gc_key(tenant_id: TenantId, db_id: DatabaseId, version: u64) -> Vec<u8> {
  let mut out = gc_queue_prefix(tenant_id, db_id);
  out.extend_from_slice(&version.to_be_bytes());
  out
}
