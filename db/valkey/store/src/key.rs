//! Versioned physical key layout shared by every Valkey container.
//!
//! The version precedes the sub-key tag so all external rows of one container
//! fall inside the contiguous `[V{ver}, V{ver + 1})` interval that lazy GC
//! destroys in one pass. Metadata rows of one database share the `M...N`
//! interval, and the GC queue lives in its own `SYS_VALKEY_GC` namespace that
//! user keys can never reach.

use core::mem::size_of;

use anydb_base::{
  TenantId, VALKEY_DB_HEAD_LEN, VALKEY_VERSION_TAG, ValkeyKeyKind, biject64, parse_valkey_data_key,
  parse_valkey_db_head, strinc, valkey_db_end, valkey_db_head, valkey_gen_end, valkey_gen_prefix,
  valkey_meta_end, valkey_meta_key, valkey_meta_prefix, valkey_sub_end, valkey_sub_key,
  valkey_sub_prefix, valkey_tenant_end, valkey_tenant_prefix, valkey_version_end,
  valkey_version_start, xxh3_64,
};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::big_endian::{U32, U64},
};

use crate::{
  counter::AdaptiveCounter,
  gc_stamp::SYS_VALKEY_DROP_TS,
  phys_db::{DbSpace, PhysDb},
};

/// Versioned sub-key tag.
pub(crate) const VERSION_TAG: u8 = VALKEY_VERSION_TAG;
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
/// Size of one external string chunk.
///
/// The same 64 KiB chunk row backs strings, bitmaps and JSON documents. Small
/// containers keep a separate, much lower inline bound
/// ([`CONTAINER_INLINE_MAX_BYTES`]) so rewriting one inline hash or set never
/// rewrites a 64 KiB metadata row.
pub const STRING_CHUNK_BYTES: usize = 65_536;
/// Largest container payload kept inline in its metadata row.
///
/// Hash, set, sorted-set and list containers inline at most 8 KiB, which keeps
/// one field or member update from rewriting a 64 KiB row while still covering
/// the common 64-item inline fast path.
pub const CONTAINER_INLINE_MAX_BYTES: usize = 8_192;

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
/// Tenant script cache `(tenant, sha1, flush_epoch)`.
pub const SYS_VALKEY_SCRIPT: &[u8] = b"SYS_VALKEY_SCRIPT";
/// Exclusive upper bound of the script cache.
pub const SYS_VALKEY_SCRIPT_END: &[u8] = b"SYS_VALKEY_SCRIPU";
/// Tenant function library `(tenant, lib_name)`.
pub const SYS_VALKEY_FUNC: &[u8] = b"SYS_VALKEY_FUNC";
/// Exclusive upper bound of the function library.
pub const SYS_VALKEY_FUNC_END: &[u8] = b"SYS_VALKEY_FUND";
/// Tenant pub/sub channel registry `(tenant, is_shard, channel, ts_seq)`.
pub const SYS_VALKEY_PUBSUB: &[u8] = b"SYS_VALKEY_PUBSUB";
/// Exclusive upper bound of the pub/sub registry.
pub const SYS_VALKEY_PUBSUB_END: &[u8] = b"SYS_VALKEY_PUBSUC";
/// Tenant logical-to-physical database map `(tenant, logical_db_id)`.
pub const SYS_VALKEY_DB_MAP: &[u8] = b"SYS_VALKEY_DB_MAP";
/// Exclusive upper bound of the database map.
pub const SYS_VALKEY_DB_MAP_END: &[u8] = b"SYS_VALKEY_DB_MAQ";
/// Tenant directory epoch of the logical database map `(tenant)`.
pub const SYS_VALKEY_DB_DIR: &[u8] = b"SYS_VALKEY_DB_DIR";
/// Exclusive upper bound of the database directory epoch.
pub const SYS_VALKEY_DB_DIR_END: &[u8] = b"SYS_VALKEY_DB_DIS";

/// Every reserved tenant-level system prefix.
///
/// User keys start with `v`, so no logical user key can ever begin with one of
/// these prefixes. The namespace guard checks this list before any request is
/// built.
pub static SYS_VALKEY_PREFIX_LI: [&[u8]; 7] = [
  SYS_VALKEY_GC,
  SYS_VALKEY_DROP_TS,
  SYS_VALKEY_SCRIPT,
  SYS_VALKEY_FUNC,
  SYS_VALKEY_PUBSUB,
  SYS_VALKEY_DB_MAP,
  SYS_VALKEY_DB_DIR,
];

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
  /// HyperLogLog registers stored inline in the metadata extension.
  Hll = 7,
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
      7 => Some(Self::Hll),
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
      Self::Hll => "string",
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
  /// Search definition or registry row.
  SearchMeta = b'P',
  /// Search graph or posting row.
  SearchIndex = b'H',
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
      b'P' => Some(Self::SearchMeta),
      b'H' => Some(Self::SearchIndex),
      _ => None,
    }
  }
}

/// Persisted key byte of one container version.
///
/// PD TSO values keep their low bits at zero under low concurrency, so writing
/// the raw version would collapse every container into a narrow prefix range.
/// The reversible bijection spreads the version over the whole key space while
/// keeping one version's rows inside a single contiguous prefix.
#[inline]
#[must_use]
pub const fn version_key_byte(version: u64) -> u64 {
  biject64(version)
}

/// Deterministic 8-byte hash embedded in a meta key.
#[inline]
#[must_use]
pub fn key_hash8(key: &[u8]) -> [u8; KEY_HASH_LEN] {
  xxh3_64(key).to_be_bytes()
}

/// Builds the `v{tid}` prefix of one tenant namespace.
#[must_use]
pub fn tenant_prefix(tenant_id: TenantId) -> Vec<u8> {
  valkey_tenant_prefix(tenant_id)
}

/// Builds the exclusive end of one tenant namespace.
#[must_use]
pub fn tenant_end(tenant_id: TenantId) -> Vec<u8> {
  valkey_tenant_end(tenant_id)
}

/// Builds the `v{tid}{gen}` prefix of one tenant generation.
#[must_use]
pub fn tenant_gen_prefix(tenant_id: TenantId, tenant_gen: u64) -> Vec<u8> {
  valkey_gen_prefix(tenant_id, tenant_gen)
}

/// Builds the exclusive end of one tenant generation.
#[must_use]
pub fn tenant_gen_end(tenant_id: TenantId, tenant_gen: u64) -> Vec<u8> {
  valkey_gen_end(tenant_id, tenant_gen)
}

/// Encoded width of one `v{tenant}{gen}{space}{db}` physical head.
pub const KEYSPACE_HEAD_LEN: usize = VALKEY_DB_HEAD_LEN;

/// Extracts the physical database from one physical user key of `tenant_id`.
#[must_use]
pub fn parse_phys_db_from_user_key(tenant_id: TenantId, key: &[u8]) -> Option<PhysDb> {
  let (head, _) = parse_valkey_db_head(key)?;
  if head.tenant_id != tenant_id {
    return None;
  }
  PhysDb::from_head(head)
}

/// Extracts the `(tenant, physical database)` scope of any physical user key.
#[must_use]
pub fn parse_user_key_scope(raw: &[u8]) -> Option<(TenantId, PhysDb)> {
  let (head, _) = parse_valkey_db_head(raw)?;
  Some((head.tenant_id, PhysDb::from_head(head)?))
}

/// Decoded scope and logical key of one physical metadata row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PhysicalMetaKey<'a> {
  /// Tenant owning the row.
  pub tenant_id: TenantId,
  /// Physical database owning the row.
  pub phys_db: PhysDb,
  /// Deterministic hash embedded in the fixed head.
  pub hash: [u8; KEY_HASH_LEN],
  /// Logical user key appended after the fixed `v{tid}{gen}{space}{did}M{hash8}` head.
  pub key: &'a [u8],
}

/// Decodes one `v{tid}{gen}{space}{did}M{hash8}{key}` physical metadata key.
#[must_use]
pub fn parse_meta_key(raw: &[u8]) -> Option<PhysicalMetaKey<'_>> {
  let (head, kind) = parse_valkey_data_key(raw)?;
  match kind {
    ValkeyKeyKind::Meta { hash, key } => Some(PhysicalMetaKey {
      tenant_id: head.tenant_id,
      phys_db: PhysDb::from_head(head)?,
      hash,
      key,
    }),
    ValkeyKeyKind::SearchMeta { .. } | ValkeyKeyKind::Version { .. } => None,
  }
}

/// Decoded scope, version and payload of one physical versioned sub-key row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PhysicalVersionKey<'a> {
  /// Tenant owning the row.
  pub tenant_id: TenantId,
  /// Physical database owning the row.
  pub phys_db: PhysDb,
  /// Container version encoded in the key.
  pub version: u64,
  /// Sub-key family tag.
  pub sub_tag: SubTag,
  /// Family-specific payload trailing the fixed head.
  pub payload: &'a [u8],
}

/// Decodes one `v{tid}{gen}{space}{did}V{ver}{tag}{payload}` physical versioned sub-key.
#[must_use]
pub fn parse_version_key(raw: &[u8]) -> Option<PhysicalVersionKey<'_>> {
  let (head, kind) = parse_valkey_data_key(raw)?;
  match kind {
    ValkeyKeyKind::Version {
      version,
      sub_tag,
      entry,
    } => Some(PhysicalVersionKey {
      tenant_id: head.tenant_id,
      phys_db: PhysDb::from_head(head)?,
      version,
      sub_tag: SubTag::from_tag(sub_tag)?,
      payload: entry,
    }),
    ValkeyKeyKind::Meta { .. } | ValkeyKeyKind::SearchMeta { .. } => None,
  }
}

/// Fixed `(tenant, generation, space, database)` head shared by every GC prefix.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct TenantDbHead {
  pub(crate) tenant_id: U64,
  pub(crate) tenant_gen: U64,
  pub(crate) space: u8,
  pub(crate) db_id: U64,
}

/// Fixed `(tenant, generation, space, database, enqueue TSO, version)` tail of one GC queue key.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct GcKeyTail {
  pub(crate) tenant_id: U64,
  pub(crate) tenant_gen: U64,
  pub(crate) space: u8,
  pub(crate) db_id: U64,
  pub(crate) enqueued_ts: U64,
  pub(crate) version: U64,
}

/// Fixed trailing index of one 64 KiB data chunk key.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct ChunkKeyTail {
  pub(crate) version: U64,
  pub(crate) tag: u8,
  pub(crate) idx: U32,
}

/// Builds the `v{tid}{gen}{space}{did}` prefix of one database namespace.
#[must_use]
pub fn db_prefix(tenant_id: TenantId, phys: PhysDb) -> Vec<u8> {
  valkey_db_head(tenant_id, phys.tenant_gen(), phys.space().tag(), phys.id())
}

/// Builds the exclusive end of one database namespace.
#[must_use]
pub fn db_end(tenant_id: TenantId, phys: PhysDb) -> Vec<u8> {
  valkey_db_end(tenant_id, phys.tenant_gen(), phys.space().tag(), phys.id())
}

/// Builds the inclusive start of the metadata interval of one database.
#[must_use]
pub fn meta_db_prefix(tenant_id: TenantId, phys: PhysDb) -> Vec<u8> {
  valkey_meta_prefix(tenant_id, phys.tenant_gen(), phys.space().tag(), phys.id())
}

/// Builds the exclusive end of the metadata interval of one database.
#[must_use]
pub fn meta_db_end(tenant_id: TenantId, phys: PhysDb) -> Vec<u8> {
  valkey_meta_end(tenant_id, phys.tenant_gen(), phys.space().tag(), phys.id())
}

/// Builds the inclusive start of one container version interval.
#[must_use]
pub fn version_start(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  valkey_version_start(
    tenant_id,
    phys.tenant_gen(),
    phys.space().tag(),
    phys.id(),
    version,
  )
}

/// Builds the exclusive end of one container version interval.
#[must_use]
pub fn version_end(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  valkey_version_end(
    tenant_id,
    phys.tenant_gen(),
    phys.space().tag(),
    phys.id(),
    version,
  )
}

/// Builds `v{tid}{gen}{space}{did}M{hash8}{key}`.
#[must_use]
pub fn meta_key(tenant_id: TenantId, phys: PhysDb, key: &[u8]) -> Vec<u8> {
  meta_key_hashed(tenant_id, phys, &key_hash8(key), key)
}

/// Builds a meta key from an already computed hash.
#[must_use]
pub(crate) fn meta_key_hashed(
  tenant_id: TenantId,
  phys: PhysDb,
  hash8: &[u8; KEY_HASH_LEN],
  key: &[u8],
) -> Vec<u8> {
  valkey_meta_key(phys.to_head(tenant_id), *hash8, key)
}

/// Builds `v{tid}{gen}{space}{did}V{ver}{tag}{payload}`.
#[must_use]
pub fn sub_key(
  tenant_id: TenantId,
  phys: PhysDb,
  version: u64,
  tag: SubTag,
  payload: &[u8],
) -> Vec<u8> {
  valkey_sub_key(phys.to_head(tenant_id), version, tag.tag(), payload)
}

/// Builds the data row of one string chunk.
#[must_use]
pub fn chunk_key(tenant_id: TenantId, phys: PhysDb, version: u64, idx: u32) -> Vec<u8> {
  let tail = ChunkKeyTail {
    version: U64::new(version_key_byte(version)),
    tag: SubTag::Data.tag(),
    idx: U32::new(idx),
  };
  let head = phys.to_head(tenant_id).encode();
  let mut out = Vec::with_capacity(VALKEY_DB_HEAD_LEN + 1 + size_of::<ChunkKeyTail>());
  out.extend_from_slice(&head);
  out.push(VERSION_TAG);
  out.extend_from_slice(tail.as_bytes());
  out
}

/// Builds the inclusive start of the data rows of one version.
#[must_use]
pub(crate) fn chunk_start(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  chunk_key(tenant_id, phys, version, 0)
}

/// Builds the exclusive end of the data rows of one version.
#[must_use]
pub(crate) fn chunk_end(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  valkey_sub_end(phys.to_head(tenant_id), version, SubTag::Data.tag())
}

/// Inclusive start and exclusive end of the `G` family of one version.
#[must_use]
pub fn group_range(tenant_id: TenantId, phys: PhysDb, version: u64) -> ByteRange {
  let head = phys.to_head(tenant_id);
  (
    valkey_sub_prefix(head, version, SubTag::Group.tag()),
    valkey_sub_end(head, version, SubTag::Group.tag()),
  )
}

/// Maps a logical counter key onto one of the 64 shards.
#[inline]
#[must_use]
pub fn counter_shard_of(key: &[u8]) -> u8 {
  AdaptiveCounter::shard_of(key)
}

/// Builds the sharded counter row of one container member key.
#[must_use]
pub fn counter_shard_key(tenant_id: TenantId, phys: PhysDb, version: u64, key: &[u8]) -> Vec<u8> {
  sub_key(
    tenant_id,
    phys,
    version,
    SubTag::Counter,
    &[counter_shard_of(key)],
  )
}

/// Builds the data row of one hash field.
#[must_use]
pub fn hash_field_key(tenant_id: TenantId, phys: PhysDb, version: u64, field: &[u8]) -> Vec<u8> {
  sub_key(tenant_id, phys, version, SubTag::Data, field)
}

/// Builds the inclusive start of the hash field rows of one version.
#[must_use]
pub fn hash_data_start(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  sub_key(tenant_id, phys, version, SubTag::Data, b"")
}

/// Builds the exclusive end of every data row of one version.
#[must_use]
pub fn hash_data_end(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  chunk_end(tenant_id, phys, version)
}

/// Builds one secondary field-expiry index row of a hash version.
///
/// The big-endian deadline prefixes the field bytes so every expiring field of
/// one version forms the ordered interval `[I{0}, I{now + 1})` for expired rows.
#[must_use]
pub fn hash_index_key(
  tenant_id: TenantId,
  phys: PhysDb,
  version: u64,
  expire_at_ms: u64,
  field: &[u8],
) -> Vec<u8> {
  let mut payload = Vec::with_capacity(8 + field.len());
  payload.extend_from_slice(&expire_at_ms.to_be_bytes());
  payload.extend_from_slice(field);
  sub_key(tenant_id, phys, version, SubTag::Index, &payload)
}

/// Builds the inclusive start of every field-expiry index row of one version.
#[must_use]
pub fn hash_index_start(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  sub_key(tenant_id, phys, version, SubTag::Index, b"")
}

/// Builds the counter row of one explicit shard slot.
#[must_use]
pub fn counter_slot_key(tenant_id: TenantId, phys: PhysDb, version: u64, slot: u8) -> Vec<u8> {
  sub_key(tenant_id, phys, version, SubTag::Counter, &[slot])
}

/// Builds the primary `D` membership row of one set member.
#[must_use]
pub fn set_data_key(tenant_id: TenantId, phys: PhysDb, version: u64, member: &[u8]) -> Vec<u8> {
  sub_key(tenant_id, phys, version, SubTag::Data, member)
}

/// Builds the inclusive start of the set membership rows of one version.
#[must_use]
pub fn set_data_start(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  sub_key(tenant_id, phys, version, SubTag::Data, b"")
}

/// Builds the exclusive end of the set membership rows of one version.
#[must_use]
pub fn set_data_end(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  chunk_end(tenant_id, phys, version)
}

/// Exclusive upper bound of the member reverse-index rows before slot counts.
///
/// Member reverse-index rows start with `slot in 0..COUNTER_SHARD_CNT`, while
/// per-slot cardinality rows use this tag (`0xFF`) so all 64 slot counts stay
/// contiguous at the end of `SubTag::Index`.
pub(crate) const SET_SLOT_LEN_TAG: u8 = 0xFF;

/// Builds one `I` reverse slot-position index row mapping `(slot, pos)` to a member.
///
/// Each shard slot keeps dense positions `0..slot_len`, so uniform global-index
/// sampling maps directly onto `(slot, pos)` without scanning sparse gaps.
#[must_use]
pub fn set_index_key(
  tenant_id: TenantId,
  phys: PhysDb,
  version: u64,
  slot: u8,
  pos: u64,
) -> Vec<u8> {
  let mut payload = [0_u8; 9];
  payload[0] = slot;
  payload[1..9].copy_from_slice(&pos.to_be_bytes());
  sub_key(tenant_id, phys, version, SubTag::Index, &payload)
}

/// Builds the exact per-slot cardinality row of one external set slot.
#[must_use]
pub fn set_slot_len_key(tenant_id: TenantId, phys: PhysDb, version: u64, slot: u8) -> Vec<u8> {
  sub_key(
    tenant_id,
    phys,
    version,
    SubTag::Index,
    &[SET_SLOT_LEN_TAG, slot],
  )
}

/// Builds the inclusive start of the set sampling index of one version.
#[must_use]
pub fn set_index_start(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  sub_key(tenant_id, phys, version, SubTag::Index, b"")
}

/// Builds the exclusive end of the member reverse-index rows of one external set.
#[must_use]
pub fn set_index_member_end(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  sub_key(
    tenant_id,
    phys,
    version,
    SubTag::Index,
    &[COUNTER_SHARD_CNT],
  )
}

/// Builds the exclusive end of the `I` secondary index family of one version.
#[must_use]
pub fn index_end(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  valkey_sub_end(phys.to_head(tenant_id), version, SubTag::Index.tag())
}

/// Builds the exclusive end of the set sampling index of one version.
#[must_use]
pub fn set_index_end(tenant_id: TenantId, phys: PhysDb, version: u64) -> Vec<u8> {
  index_end(tenant_id, phys, version)
}

/// Builds the GC queue prefix of one tenant and physical database.
#[must_use]
pub fn gc_queue_prefix(tenant_id: TenantId, phys: PhysDb) -> Vec<u8> {
  let head = TenantDbHead {
    tenant_id: U64::new(tenant_id.get()),
    tenant_gen: U64::new(phys.tenant_gen()),
    space: phys.space().tag(),
    db_id: U64::new(phys.id()),
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_GC.len() + size_of::<TenantDbHead>());
  out.extend_from_slice(SYS_VALKEY_GC);
  out.extend_from_slice(head.as_bytes());
  out
}

/// Builds the strict exclusive end of one tenant/physical-database GC queue.
#[must_use]
pub fn gc_queue_end(tenant_id: TenantId, phys: PhysDb) -> Vec<u8> {
  let prefix = gc_queue_prefix(tenant_id, phys);
  strinc(&prefix).unwrap_or_else(|| SYS_VALKEY_GC_END.to_vec())
}

/// Decoded `(tenant, physical database, version)` of one GC queue key.
#[must_use]
pub fn parse_gc_key(raw: &[u8]) -> Option<(TenantId, PhysDb, u64)> {
  let tail_raw = raw.strip_prefix(SYS_VALKEY_GC)?;
  let tail = GcKeyTail::ref_from_bytes(tail_raw).ok()?;
  let space = DbSpace::from_tag(tail.space)?;
  let phys = match space {
    DbSpace::Identity => PhysDb::identity(tail.db_id.get()),
    DbSpace::Rotation => PhysDb::rotation(tail.db_id.get()),
  }
  .with_gen(tail.tenant_gen.get());
  Some((
    TenantId::new(tail.tenant_id.get()),
    phys,
    tail.version.get(),
  ))
}

/// Builds one lazy GC queue key.
#[must_use]
pub fn gc_key(tenant_id: TenantId, phys: PhysDb, enqueued_ts: u64, version: u64) -> Vec<u8> {
  let tail = GcKeyTail {
    tenant_id: U64::new(tenant_id.get()),
    tenant_gen: U64::new(phys.tenant_gen()),
    space: phys.space().tag(),
    db_id: U64::new(phys.id()),
    enqueued_ts: U64::new(enqueued_ts),
    version: U64::new(version),
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_GC.len() + size_of::<GcKeyTail>());
  out.extend_from_slice(SYS_VALKEY_GC);
  out.extend_from_slice(tail.as_bytes());
  out
}
