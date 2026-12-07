//! Versioned physical key layout shared by every Valkey container.
//!
//! The version precedes the sub-key tag so all external rows of one container
//! fall inside the contiguous `[V{ver}, V{ver + 1})` interval that lazy GC
//! destroys in one pass.

use anydb_base::{DatabaseId, TenantId};
use ihash::hash64;

/// Meta key tag.
const META_TAG: u8 = b'M';
/// Versioned sub-key tag.
const VERSION_TAG: u8 = b'V';
/// Leading byte of every Valkey logical key.
const PREFIX: u8 = b'v';
/// Width of the key hash embedded in a meta key.
pub const KEY_HASH_LEN: usize = 8;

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
  /// Geo index over a sorted set.
  Geo = 8,
  /// Pub/sub channel registry.
  PubSub = 9,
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
      8 => Some(Self::Geo),
      9 => Some(Self::PubSub),
      _ => None,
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

/// Builds `v{tid}{did}M{hash8}{key}`.
#[must_use]
pub fn meta_key(tenant_id: TenantId, db_id: DatabaseId, key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + 16 + 1 + KEY_HASH_LEN + key.len());
  out.push(PREFIX);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(&db_id.get().to_be_bytes());
  out.push(META_TAG);
  out.extend_from_slice(&key_hash8(key));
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
  let mut out = Vec::with_capacity(1 + 16 + 1 + 8 + 1 + payload.len());
  out.push(PREFIX);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(&db_id.get().to_be_bytes());
  out.push(VERSION_TAG);
  out.extend_from_slice(&version.to_be_bytes());
  out.push(tag.tag());
  out.extend_from_slice(payload);
  out
}
