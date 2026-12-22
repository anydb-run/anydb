//! Global root scope, 24-bit API v2 keyspace IDs, and pure byte `KeyspaceCodec`.
//!
//! API v2 reserves the leading `b'x'` byte plus a 24-bit big-endian
//! `keyspace_id` (`0..=0x00FF_FFFF`, 4 bytes total) for cluster-level isolation.
//! Unlimited `u64` orgs, databases and schemas live *inside* that root scope
//! via physical table IDs.

use core::ops::Deref;

use hipstr::LocalHipStr;

use crate::{
  engine::{DEFAULT_KEYSPACE_PREFIX, MAX_KEYSPACE_NAME_LEN},
  error::{Error, Result},
  key::{KeyRange, KvScanBounds},
};

mod obj;
mod valkey;

pub use obj::{
  OBJ_BLOB_REF, OBJ_BUCKET_BY_ID, OBJ_BUCKET_BY_NAME, OBJ_BUCKET_CONFIG, OBJ_LIFECYCLE_EXPIRE,
  OBJ_MULTIPART_PART, OBJ_MULTIPART_SESSION, OBJ_OBJECT_CURRENT, OBJ_OBJECT_VERSION,
  OBJ_PACK_BACKREF, OBJ_PACK_CATALOG, OBJ_PREFIX, OBJ_UPPER, ObjKey, ObjKeyBounds, blob_ref_key,
  bucket_by_id_key, bucket_by_name_key, bucket_config_key, bucket_object_range,
  decode_current_owner, decode_obj_key, lifecycle_expire_key, multipart_part_key,
  multipart_session_key, obj_sub_range, object_current_key, object_prefix_bounds,
  object_version_key, object_version_range, pack_backref_key, pack_catalog_key,
};
pub use valkey::{
  SYS_VALKEY_DOMAIN_PREFIX, VALKEY_ADMIN_ORG_GEN, VALKEY_DB_HEAD_LEN, VALKEY_DEFAULT_ORG_GEN,
  VALKEY_GEN_PREFIX_LEN, VALKEY_META_END_TAG, VALKEY_META_PREFIX_LEN, VALKEY_META_TAG,
  VALKEY_ORG_PREFIX_LEN, VALKEY_PREFIX, VALKEY_SEARCH_META_TAG, VALKEY_SPACE_ADMIN,
  VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, VALKEY_SUB_PREFIX_LEN, VALKEY_VERSION_END_TAG,
  VALKEY_VERSION_START_LEN, VALKEY_VERSION_TAG, ValkeyDbHead, ValkeyDestroyScope, ValkeyDomain,
  ValkeyKeyKind, is_valkey_db_bounds, is_valkey_gen_range, is_valkey_org_bounds,
  is_valkey_version_bounds, parse_valkey_data_key, parse_valkey_db_head,
  parse_valkey_destroy_scope, validate_valkey_destroy_range, valkey_db_bounds, valkey_db_end,
  valkey_db_head, valkey_gen_end, valkey_gen_prefix, valkey_gen_range, valkey_key_domain,
  valkey_meta_end, valkey_meta_key, valkey_meta_prefix, valkey_org_bounds, valkey_org_end,
  valkey_org_prefix, valkey_sub_end, valkey_sub_key, valkey_sub_prefix, valkey_version_bounds,
  valkey_version_end, valkey_version_start,
};

/// API v2 keyspace marker byte (`b'x'`).
const API_V2_KEYSPACE_MARKER: u8 = b'x';

/// Exclusive end marker for the last possible API v2 keyspace (`b'y'`).
const API_V2_KEYSPACE_END: u8 = b'y';

/// Inclusive upper bound for API v2 24-bit keyspace identifiers.
pub(crate) const MAX_KEYSPACE_ID: u32 = 0x00FF_FFFF;

/// Validated 24-bit API v2 keyspace identifier (`0..=0x00FF_FFFF`).
///
/// The field is private so no caller can construct an out-of-range ID that
/// would truncate inside [`Self::api_v2_prefix`] and widen the scan interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct KeyspaceId(u32);

impl KeyspaceId {
  /// Default keyspace used by the SQL store and DDL executor.
  pub const DEFAULT: Self = Self(1);

  /// Validates and wraps a 24-bit API v2 keyspace identifier.
  #[inline]
  pub const fn new(raw: u32) -> Result<Self> {
    if raw > MAX_KEYSPACE_ID {
      Err(Error::Scope("keyspace id exceeds 24-bit API v2 limit"))
    } else {
      Ok(Self(raw))
    }
  }

  /// Returns the raw integer keyspace identifier.
  #[inline]
  pub const fn get(self) -> u32 {
    self.0
  }

  /// Encodes the 4-byte API v2 prefix: `[b'x', id[2], id[1], id[0]]`.
  #[inline]
  pub const fn api_v2_prefix(self) -> [u8; 4] {
    let be = self.0.to_be_bytes();
    [API_V2_KEYSPACE_MARKER, be[1], be[2], be[3]]
  }

  /// Exclusive upper bound of this keyspace under API v2.
  ///
  /// Every keyspace below the 24-bit maximum ends at the prefix of the next
  /// identifier. The final keyspace ends at `b'y'`, never returning an empty
  /// upper bound.
  #[inline]
  pub const fn api_v2_upper_bound(self) -> KeyspaceUpperBound {
    if self.0 >= MAX_KEYSPACE_ID {
      return KeyspaceUpperBound::from_tag(API_V2_KEYSPACE_END);
    }
    KeyspaceUpperBound::from_prefix(Self(self.0 + 1).api_v2_prefix())
  }
}

/// Exclusive upper bound of an API v2 keyspace.
///
/// The bound is at most five bytes: the four-byte succeeding prefix or the
/// one-byte `b'y'` end marker. Keeping the bytes inline avoids heap allocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyspaceUpperBound {
  raw: [u8; 5],
  len: u8,
}

impl KeyspaceUpperBound {
  /// Builds a one-byte end marker.
  #[inline]
  const fn from_tag(tag: u8) -> Self {
    let mut raw = [0_u8; 5];
    raw[0] = tag;
    Self { raw, len: 1 }
  }

  /// Builds a four-byte keyspace prefix.
  #[inline]
  const fn from_prefix(prefix: [u8; 4]) -> Self {
    let [first, second, third, fourth] = prefix;
    Self {
      raw: [first, second, third, fourth, 0],
      len: 4,
    }
  }

  /// Bound bytes.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    &self.raw[..usize::from(self.len)]
  }

  /// Bound width in bytes.
  #[inline]
  pub const fn len(&self) -> usize {
    self.len as usize
  }

  /// Whether the bound has no bytes; an API v2 upper bound never does.
  #[inline]
  pub const fn is_empty(&self) -> bool {
    false
  }

  /// Copies the bound into an owned vector.
  #[inline]
  pub fn to_vec(&self) -> Vec<u8> {
    self.as_slice().to_vec()
  }
}

impl Deref for KeyspaceUpperBound {
  type Target = [u8];

  #[inline]
  fn deref(&self) -> &Self::Target {
    self.as_slice()
  }
}

impl AsRef<[u8]> for KeyspaceUpperBound {
  #[inline]
  fn as_ref(&self) -> &[u8] {
    self.as_slice()
  }
}

/// Pure byte keyspace encoder/decoder and bound clamper without PD or Protobuf.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyspaceCodec {
  id: KeyspaceId,
  name: LocalHipStr<'static>,
  prefix: [u8; 4],
  end_key: KeyspaceUpperBound,
}

impl KeyspaceCodec {
  /// Builds a codec for an already validated keyspace identifier.
  #[inline]
  pub fn new(id: KeyspaceId, name: &str) -> Self {
    Self {
      id,
      name: LocalHipStr::from(name),
      prefix: id.api_v2_prefix(),
      end_key: id.api_v2_upper_bound(),
    }
  }

  /// Builds a codec from a keyspace identifier with an empty display name.
  #[inline]
  pub const fn from_id(id: KeyspaceId) -> Self {
    Self {
      id,
      name: LocalHipStr::new(),
      prefix: id.api_v2_prefix(),
      end_key: id.api_v2_upper_bound(),
    }
  }

  /// Keyspace identifier.
  #[inline]
  pub const fn id(&self) -> KeyspaceId {
    self.id
  }

  /// Verifies that this codec belongs to `expected`.
  #[inline]
  pub const fn assert_keyspace_id(&self, expected: KeyspaceId) -> Result<()> {
    if self.id.get() != expected.get() {
      return Err(Error::Scope("keyspace id mismatch"));
    }
    Ok(())
  }

  /// Keyspace name.
  #[inline]
  pub fn name(&self) -> &str {
    self.name.as_str()
  }

  /// Four physical prefix bytes `[b'x', id[2], id[1], id[0]]`.
  #[inline]
  pub const fn prefix(&self) -> &[u8; 4] {
    &self.prefix
  }

  /// Exclusive physical upper bound of this keyspace; never empty.
  #[inline]
  pub fn end_key(&self) -> &[u8] {
    &self.end_key
  }

  /// Prepends the keyspace prefix to one logical key.
  #[inline]
  pub fn pack_key(&self, logical_key: &[u8]) -> Vec<u8> {
    let mut physical = Vec::with_capacity(self.prefix.len() + logical_key.len());
    physical.extend_from_slice(&self.prefix);
    physical.extend_from_slice(logical_key);
    physical
  }

  /// Strips the keyspace prefix, rejecting a key from another keyspace.
  #[inline]
  pub fn strip_key<'a>(&self, physical_key: &'a [u8]) -> Result<&'a [u8]> {
    self
      .try_strip_key(physical_key)
      .ok_or(Error::Scope("key outside the configured keyspace"))
  }

  /// Strips the keyspace prefix if `physical_key` belongs to this keyspace.
  #[inline]
  pub fn try_strip_key<'a>(&self, physical_key: &'a [u8]) -> Option<&'a [u8]> {
    physical_key.strip_prefix(self.prefix.as_slice())
  }

  /// Whether `physical_key` lies inside this keyspace (`[prefix, end_key)`).
  #[inline]
  pub fn contains_physical_key(&self, physical_key: &[u8]) -> bool {
    physical_key >= self.prefix.as_slice() && physical_key < self.end_key.as_slice()
  }

  /// Packs a logical half-open range `[begin, end)` into physical bounds.
  ///
  /// A non-empty `end` is prefixed with this keyspace prefix so it sorts
  /// below [`Self::end_key`]; an empty `end` maps to [`Self::end_key`].
  #[inline]
  pub fn pack_range(&self, begin: &[u8], end: &[u8]) -> KvScanBounds {
    let start = self.pack_key(begin);
    let bound_end = if end.is_empty() {
      self.end_key.to_vec()
    } else {
      self.pack_key(end)
    };
    (start, bound_end)
  }

  /// Packs a logical [`KeyRange`] into clamped physical bounds.
  #[inline]
  pub fn pack_key_range(&self, range: &KeyRange) -> KvScanBounds {
    let (begin, end) = range.to_kv_bounds();
    self.pack_range(&begin, &end)
  }

  /// Clamps arbitrary physical bounds `[start, end)` inside `[prefix, end_key)`.
  ///
  /// An empty `end` is treated as unbounded before clamping to `end_key`.
  /// Always satisfies `prefix <= out_start <= out_end <= end_key`.
  pub fn clamp_physical_bounds(&self, start: &[u8], end: &[u8]) -> KvScanBounds {
    let min_b = self.prefix.as_slice();
    let max_b = self.end_key.as_slice();
    let clamped_start = if start < min_b {
      min_b
    } else if start > max_b {
      max_b
    } else {
      start
    };
    let clamped_end = if end.is_empty() || end > max_b {
      max_b
    } else if end < clamped_start {
      clamped_start
    } else {
      end
    };
    (clamped_start.to_vec(), clamped_end.to_vec())
  }

  /// Validates that physical `[start, end)` is a non-empty range inside this keyspace.
  #[inline]
  pub fn validate_physical_range(&self, start: &[u8], end: &[u8]) -> Result<()> {
    if !start.starts_with(self.prefix.as_slice()) {
      return Err(Error::Scope(
        "range start is outside the configured keyspace",
      ));
    }
    if end.is_empty() || end > self.end_key.as_slice() {
      return Err(Error::Scope("range end crosses the keyspace upper bound"));
    }
    if start >= end {
      return Err(Error::Scope("empty physical keyspace range"));
    }
    Ok(())
  }
}

/// Cluster-level root isolation scope.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub enum RootScope {
  /// Default named API v2 keyspace (`"anydb"`).
  #[default]
  Default,
  /// Named API v2 keyspace.
  Named(LocalHipStr<'static>),
}

impl RootScope {
  /// Parses a keyspace name (`^[-A-Za-z0-9_]{1,20}$`).
  pub fn named(name: &str) -> Result<Self> {
    if name.is_empty() || name.len() > MAX_KEYSPACE_NAME_LEN {
      return Err(Error::Scope("keyspace name must be between 1 and 20 bytes"));
    }
    if !name
      .bytes()
      .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
      return Err(Error::Scope(
        "keyspace name may only contain ASCII alphanumeric, '_' or '-'",
      ));
    }
    Ok(Self::Named(LocalHipStr::from(name)))
  }

  /// Returns the keyspace name.
  pub fn keyspace_name(&self) -> Option<&str> {
    match self {
      Self::Default => Some(DEFAULT_KEYSPACE_PREFIX),
      Self::Named(name) => Some(name.as_str()),
    }
  }
}
