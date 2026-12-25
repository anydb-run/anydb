//! 24-bit keyspace identifiers, layout naming, and pure byte [`KeyspaceCodec`].

use core::ops::Deref;

use crate::{
  error::{TypeErr, TypeResult},
  id::EngineId,
};

/// Leading marker byte for keyspace-isolated physical keys (`b'x'`).
const KEYSPACE_MARKER: u8 = b'x';

/// Exclusive end marker for the highest 24-bit keyspace (`b'y'`).
const KEYSPACE_END: u8 = b'y';

/// Inclusive upper bound for 24-bit keyspace identifiers.
pub const MAX_KEYSPACE_ID: u32 = 0x00FF_FFFF;

/// Maximum byte length of a configured `keyspace_prefix`.
const MAX_KEYSPACE_PREFIX_LEN: usize = 12;

/// Default instance keyspace prefix when unset in configuration.
const DEFAULT_KEYSPACE_PREFIX: &str = "anydb";

/// Validated 24-bit keyspace identifier (`0..=0x00FF_FFFF`).
///
/// The inner field is private so callers cannot construct an out-of-range id
/// that would truncate inside [`Self::api_v2_prefix`] and widen a scan range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct KeyspaceId(u32);

impl KeyspaceId {
  /// Default keyspace used by the SQL store and DDL executor.
  pub const DEFAULT: Self = Self(1);

  /// Validates and wraps a 24-bit keyspace identifier.
  #[inline]
  pub const fn new(raw: u32) -> TypeResult<Self> {
    if raw > MAX_KEYSPACE_ID {
      Err(TypeErr::InvalidId("keyspace id exceeds 24-bit limit"))
    } else {
      Ok(Self(raw))
    }
  }

  /// Returns the raw integer keyspace identifier.
  #[inline]
  pub const fn get(self) -> u32 {
    self.0
  }

  /// Encodes the 4-byte physical prefix: `[b'x', id[2], id[1], id[0]]`.
  #[inline]
  pub const fn api_v2_prefix(self) -> [u8; 4] {
    let be = self.0.to_be_bytes();
    [KEYSPACE_MARKER, be[1], be[2], be[3]]
  }

  /// Exclusive upper bound of this keyspace.
  ///
  /// Every keyspace below the 24-bit maximum ends at the prefix of the next
  /// identifier; the final keyspace ends at `b'y'`.
  #[inline]
  pub const fn api_v2_upper_bound(self) -> KeyspaceUpperBound {
    if self.0 >= MAX_KEYSPACE_ID {
      return KeyspaceUpperBound::from_tag(KEYSPACE_END);
    }
    KeyspaceUpperBound::from_prefix(Self(self.0 + 1).api_v2_prefix())
  }
}

/// Exclusive upper bound of a 24-bit keyspace stored inline without heap allocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct KeyspaceUpperBound {
  raw: [u8; 5],
  len: u8,
}

impl KeyspaceUpperBound {
  #[inline]
  const fn from_tag(tag: u8) -> Self {
    let mut raw = [0_u8; 5];
    raw[0] = tag;
    Self { raw, len: 1 }
  }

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

  /// Always `false`; a keyspace upper bound is never empty.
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

/// Logical slot inside a keyspace-isolated cluster deployment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KeyspaceSlot {
  /// Cluster control plane (`<prefix>_sys`).
  Sys,
  /// Dedicated engine data plane (`<prefix>_<engine>`).
  Engine(EngineId),
}

impl KeyspaceSlot {
  /// Suffix appended after `{prefix}_`.
  #[inline]
  #[must_use]
  pub const fn suffix(self) -> &'static str {
    match self {
      Self::Sys => "sys",
      Self::Engine(engine) => engine.keyspace_suffix(),
    }
  }
}

/// Validated `keyspace_prefix` resolving into `<prefix>_sys` and per-engine keyspaces.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyspaceLayout {
  prefix: Box<str>,
}

impl Default for KeyspaceLayout {
  #[inline]
  fn default() -> Self {
    Self {
      prefix: Box::from(DEFAULT_KEYSPACE_PREFIX),
    }
  }
}

impl KeyspaceLayout {
  /// Validates a `keyspace_prefix` (`1..=12` ASCII alphanumeric, `_` or `-` bytes).
  pub fn new(prefix: &str) -> TypeResult<Self> {
    if prefix.is_empty() || prefix.len() > MAX_KEYSPACE_PREFIX_LEN {
      return Err(TypeErr::InvalidValue(
        "keyspace_prefix must be between 1 and 12 bytes",
      ));
    }
    if !prefix
      .bytes()
      .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
      return Err(TypeErr::InvalidValue(
        "keyspace_prefix may only contain ASCII alphanumeric, '_' or '-'",
      ));
    }
    Ok(Self {
      prefix: Box::from(prefix),
    })
  }

  /// Configured prefix string.
  #[inline]
  #[must_use]
  pub fn prefix(&self) -> &str {
    &self.prefix
  }

  /// Resolves the keyspace name for a given slot.
  #[must_use]
  pub fn name_for(&self, slot: KeyspaceSlot) -> Box<str> {
    match slot {
      KeyspaceSlot::Sys => format!("{}_sys", self.prefix).into_boxed_str(),
      KeyspaceSlot::Engine(engine) => match engine.as_str() {
        Some(suffix) => format!("{}_{suffix}", self.prefix).into_boxed_str(),
        None => format!("{}_e{}", self.prefix, engine.get()).into_boxed_str(),
      },
    }
  }

  /// Resolves the control-plane keyspace name `<prefix>_sys`.
  #[inline]
  #[must_use]
  pub fn sys_name(&self) -> Box<str> {
    self.name_for(KeyspaceSlot::Sys)
  }

  /// Resolves an engine data-plane keyspace name `<prefix>_<engine>`.
  #[inline]
  #[must_use]
  pub fn engine_name(&self, engine: EngineId) -> Box<str> {
    self.name_for(KeyspaceSlot::Engine(engine))
  }
}

/// Pure byte keyspace encoder/decoder and bound clamper.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyspaceCodec {
  id: KeyspaceId,
  name: Box<str>,
  prefix: [u8; 4],
  end_key: KeyspaceUpperBound,
}

impl KeyspaceCodec {
  /// Builds a codec for an already validated keyspace identifier.
  #[inline]
  pub fn new(id: KeyspaceId, name: &str) -> Self {
    Self {
      id,
      name: Box::from(name),
      prefix: id.api_v2_prefix(),
      end_key: id.api_v2_upper_bound(),
    }
  }

  /// Builds a codec from a keyspace identifier with an empty display name.
  #[inline]
  pub fn from_id(id: KeyspaceId) -> Self {
    Self {
      id,
      name: Box::from(""),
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
  pub const fn assert_keyspace_id(&self, expected: KeyspaceId) -> TypeResult<()> {
    if self.id.get() != expected.get() {
      return Err(TypeErr::InvalidId("keyspace id mismatch"));
    }
    Ok(())
  }

  /// Keyspace name.
  #[inline]
  pub fn name(&self) -> &str {
    &self.name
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
  pub fn strip_key<'a>(&self, physical_key: &'a [u8]) -> TypeResult<&'a [u8]> {
    self
      .try_strip_key(physical_key)
      .ok_or(TypeErr::InvalidValue("key outside the configured keyspace"))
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
  pub fn pack_range(&self, begin: &[u8], end: &[u8]) -> (Vec<u8>, Vec<u8>) {
    let start = self.pack_key(begin);
    let bound_end = if end.is_empty() {
      self.end_key.to_vec()
    } else {
      self.pack_key(end)
    };
    (start, bound_end)
  }

  /// Clamps arbitrary physical bounds `[start, end)` inside `[prefix, end_key)`.
  ///
  /// An empty `end` is treated as unbounded before clamping to `end_key`.
  /// Always satisfies `prefix <= out_start <= out_end <= end_key`.
  pub fn clamp_physical_bounds(&self, start: &[u8], end: &[u8]) -> (Vec<u8>, Vec<u8>) {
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
  pub fn validate_physical_range(&self, start: &[u8], end: &[u8]) -> TypeResult<()> {
    if !start.starts_with(self.prefix.as_slice()) {
      return Err(TypeErr::InvalidValue(
        "range start is outside the configured keyspace",
      ));
    }
    if end.is_empty() || end > self.end_key.as_slice() {
      return Err(TypeErr::InvalidValue(
        "range end crosses the keyspace upper bound",
      ));
    }
    if start >= end {
      return Err(TypeErr::InvalidValue("empty physical keyspace range"));
    }
    Ok(())
  }
}

/// Tag byte marking a colocated shard-prefixed key (`b's' || u8(len) || shard || rest`).
pub const COLOCATION_KEY_TAG: u8 = b's';

/// Extracts the routing slice from `key`.
///
/// Keys starting with `b's'` follow `b's' || u8(len) || shard || rest` and route
/// strictly by `&key[2..2 + len]`. All other keys route by the full key slice.
#[inline]
pub fn colocation_shard_slice(key: &[u8]) -> TypeResult<&[u8]> {
  if key.first() != Some(&COLOCATION_KEY_TAG) {
    return Ok(key);
  }
  if key.len() < 2 {
    return Err(TypeErr::Truncated);
  }
  let shard_len = usize::from(key[1]);
  if shard_len == 0 {
    return Err(TypeErr::InvalidValue(
      "colocation shard length must be non-zero",
    ));
  }
  let end = 2 + shard_len;
  if key.len() < end {
    return Err(TypeErr::Truncated);
  }
  Ok(&key[2..end])
}
