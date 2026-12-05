//! Global root scope, TiKV API v2 keyspace IDs, and physical key prefixes.
//!
//! TiKV API v2 reserves the leading `b'x'` byte plus a 24-bit big-endian
//! `keyspace_id` (`0..=0x00FF_FFFF`, 4 bytes total) for cluster-level isolation.
//! Unlimited `u64` tenants, databases and schemas live *inside* that root scope
//! via physical table IDs (Mode B) or comparable `_scope_id` handles (Mode A).

use hipstr::LocalHipStr;
use smallvec::SmallVec;

use crate::{
  engine::MAX_KEYSPACE_NAME_LEN,
  error::{Error, Result},
  key::{KeyBound, KeyRange},
};

/// API v2 keyspace marker byte defined by TiKV (`components/api_version`).
pub const API_V2_KEYSPACE_MARKER: u8 = b'x';

/// Byte length of the encoded TiKV API v2 keyspace prefix (`'x'` + 24-bit ID).
pub const KEYSPACE_PREFIX_LEN: usize = 4;

/// Exclusive end marker for the last possible API v2 keyspace.
///
/// TiKV defines `TXN_KEY_PREFIX_END` as `b'y'`, the successor of the `b'x'`
/// keyspace marker. API v2 rejects an empty `end_key`, so the final keyspace
/// must use this one-byte bound instead of "unbounded".
pub const API_V2_KEYSPACE_END: u8 = b'y';

/// Inclusive upper bound for TiKV API v2 24-bit keyspace identifiers.
pub const MAX_KEYSPACE_ID: u32 = 0x00FF_FFFF;

/// Default named keyspace for one `anydb` cluster instance.
const DEFAULT_KEYSPACE: &str = "anydb";

/// Validated 24-bit TiKV API v2 keyspace identifier (`0..=0x00FF_FFFF`).
///
/// The field is private so no caller can construct an out-of-range ID that
/// would truncate inside [`Self::api_v2_prefix`] and widen the scan interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct KeyspaceId(u32);

impl KeyspaceId {
  /// Default keyspace identifier (`0`).
  pub const DEFAULT: Self = Self(0);

  /// Validates and wraps a 24-bit API v2 keyspace identifier.
  #[inline]
  pub const fn new(raw: u32) -> Result<Self> {
    if raw > MAX_KEYSPACE_ID {
      Err(Error::Scope("keyspace id exceeds 24-bit TiKV API v2 limit"))
    } else {
      Ok(Self(raw))
    }
  }

  /// Returns the raw integer keyspace identifier.
  #[inline]
  pub const fn get(self) -> u32 {
    self.0
  }

  /// Encodes the 4-byte TiKV API v2 prefix: `[b'x', id[2], id[1], id[0]]`.
  #[inline]
  pub const fn api_v2_prefix(self) -> [u8; KEYSPACE_PREFIX_LEN] {
    let be = self.0.to_be_bytes();
    [API_V2_KEYSPACE_MARKER, be[1], be[2], be[3]]
  }

  /// Exclusive upper bound of this keyspace under TiKV API v2.
  ///
  /// Every keyspace below [`MAX_KEYSPACE_ID`] ends at the prefix of the next
  /// identifier. The final keyspace ends at `b'y'`, matching TiKV's
  /// `TXN_KEY_PREFIX_END`; API v2 never accepts an empty `end_key`.
  ///
  /// The comparison is `>=` so the final ID cannot overflow `self.0 + 1`.
  #[inline]
  pub fn api_v2_upper_bound(self) -> SmallVec<[u8; KEYSPACE_PREFIX_LEN]> {
    if self.0 >= MAX_KEYSPACE_ID {
      let mut upper = SmallVec::new();
      upper.push(API_V2_KEYSPACE_END);
      return upper;
    }
    SmallVec::from_buf(Self(self.0 + 1).api_v2_prefix())
  }

  /// Exclusive upper bound as a plain vector, for callers that need `Vec`.
  #[inline]
  pub fn api_v2_end_key(self) -> Vec<u8> {
    self.api_v2_upper_bound().into_vec()
  }
}

/// Physical key prefix applied at the root of a `anydb` instance.
///
/// Inline capacity matches [`KEYSPACE_PREFIX_LEN`], so TiKV API v2 prefixes do
/// not heap-allocate.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct KeyPrefix {
  raw: SmallVec<[u8; KEYSPACE_PREFIX_LEN]>,
}

impl KeyPrefix {
  /// The empty prefix (unprefixed raw mode or relative key construction).
  #[inline]
  pub fn empty() -> Self {
    Self {
      raw: SmallVec::new(),
    }
  }

  /// Builds the exact 4-byte TiKV API v2 prefix for `keyspace_id` inline on the stack.
  #[inline]
  pub fn from_keyspace(keyspace_id: KeyspaceId) -> Self {
    Self {
      raw: SmallVec::from_buf(keyspace_id.api_v2_prefix()),
    }
  }

  /// Copies a physical prefix slice.
  #[inline]
  pub fn from_slice(raw: &[u8]) -> Self {
    Self {
      raw: SmallVec::from_slice(raw),
    }
  }

  /// Adopts an owned prefix byte vector.
  #[inline]
  pub fn from_vec(raw: Vec<u8>) -> Self {
    Self {
      raw: SmallVec::from_vec(raw),
    }
  }

  /// Prefix bytes.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    &self.raw
  }

  /// Whether the prefix has no byte.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.raw.is_empty()
  }

  /// Number of prefix bytes.
  #[inline]
  pub fn len(&self) -> usize {
    self.raw.len()
  }

  /// Prepends the prefix to `key`.
  pub fn pack(&self, key: &[u8]) -> Vec<u8> {
    let mut packed = Vec::with_capacity(self.raw.len() + key.len());
    packed.extend_from_slice(&self.raw);
    packed.extend_from_slice(key);
    packed
  }

  /// Strips the prefix from `key`, returning `None` when it does not match.
  #[inline]
  pub fn strip<'a>(&self, key: &'a [u8]) -> Option<&'a [u8]> {
    key.strip_prefix(self.raw.as_slice())
  }

  /// Packs `range` under this prefix.
  pub fn pack_range(&self, range: &KeyRange) -> KeyRange {
    if self.raw.is_empty() {
      return range.clone();
    }
    let full = KeyRange::prefix_range(&self.raw);
    let begin = match &range.begin {
      KeyBound::Unbounded => full.begin,
      KeyBound::Included(key) => KeyBound::Included(self.pack(key)),
      KeyBound::Excluded(key) => KeyBound::Excluded(self.pack(key)),
    };
    let end = match &range.end {
      KeyBound::Unbounded => full.end,
      KeyBound::Included(key) => KeyBound::Included(self.pack(key)),
      KeyBound::Excluded(key) => KeyBound::Excluded(self.pack(key)),
    };
    KeyRange::with_bound(begin, end)
  }

  /// Key range covering every key under this prefix.
  pub fn range(&self) -> KeyRange {
    if self.raw.is_empty() {
      KeyRange::all()
    } else {
      KeyRange::prefix_range(&self.raw)
    }
  }
}

/// Cluster-level root isolation scope in TiKV.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub enum RootScope {
  /// Default named API v2 keyspace (`"anydb"`).
  #[default]
  Default,
  /// Named API v2 keyspace resolved via PD `Keyspace/LoadKeyspace`.
  Named(LocalHipStr<'static>),
  /// Explicit numeric 24-bit API v2 keyspace ID.
  Id(KeyspaceId),
}

impl RootScope {
  /// Parses a PD 9 keyspace name.
  ///
  /// PD 9 accepts `^[-A-Za-z0-9_]{1,20}$`; applying the same rule locally
  /// keeps `CreateKeyspace` from failing after a scope was accepted.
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

  /// Wraps a numeric 24-bit API v2 keyspace ID.
  pub fn id(raw: u32) -> Result<Self> {
    Ok(Self::Id(KeyspaceId::new(raw)?))
  }

  /// Returns the keyspace name if [`RootScope::Default`] or [`RootScope::Named`].
  pub fn keyspace_name(&self) -> Option<&str> {
    match self {
      Self::Default => Some(DEFAULT_KEYSPACE),
      Self::Named(name) => Some(name.as_str()),
      Self::Id(_) => None,
    }
  }
}
