//! Global root scope and TiKV API v2 keyspace IDs.
//!
//! TiKV API v2 reserves the leading `b'x'` byte plus a 24-bit big-endian
//! `keyspace_id` (`0..=0x00FF_FFFF`, 4 bytes total) for cluster-level isolation.
//! Unlimited `u64` tenants, databases and schemas live *inside* that root scope
//! via physical table IDs (Mode B) or comparable `_scope_id` handles (Mode A).

use core::ops::Deref;

use hipstr::LocalHipStr;

use crate::{
  engine::{DEFAULT_KEYSPACE_PREFIX, MAX_KEYSPACE_NAME_LEN},
  error::{Error, Result},
  hash::{biject64, unbiject64},
  id::TenantId,
};

/// API v2 keyspace marker byte defined by TiKV (`components/api_version`).
const API_V2_KEYSPACE_MARKER: u8 = b'x';

/// Exclusive end marker for the last possible API v2 keyspace.
///
/// TiKV defines `TXN_KEY_PREFIX_END` as `b'y'`, the successor of the `b'x'`
/// keyspace marker. API v2 rejects an empty `end_key`, so the final keyspace
/// must use this one-byte bound instead of "unbounded".
const API_V2_KEYSPACE_END: u8 = b'y';

/// Inclusive upper bound for TiKV API v2 24-bit keyspace identifiers.
pub(crate) const MAX_KEYSPACE_ID: u32 = 0x00FF_FFFF;

/// Validated 24-bit TiKV API v2 keyspace identifier (`0..=0x00FF_FFFF`).
///
/// The field is private so no caller can construct an out-of-range ID that
/// would truncate inside [`Self::api_v2_prefix`] and widen the scan interval.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct KeyspaceId(u32);

impl KeyspaceId {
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
  pub const fn api_v2_prefix(self) -> [u8; 4] {
    let be = self.0.to_be_bytes();
    [API_V2_KEYSPACE_MARKER, be[1], be[2], be[3]]
  }

  /// Exclusive upper bound of this keyspace under TiKV API v2.
  ///
  /// Every keyspace below the 24-bit maximum ends at the prefix of the next
  /// identifier. The final keyspace ends at `b'y'`, matching TiKV's
  /// `TXN_KEY_PREFIX_END`; API v2 never accepts an empty `end_key`.
  ///
  /// The comparison is `>=` so the final ID cannot overflow `self.0 + 1`.
  #[inline]
  pub fn api_v2_upper_bound(self) -> KeyspaceUpperBound {
    if self.0 >= MAX_KEYSPACE_ID {
      return KeyspaceUpperBound::from_tag(API_V2_KEYSPACE_END);
    }
    KeyspaceUpperBound::from_prefix(Self(self.0 + 1).api_v2_prefix())
  }
}

/// Exclusive upper bound of an API v2 keyspace.
///
/// The bound is at most five bytes: the four-byte succeeding prefix or the
/// one-byte `b'y'` end marker. Keeping the bytes inline avoids the branch and
/// heap escape of an inline vector and leaves the value at six bytes.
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

  /// Returns the keyspace name if [`RootScope::Default`] or [`RootScope::Named`].
  pub fn keyspace_name(&self) -> Option<&str> {
    match self {
      Self::Default => Some(DEFAULT_KEYSPACE_PREFIX),
      Self::Named(name) => Some(name.as_str()),
      Self::Id(_) => None,
    }
  }
}

/// Leading byte of every Valkey logical user key.
pub const VALKEY_PREFIX: u8 = b'v';

/// Version sub-key tag of one container interval.
pub const VALKEY_VERSION_TAG: u8 = b'V';

/// Exclusive end tag used when a version cannot increment.
pub const VALKEY_VERSION_END_TAG: u8 = b'W';

/// Encoded width of the `v{tenant}{space}{database}` head.
pub const VALKEY_DB_HEAD_LEN: usize = 1 + 8 + 1 + 8;

/// Encoded width of the `v{tenant}` prefix.
pub const VALKEY_TENANT_PREFIX_LEN: usize = 1 + 8;

/// Encoded width of `v{tenant}{space}{database}V{version}`.
pub const VALKEY_VERSION_START_LEN: usize = VALKEY_DB_HEAD_LEN + 1 + 8;

/// Builds the `v{tenant}{space}{database}` head shared by every row of one
/// physical database.
pub fn valkey_db_head(tenant_id: TenantId, space: u8, db_id: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(VALKEY_DB_HEAD_LEN);
  out.push(VALKEY_PREFIX);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(space);
  out.extend_from_slice(&db_id.to_be_bytes());
  out
}

/// Builds the half-open `[v{tenant}, v{tenant + 1})` tenant namespace.
pub fn valkey_tenant_bounds(tenant_id: TenantId) -> (Vec<u8>, Vec<u8>) {
  let mut start = Vec::with_capacity(VALKEY_TENANT_PREFIX_LEN);
  start.push(VALKEY_PREFIX);
  start.extend_from_slice(&tenant_id.get().to_be_bytes());
  let end = if tenant_id.get() == u64::MAX {
    vec![VALKEY_PREFIX + 1]
  } else {
    let mut end = Vec::with_capacity(VALKEY_TENANT_PREFIX_LEN);
    end.push(VALKEY_PREFIX);
    end.extend_from_slice(&(tenant_id.get() + 1).to_be_bytes());
    end
  };
  (start, end)
}

/// Builds the half-open interval covering one physical database.
pub fn valkey_db_bounds(tenant_id: TenantId, space: u8, db_id: u64) -> (Vec<u8>, Vec<u8>) {
  let start = valkey_db_head(tenant_id, space, db_id);
  let end = if db_id < u64::MAX {
    valkey_db_head(tenant_id, space, db_id + 1)
  } else if space < u8::MAX {
    valkey_db_head(tenant_id, space + 1, 0)
  } else {
    valkey_tenant_bounds(tenant_id).1
  };
  (start, end)
}

/// Builds the half-open interval covering every row of one container version.
///
/// This is the single authoritative definition shared by the Valkey store, the
/// TiKV keyspace guard and the DDL GC planner; all three must never re-derive
/// the offset themselves. The version is encoded through [`biject64`] exactly
/// like `db/valkey/store`, so the physical interval always matches the rows.
pub fn valkey_version_bounds(
  tenant_id: TenantId,
  space: u8,
  db_id: u64,
  version: u64,
) -> (Vec<u8>, Vec<u8>) {
  // The store spreads TSO versions through `biject64` so consecutive versions
  // never share a narrow key prefix. The physical interval must encode that
  // same key, otherwise a GC range would miss the rows it owns.
  let key = biject64(version);

  let mut start = valkey_db_head(tenant_id, space, db_id);
  start.push(VALKEY_VERSION_TAG);
  start.extend_from_slice(&key.to_be_bytes());

  let mut end = valkey_db_head(tenant_id, space, db_id);
  if key == u64::MAX {
    end.push(VALKEY_VERSION_END_TAG);
  } else {
    end.push(VALKEY_VERSION_TAG);
    end.extend_from_slice(&(key + 1).to_be_bytes());
  }
  (start, end)
}

/// Whether `[start, end)` is exactly one tenant namespace.
pub fn is_valkey_tenant_bounds(start: &[u8], end: &[u8]) -> bool {
  if start.len() != VALKEY_TENANT_PREFIX_LEN || start[0] != VALKEY_PREFIX {
    return false;
  }
  let tenant = be_u64(&start[1..VALKEY_TENANT_PREFIX_LEN]);
  if tenant == 0 {
    return false;
  }
  let want = valkey_tenant_bounds(TenantId::new(tenant));
  want.0 == start && want.1 == end
}

/// Whether `[start, end)` is exactly one physical database.
pub fn is_valkey_db_bounds(start: &[u8], end: &[u8]) -> bool {
  if start.len() != VALKEY_DB_HEAD_LEN || start[0] != VALKEY_PREFIX {
    return false;
  }
  let tenant = be_u64(&start[1..VALKEY_TENANT_PREFIX_LEN]);
  if tenant == 0 {
    return false;
  }
  let want = valkey_db_bounds(
    TenantId::new(tenant),
    start[VALKEY_TENANT_PREFIX_LEN],
    be_u64(&start[VALKEY_TENANT_PREFIX_LEN + 1..VALKEY_DB_HEAD_LEN]),
  );
  want.0 == start && want.1 == end
}

/// Whether `[start, end)` is exactly one container version interval.
pub fn is_valkey_version_bounds(start: &[u8], end: &[u8]) -> bool {
  if start.len() != VALKEY_VERSION_START_LEN
    || start[0] != VALKEY_PREFIX
    || start[VALKEY_DB_HEAD_LEN] != VALKEY_VERSION_TAG
  {
    return false;
  }
  let tenant = be_u64(&start[1..VALKEY_TENANT_PREFIX_LEN]);
  if tenant == 0 {
    return false;
  }
  let want = valkey_version_bounds(
    TenantId::new(tenant),
    start[VALKEY_TENANT_PREFIX_LEN],
    be_u64(&start[VALKEY_TENANT_PREFIX_LEN + 1..VALKEY_DB_HEAD_LEN]),
    unbiject64(be_u64(&start[VALKEY_DB_HEAD_LEN + 1..])),
  );
  want.0 == start && want.1 == end
}

/// Reads one big-endian `u64` from exactly eight bytes.
#[inline]
fn be_u64(raw: &[u8]) -> u64 {
  let mut buf = [0_u8; 8];
  buf.copy_from_slice(raw);
  u64::from_be_bytes(buf)
}
