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
  key::strinc,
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

/// Leading byte of every Valkey logical user data key.
pub const VALKEY_PREFIX: u8 = b'v';

/// Leading prefix shared by every Valkey control-plane system table.
pub const SYS_VALKEY_DOMAIN_PREFIX: &[u8] = b"SYS_VALKEY_";

/// Identity physical database space marker (`0`).
pub const VALKEY_SPACE_IDENTITY: u8 = 0;

/// Rotation physical database space marker (`1`).
pub const VALKEY_SPACE_ROTATION: u8 = 1;

/// Default tenant generation before any generation rotation.
pub const VALKEY_DEFAULT_TENANT_GEN: u64 = 0;

/// Metadata sub-key tag of one physical database (`v{tid}{gen}{space}{db}M`).
pub const VALKEY_META_TAG: u8 = b'M';

/// Exclusive end tag of one physical database metadata interval.
pub const VALKEY_META_END_TAG: u8 = b'N';

/// Search registry metadata tag (`v{tid}{gen}{space}{db}S`).
pub const VALKEY_SEARCH_META_TAG: u8 = b'S';

/// Version sub-key tag of one container interval.
pub const VALKEY_VERSION_TAG: u8 = b'V';

/// Exclusive end tag used when a version cannot increment.
pub const VALKEY_VERSION_END_TAG: u8 = b'W';

/// Encoded width of the `v{tenant}` prefix.
pub const VALKEY_TENANT_PREFIX_LEN: usize = 1 + 8;

/// Encoded width of the `v{tenant}{gen}` prefix.
pub const VALKEY_GEN_PREFIX_LEN: usize = VALKEY_TENANT_PREFIX_LEN + 8;

/// Encoded width of the `v{tenant}{gen}{space}{database}` head.
pub const VALKEY_DB_HEAD_LEN: usize = VALKEY_GEN_PREFIX_LEN + 1 + 8;

/// Encoded width of the `v{tenant}{gen}{space}{database}M` metadata prefix.
pub const VALKEY_META_PREFIX_LEN: usize = VALKEY_DB_HEAD_LEN + 1;

/// Encoded width of `v{tenant}{gen}{space}{database}V{version}`.
pub const VALKEY_VERSION_START_LEN: usize = VALKEY_DB_HEAD_LEN + 1 + 8;

/// Encoded width of `v{tenant}{gen}{space}{database}V{version}{sub_tag}`.
pub const VALKEY_SUB_PREFIX_LEN: usize = VALKEY_VERSION_START_LEN + 1;

/// Domain separating Valkey control metadata from tenant data keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValkeyDomain {
  /// Control-plane metadata (`SYS_VALKEY_*`), outside every data destroy range.
  Control,
  /// Tenant user, search, or container-version data (`v...`).
  Data,
}

/// Returns the domain of one Valkey logical key, if it belongs to Valkey.
#[inline]
pub fn valkey_key_domain(key: &[u8]) -> Option<ValkeyDomain> {
  if key.starts_with(SYS_VALKEY_DOMAIN_PREFIX) {
    Some(ValkeyDomain::Control)
  } else if key.first() == Some(&VALKEY_PREFIX) {
    Some(ValkeyDomain::Data)
  } else {
    None
  }
}

/// Fixed `v{tenant}{gen}{space}{db}` prefix shared by every data row of one
/// physical database within one tenant generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ValkeyDbHead {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Owning tenant generation.
  pub tenant_gen: u64,
  /// Physical database space (`0` identity, `1` rotation).
  pub space: u8,
  /// Physical database identifier.
  pub db_id: u64,
}

impl ValkeyDbHead {
  /// Builds one physical database head.
  #[inline]
  pub const fn new(tenant_id: TenantId, tenant_gen: u64, space: u8, db_id: u64) -> Self {
    Self {
      tenant_id,
      tenant_gen,
      space,
      db_id,
    }
  }

  /// Encodes the fixed 26-byte prefix into a stack array.
  #[inline]
  pub const fn encode(self) -> [u8; VALKEY_DB_HEAD_LEN] {
    let tid = self.tenant_id.get().to_be_bytes();
    let gen_be = self.tenant_gen.to_be_bytes();
    let db = self.db_id.to_be_bytes();
    [
      VALKEY_PREFIX,
      tid[0],
      tid[1],
      tid[2],
      tid[3],
      tid[4],
      tid[5],
      tid[6],
      tid[7],
      gen_be[0],
      gen_be[1],
      gen_be[2],
      gen_be[3],
      gen_be[4],
      gen_be[5],
      gen_be[6],
      gen_be[7],
      self.space,
      db[0],
      db[1],
      db[2],
      db[3],
      db[4],
      db[5],
      db[6],
      db[7],
    ]
  }
}

/// Decoded payload kind inside one Valkey data key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValkeyKeyKind<'a> {
  /// Container metadata row `M{hash8}{key}`.
  Meta { hash: [u8; 8], key: &'a [u8] },
  /// Search registry metadata row `S{payload}`.
  SearchMeta { payload: &'a [u8] },
  /// Versioned container row `V{biject(version)}{sub_tag}{entry}`.
  Version {
    version: u64,
    sub_tag: u8,
    entry: &'a [u8],
  },
}

/// Validated Valkey data interval authorized for `unsafe_destroy_range`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValkeyDestroyScope {
  /// Whole tenant across all generations `[v{tid}, end)`.
  Tenant { tenant_id: TenantId },
  /// One tenant generation across all spaces and databases `[v{tid}{gen}, end)`.
  TenantGen { tenant_id: TenantId, tenant_gen: u64 },
  /// One physical database `[v{tid}{gen}{space}{db}, end)`.
  Db {
    tenant_id: TenantId,
    tenant_gen: u64,
    space: u8,
    db_id: u64,
  },
  /// One container version `[v{tid}{gen}{space}{db}V{biject(ver)}, end)`.
  Version {
    tenant_id: TenantId,
    tenant_gen: u64,
    space: u8,
    db_id: u64,
    version: u64,
  },
}

/// Strict prefix successor (`strinc`) mutated in place on a Valkey prefix.
#[inline]
fn strinc_valkey_in_place(buf: &mut Vec<u8>) {
  if let Some(pos) = buf.iter().rposition(|&byte| byte != u8::MAX) {
    buf[pos] += 1;
    buf.truncate(pos + 1);
  }
}

/// Builds the `v{tenant}` prefix of one tenant namespace.
pub fn valkey_tenant_prefix(tenant_id: TenantId) -> Vec<u8> {
  let mut out = Vec::with_capacity(VALKEY_TENANT_PREFIX_LEN);
  out.push(VALKEY_PREFIX);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out
}

/// Builds the strict exclusive end of one tenant namespace.
pub fn valkey_tenant_end(tenant_id: TenantId) -> Vec<u8> {
  let mut out = valkey_tenant_prefix(tenant_id);
  strinc_valkey_in_place(&mut out);
  out
}

/// Builds the half-open `[v{tenant}, end)` tenant namespace.
pub fn valkey_tenant_bounds(tenant_id: TenantId) -> (Vec<u8>, Vec<u8>) {
  let start = valkey_tenant_prefix(tenant_id);
  let mut end = start.clone();
  strinc_valkey_in_place(&mut end);
  (start, end)
}

/// Builds the `v{tenant}{gen}` prefix of one tenant generation.
pub fn valkey_gen_prefix(tenant_id: TenantId, tenant_gen: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(VALKEY_GEN_PREFIX_LEN);
  out.push(VALKEY_PREFIX);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(&tenant_gen.to_be_bytes());
  out
}

/// Builds the strict exclusive end of one tenant generation.
pub fn valkey_gen_end(tenant_id: TenantId, tenant_gen: u64) -> Vec<u8> {
  let mut out = valkey_gen_prefix(tenant_id, tenant_gen);
  strinc_valkey_in_place(&mut out);
  out
}

/// Builds the half-open `[v{tenant}{gen}, end)` interval of one tenant generation.
pub fn valkey_gen_range(tenant_id: TenantId, tenant_gen: u64) -> (Vec<u8>, Vec<u8>) {
  let start = valkey_gen_prefix(tenant_id, tenant_gen);
  let mut end = start.clone();
  strinc_valkey_in_place(&mut end);
  (start, end)
}

/// Builds the `v{tenant}{gen}{space}{database}` head shared by every row of one
/// physical database.
pub fn valkey_db_head(tenant_id: TenantId, tenant_gen: u64, space: u8, db_id: u64) -> Vec<u8> {
  ValkeyDbHead::new(tenant_id, tenant_gen, space, db_id)
    .encode()
    .to_vec()
}

/// Builds the strict exclusive end of one physical database.
pub fn valkey_db_end(tenant_id: TenantId, tenant_gen: u64, space: u8, db_id: u64) -> Vec<u8> {
  let mut out = valkey_db_head(tenant_id, tenant_gen, space, db_id);
  strinc_valkey_in_place(&mut out);
  out
}

/// Builds the half-open interval covering one physical database.
pub fn valkey_db_bounds(
  tenant_id: TenantId,
  tenant_gen: u64,
  space: u8,
  db_id: u64,
) -> (Vec<u8>, Vec<u8>) {
  let start = valkey_db_head(tenant_id, tenant_gen, space, db_id);
  let mut end = start.clone();
  strinc_valkey_in_place(&mut end);
  (start, end)
}

/// Builds the inclusive metadata prefix `v{tenant}{gen}{space}{database}M`.
pub fn valkey_meta_prefix(
  tenant_id: TenantId,
  tenant_gen: u64,
  space: u8,
  db_id: u64,
) -> Vec<u8> {
  let mut out = Vec::with_capacity(VALKEY_META_PREFIX_LEN);
  out.extend_from_slice(&ValkeyDbHead::new(tenant_id, tenant_gen, space, db_id).encode());
  out.push(VALKEY_META_TAG);
  out
}

/// Builds the exclusive metadata end `v{tenant}{gen}{space}{database}N`.
pub fn valkey_meta_end(tenant_id: TenantId, tenant_gen: u64, space: u8, db_id: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(VALKEY_META_PREFIX_LEN);
  out.extend_from_slice(&ValkeyDbHead::new(tenant_id, tenant_gen, space, db_id).encode());
  out.push(VALKEY_META_END_TAG);
  out
}

/// Builds one metadata key `v{tenant}{gen}{space}{database}M{hash8}{key}`.
pub fn valkey_meta_key(head: ValkeyDbHead, hash8: [u8; 8], key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(VALKEY_META_PREFIX_LEN + 8 + key.len());
  out.extend_from_slice(&head.encode());
  out.push(VALKEY_META_TAG);
  out.extend_from_slice(&hash8);
  out.extend_from_slice(key);
  out
}

/// Builds the inclusive start `v{tenant}{gen}{space}{database}V{biject64(version)}`.
pub fn valkey_version_start(
  tenant_id: TenantId,
  tenant_gen: u64,
  space: u8,
  db_id: u64,
  version: u64,
) -> Vec<u8> {
  let key = biject64(version);
  let mut out = Vec::with_capacity(VALKEY_VERSION_START_LEN);
  out.extend_from_slice(&ValkeyDbHead::new(tenant_id, tenant_gen, space, db_id).encode());
  out.push(VALKEY_VERSION_TAG);
  out.extend_from_slice(&key.to_be_bytes());
  out
}

/// Builds the strict exclusive end of one container version interval.
pub fn valkey_version_end(
  tenant_id: TenantId,
  tenant_gen: u64,
  space: u8,
  db_id: u64,
  version: u64,
) -> Vec<u8> {
  let mut out = valkey_version_start(tenant_id, tenant_gen, space, db_id, version);
  strinc_valkey_in_place(&mut out);
  out
}

/// Builds the half-open interval covering every row of one container version.
///
/// This is the single authoritative definition shared by the Valkey store, the
/// TiKV keyspace guard and the DDL GC planner; all three never re-derive the
/// offset themselves.
pub fn valkey_version_bounds(
  tenant_id: TenantId,
  tenant_gen: u64,
  space: u8,
  db_id: u64,
  version: u64,
) -> (Vec<u8>, Vec<u8>) {
  let start = valkey_version_start(tenant_id, tenant_gen, space, db_id, version);
  let mut end = start.clone();
  strinc_valkey_in_place(&mut end);
  (start, end)
}

/// Builds the prefix `v{tenant}{gen}{space}{database}V{biject64(version)}{sub_tag}`.
pub fn valkey_sub_prefix(head: ValkeyDbHead, version: u64, sub_tag: u8) -> Vec<u8> {
  let mut out = Vec::with_capacity(VALKEY_SUB_PREFIX_LEN);
  out.extend_from_slice(&head.encode());
  out.push(VALKEY_VERSION_TAG);
  out.extend_from_slice(&biject64(version).to_be_bytes());
  out.push(sub_tag);
  out
}

/// Builds the strict exclusive end of one sub-key family prefix.
pub fn valkey_sub_end(head: ValkeyDbHead, version: u64, sub_tag: u8) -> Vec<u8> {
  let mut out = valkey_sub_prefix(head, version, sub_tag);
  strinc_valkey_in_place(&mut out);
  out
}

/// Builds `v{tenant}{gen}{space}{database}V{biject64(version)}{sub_tag}{entry}`.
pub fn valkey_sub_key(head: ValkeyDbHead, version: u64, sub_tag: u8, entry: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(VALKEY_SUB_PREFIX_LEN + entry.len());
  out.extend_from_slice(&head.encode());
  out.push(VALKEY_VERSION_TAG);
  out.extend_from_slice(&biject64(version).to_be_bytes());
  out.push(sub_tag);
  out.extend_from_slice(entry);
  out
}

/// Parses the fixed `v{tenant}{gen}{space}{database}` head of a user key,
/// rejecting the reserved tenant `0` and unknown spaces above rotation (`1`).
pub fn parse_valkey_db_head(raw: &[u8]) -> Option<(ValkeyDbHead, &[u8])> {
  let (head_raw, rest) = raw.split_at_checked(VALKEY_DB_HEAD_LEN)?;
  if head_raw[0] != VALKEY_PREFIX {
    return None;
  }
  let tenant = be_u64(&head_raw[1..VALKEY_TENANT_PREFIX_LEN])?;
  if tenant == 0 {
    return None;
  }
  let tenant_gen = be_u64(&head_raw[VALKEY_TENANT_PREFIX_LEN..VALKEY_GEN_PREFIX_LEN])?;
  let space = head_raw[VALKEY_GEN_PREFIX_LEN];
  if space > VALKEY_SPACE_ROTATION {
    return None;
  }
  let db_id = be_u64(&head_raw[VALKEY_GEN_PREFIX_LEN + 1..VALKEY_DB_HEAD_LEN])?;
  Some((
    ValkeyDbHead::new(TenantId::new(tenant), tenant_gen, space, db_id),
    rest,
  ))
}

/// Parses one complete Valkey data key into its database head and payload kind.
pub fn parse_valkey_data_key(raw: &[u8]) -> Option<(ValkeyDbHead, ValkeyKeyKind<'_>)> {
  let (head, rest) = parse_valkey_db_head(raw)?;
  let (&tag, tail) = rest.split_first()?;
  let kind = match tag {
    VALKEY_META_TAG => {
      let (hash_raw, key) = tail.split_at_checked(8)?;
      let hash: [u8; 8] = hash_raw.try_into().ok()?;
      ValkeyKeyKind::Meta { hash, key }
    }
    VALKEY_SEARCH_META_TAG => ValkeyKeyKind::SearchMeta { payload: tail },
    VALKEY_VERSION_TAG => {
      let (ver_raw, after_ver) = tail.split_at_checked(8)?;
      let version = unbiject64(be_u64(ver_raw)?);
      let (&sub_tag, entry) = after_ver.split_first()?;
      ValkeyKeyKind::Version {
        version,
        sub_tag,
        entry,
      }
    }
    _ => return None,
  };
  Some((head, kind))
}

/// Validates and parses one half-open Valkey range authorized for
/// `unsafe_destroy_range`.
///
/// Only four exact half-open intervals are legal:
/// - Whole tenant: `[v{tid}, strinc(v{tid}))`
/// - Tenant generation: `[v{tid}{gen}, strinc(v{tid}{gen}))`
/// - Physical database: `[v{tid}{gen}{space}{db}, strinc(v{tid}{gen}{space}{db}))`
/// - Container version: `[v{tid}{gen}{space}{db}V{biject(ver)}, strinc(...))`
///
/// Rejecting `Control` keys, tenant `0`, unknown spaces (`> 1`), metadata
/// prefixes (`M`/`S`), sub-family prefixes, and any end key not equal to the
/// strict prefix successor prevents range destruction from ever touching a
/// `SYS_VALKEY_*` table or an adjacent tenant, generation, database, or
/// version.
pub fn parse_valkey_destroy_scope(start: &[u8], end: &[u8]) -> Result<ValkeyDestroyScope> {
  if valkey_key_domain(start) != Some(ValkeyDomain::Data) {
    return Err(Error::Scope(
      "valkey destroy range does not target data domain",
    ));
  }
  let want_end = strinc(start).ok_or(Error::Scope("valkey destroy prefix has no successor"))?;
  if end != want_end.as_slice() {
    return Err(Error::Scope(
      "valkey range is not the exact half-open interval",
    ));
  }
  match start.len() {
    VALKEY_TENANT_PREFIX_LEN => {
      let tenant = be_u64(&start[1..VALKEY_TENANT_PREFIX_LEN])
        .ok_or(Error::Scope("malformed valkey tenant range"))?;
      if tenant == 0 {
        return Err(Error::Scope("valkey range uses the reserved tenant"));
      }
      Ok(ValkeyDestroyScope::Tenant {
        tenant_id: TenantId::new(tenant),
      })
    }
    VALKEY_GEN_PREFIX_LEN => {
      let tenant = be_u64(&start[1..VALKEY_TENANT_PREFIX_LEN])
        .ok_or(Error::Scope("malformed valkey generation range"))?;
      if tenant == 0 {
        return Err(Error::Scope("valkey range uses the reserved tenant"));
      }
      let tenant_gen = be_u64(&start[VALKEY_TENANT_PREFIX_LEN..VALKEY_GEN_PREFIX_LEN])
        .ok_or(Error::Scope("malformed valkey generation range"))?;
      Ok(ValkeyDestroyScope::TenantGen {
        tenant_id: TenantId::new(tenant),
        tenant_gen,
      })
    }
    VALKEY_DB_HEAD_LEN => {
      let (head, rest) = parse_valkey_db_head(start)
        .ok_or(Error::Scope("valkey range uses reserved tenant or unknown space"))?;
      if !rest.is_empty() {
        return Err(Error::Scope("malformed valkey database range"));
      }
      Ok(ValkeyDestroyScope::Db {
        tenant_id: head.tenant_id,
        tenant_gen: head.tenant_gen,
        space: head.space,
        db_id: head.db_id,
      })
    }
    VALKEY_VERSION_START_LEN => {
      let (head, rest) = parse_valkey_db_head(start)
        .ok_or(Error::Scope("valkey range uses reserved tenant or unknown space"))?;
      if rest.first() != Some(&VALKEY_VERSION_TAG) {
        return Err(Error::Scope(
          "valkey range does not name one version interval",
        ));
      }
      let ver_raw = be_u64(&rest[1..]).ok_or(Error::Scope("malformed valkey version range"))?;
      Ok(ValkeyDestroyScope::Version {
        tenant_id: head.tenant_id,
        tenant_gen: head.tenant_gen,
        space: head.space,
        db_id: head.db_id,
        version: unbiject64(ver_raw),
      })
    }
    _ => Err(Error::Scope(
      "valkey range does not name a tenant, generation, database, or version",
    )),
  }
}

/// Validates one Valkey logical destroy range `[start, end)`.
#[inline]
pub fn validate_valkey_destroy_range(start: &[u8], end: &[u8]) -> Result<()> {
  parse_valkey_destroy_scope(start, end).map(|_| ())
}

/// Whether `[start, end)` is exactly one tenant namespace.
pub fn is_valkey_tenant_bounds(start: &[u8], end: &[u8]) -> bool {
  matches!(
    parse_valkey_destroy_scope(start, end),
    Ok(ValkeyDestroyScope::Tenant { .. })
  )
}

/// Whether `[start, end)` is exactly one tenant generation interval.
pub fn is_valkey_gen_range(start: &[u8], end: &[u8]) -> bool {
  matches!(
    parse_valkey_destroy_scope(start, end),
    Ok(ValkeyDestroyScope::TenantGen { .. })
  )
}

/// Whether `[start, end)` is exactly one physical database.
pub fn is_valkey_db_bounds(start: &[u8], end: &[u8]) -> bool {
  matches!(
    parse_valkey_destroy_scope(start, end),
    Ok(ValkeyDestroyScope::Db { .. })
  )
}

/// Whether `[start, end)` is exactly one container version interval.
pub fn is_valkey_version_bounds(start: &[u8], end: &[u8]) -> bool {
  matches!(
    parse_valkey_destroy_scope(start, end),
    Ok(ValkeyDestroyScope::Version { .. })
  )
}

/// Reads one big-endian `u64` from exactly eight bytes.
#[inline]
fn be_u64(raw: &[u8]) -> Option<u64> {
  let buf: [u8; 8] = raw.try_into().ok()?;
  Some(u64::from_be_bytes(buf))
}
