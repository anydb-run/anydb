//! Valkey keyspace prefix, key layout, and destroy-range validation helpers.

use ordkey::{prefix_end, prefix_end_in_place};

use crate::{
  error::{Error, Result},
  hash::{biject64, unbiject64},
  id::OrgId,
};

/// Leading byte of every Valkey logical user data key.
pub const VALKEY_PREFIX: u8 = b'v';

/// Leading prefix shared by every Valkey control-plane system table.
pub const SYS_VALKEY_DOMAIN_PREFIX: &[u8] = b"SYS_VALKEY_";

/// Identity physical database space marker (`0`).
pub const VALKEY_SPACE_IDENTITY: u8 = 0;

/// Rotation physical database space marker (`1`).
pub const VALKEY_SPACE_ROTATION: u8 = 1;

/// Admin physical database space marker (`3`).
pub const VALKEY_SPACE_ADMIN: u8 = 3;

/// Default org generation before any generation rotation.
pub const VALKEY_DEFAULT_ORG_GEN: u64 = 0;

/// Reserved org generation for management-plane admin metadata (`u64::MAX`).
pub const VALKEY_ADMIN_ORG_GEN: u64 = u64::MAX;

/// Metadata sub-key tag of one physical database (`v{oid}{gen}{space}{db}M`).
pub const VALKEY_META_TAG: u8 = b'M';

/// Exclusive end tag of one physical database metadata interval.
pub const VALKEY_META_END_TAG: u8 = b'N';

/// Search registry metadata tag (`v{oid}{gen}{space}{db}S`).
pub const VALKEY_SEARCH_META_TAG: u8 = b'S';

/// Version sub-key tag of one container interval.
pub const VALKEY_VERSION_TAG: u8 = b'V';

/// Exclusive end tag used when a version cannot increment.
pub const VALKEY_VERSION_END_TAG: u8 = b'W';

/// Encoded width of the `v{org}` prefix.
pub const VALKEY_ORG_PREFIX_LEN: usize = 1 + 8;

/// Encoded width of the `v{org}{gen}` prefix.
pub const VALKEY_GEN_PREFIX_LEN: usize = VALKEY_ORG_PREFIX_LEN + 8;

/// Encoded width of the `v{org}{gen}{space}{database}` head.
pub const VALKEY_DB_HEAD_LEN: usize = VALKEY_GEN_PREFIX_LEN + 1 + 8;

/// Encoded width of the `v{org}{gen}{space}{database}M` metadata prefix.
pub const VALKEY_META_PREFIX_LEN: usize = VALKEY_DB_HEAD_LEN + 1;

/// Encoded width of `v{org}{gen}{space}{database}V{version}`.
pub const VALKEY_VERSION_START_LEN: usize = VALKEY_DB_HEAD_LEN + 1 + 8;

/// Encoded width of `v{org}{gen}{space}{database}V{version}{sub_tag}`.
pub const VALKEY_SUB_PREFIX_LEN: usize = VALKEY_VERSION_START_LEN + 1;

/// Domain separating Valkey control metadata from org data keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValkeyDomain {
  /// Control-plane metadata (`SYS_VALKEY_*`), outside every data destroy range.
  Control,
  /// Org user, search, or container-version data (`v...`).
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

/// Fixed `v{org}{gen}{space}{db}` prefix shared by every data row of one
/// physical database within one org generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ValkeyDbHead {
  /// Owning org identifier.
  pub org_id: OrgId,
  /// Owning org generation.
  pub org_gen: u64,
  /// Physical database space (`0` identity, `1` rotation).
  pub space: u8,
  /// Physical database identifier.
  pub db_id: u64,
}

impl ValkeyDbHead {
  /// Builds one physical database head.
  #[inline]
  pub const fn new(org_id: OrgId, org_gen: u64, space: u8, db_id: u64) -> Self {
    Self {
      org_id,
      org_gen,
      space,
      db_id,
    }
  }

  /// Encodes the fixed 26-byte prefix into a stack array.
  #[inline]
  pub const fn encode(self) -> [u8; VALKEY_DB_HEAD_LEN] {
    let oid = self.org_id.get().to_be_bytes();
    let gen_be = self.org_gen.to_be_bytes();
    let db = self.db_id.to_be_bytes();
    [
      VALKEY_PREFIX,
      oid[0],
      oid[1],
      oid[2],
      oid[3],
      oid[4],
      oid[5],
      oid[6],
      oid[7],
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

/// Validated Valkey data interval authorized for `delete_range`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValkeyDestroyScope {
  /// Whole org across all generations `[v{oid}, end)`.
  Org { org_id: OrgId },
  /// One org generation across all spaces and databases `[v{oid}{gen}, end)`.
  OrgGen { org_id: OrgId, org_gen: u64 },
  /// One physical database `[v{oid}{gen}{space}{db}, end)`.
  Db {
    org_id: OrgId,
    org_gen: u64,
    space: u8,
    db_id: u64,
  },
  /// One container version `[v{oid}{gen}{space}{db}V{biject(ver)}, end)`.
  Version {
    org_id: OrgId,
    org_gen: u64,
    space: u8,
    db_id: u64,
    version: u64,
  },
}

/// Builds the `v{org}` prefix of one org namespace.
pub fn valkey_org_prefix(org_id: OrgId) -> Vec<u8> {
  let mut out = Vec::with_capacity(VALKEY_ORG_PREFIX_LEN);
  out.push(VALKEY_PREFIX);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out
}

/// Builds the strict exclusive end of one org namespace.
pub fn valkey_org_end(org_id: OrgId) -> Vec<u8> {
  let mut out = valkey_org_prefix(org_id);
  prefix_end_in_place(&mut out);
  out
}

/// Builds the half-open `[v{org}, end)` org namespace.
pub fn valkey_org_bounds(org_id: OrgId) -> (Vec<u8>, Vec<u8>) {
  let start = valkey_org_prefix(org_id);
  let mut end = start.clone();
  prefix_end_in_place(&mut end);
  (start, end)
}

/// Builds the `v{org}{gen}` prefix of one org generation.
pub fn valkey_gen_prefix(org_id: OrgId, org_gen: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(VALKEY_GEN_PREFIX_LEN);
  out.push(VALKEY_PREFIX);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.extend_from_slice(&org_gen.to_be_bytes());
  out
}

/// Builds the strict exclusive end of one org generation.
pub fn valkey_gen_end(org_id: OrgId, org_gen: u64) -> Vec<u8> {
  let mut out = valkey_gen_prefix(org_id, org_gen);
  prefix_end_in_place(&mut out);
  out
}

/// Builds the half-open `[v{org}{gen}, end)` interval of one org generation.
pub fn valkey_gen_range(org_id: OrgId, org_gen: u64) -> (Vec<u8>, Vec<u8>) {
  let start = valkey_gen_prefix(org_id, org_gen);
  let mut end = start.clone();
  prefix_end_in_place(&mut end);
  (start, end)
}

/// Builds the `v{org}{gen}{space}{database}` head shared by every row of one
/// physical database.
pub fn valkey_db_head(org_id: OrgId, org_gen: u64, space: u8, db_id: u64) -> Vec<u8> {
  ValkeyDbHead::new(org_id, org_gen, space, db_id)
    .encode()
    .to_vec()
}

/// Builds the strict exclusive end of one physical database.
pub fn valkey_db_end(org_id: OrgId, org_gen: u64, space: u8, db_id: u64) -> Vec<u8> {
  let mut out = valkey_db_head(org_id, org_gen, space, db_id);
  prefix_end_in_place(&mut out);
  out
}

/// Builds the half-open interval covering one physical database.
pub fn valkey_db_bounds(org_id: OrgId, org_gen: u64, space: u8, db_id: u64) -> (Vec<u8>, Vec<u8>) {
  let start = valkey_db_head(org_id, org_gen, space, db_id);
  let mut end = start.clone();
  prefix_end_in_place(&mut end);
  (start, end)
}

/// Builds the inclusive metadata prefix `v{org}{gen}{space}{database}M`.
pub fn valkey_meta_prefix(org_id: OrgId, org_gen: u64, space: u8, db_id: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(VALKEY_META_PREFIX_LEN);
  out.extend_from_slice(&ValkeyDbHead::new(org_id, org_gen, space, db_id).encode());
  out.push(VALKEY_META_TAG);
  out
}

/// Builds the exclusive metadata end `v{org}{gen}{space}{database}N`.
pub fn valkey_meta_end(org_id: OrgId, org_gen: u64, space: u8, db_id: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(VALKEY_META_PREFIX_LEN);
  out.extend_from_slice(&ValkeyDbHead::new(org_id, org_gen, space, db_id).encode());
  out.push(VALKEY_META_END_TAG);
  out
}

/// Builds one metadata key `v{org}{gen}{space}{database}M{hash8}{key}`.
pub fn valkey_meta_key(head: ValkeyDbHead, hash8: [u8; 8], key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(VALKEY_META_PREFIX_LEN + 8 + key.len());
  out.extend_from_slice(&head.encode());
  out.push(VALKEY_META_TAG);
  out.extend_from_slice(&hash8);
  out.extend_from_slice(key);
  out
}

/// Builds the inclusive start `v{org}{gen}{space}{database}V{biject64(version)}`.
pub fn valkey_version_start(
  org_id: OrgId,
  org_gen: u64,
  space: u8,
  db_id: u64,
  version: u64,
) -> Vec<u8> {
  let key = biject64(version);
  let mut out = Vec::with_capacity(VALKEY_VERSION_START_LEN);
  out.extend_from_slice(&ValkeyDbHead::new(org_id, org_gen, space, db_id).encode());
  out.push(VALKEY_VERSION_TAG);
  out.extend_from_slice(&key.to_be_bytes());
  out
}

/// Builds the strict exclusive end of one container version interval.
pub fn valkey_version_end(
  org_id: OrgId,
  org_gen: u64,
  space: u8,
  db_id: u64,
  version: u64,
) -> Vec<u8> {
  let mut out = valkey_version_start(org_id, org_gen, space, db_id, version);
  prefix_end_in_place(&mut out);
  out
}

/// Builds the half-open interval covering every row of one container version.
///
/// This is the single authoritative definition shared by the Valkey store, the
/// keyspace guard and the DDL GC planner; all three never re-derive the offset
/// themselves.
pub fn valkey_version_bounds(
  org_id: OrgId,
  org_gen: u64,
  space: u8,
  db_id: u64,
  version: u64,
) -> (Vec<u8>, Vec<u8>) {
  let start = valkey_version_start(org_id, org_gen, space, db_id, version);
  let mut end = start.clone();
  prefix_end_in_place(&mut end);
  (start, end)
}

/// Builds the prefix `v{org}{gen}{space}{database}V{biject64(version)}{sub_tag}`.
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
  prefix_end_in_place(&mut out);
  out
}

/// Builds `v{org}{gen}{space}{database}V{biject64(version)}{sub_tag}{entry}`.
pub fn valkey_sub_key(head: ValkeyDbHead, version: u64, sub_tag: u8, entry: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(VALKEY_SUB_PREFIX_LEN + entry.len());
  out.extend_from_slice(&head.encode());
  out.push(VALKEY_VERSION_TAG);
  out.extend_from_slice(&biject64(version).to_be_bytes());
  out.push(sub_tag);
  out.extend_from_slice(entry);
  out
}

/// Parses the fixed `v{org}{gen}{space}{database}` head of a user key,
/// rejecting the reserved org `0` and unknown space markers.
pub fn parse_valkey_db_head(raw: &[u8]) -> Option<(ValkeyDbHead, &[u8])> {
  let (head_raw, rest) = raw.split_at_checked(VALKEY_DB_HEAD_LEN)?;
  if head_raw[0] != VALKEY_PREFIX {
    return None;
  }
  let org = be_u64(&head_raw[1..VALKEY_ORG_PREFIX_LEN])?;
  if org == 0 {
    return None;
  }
  let org_gen = be_u64(&head_raw[VALKEY_ORG_PREFIX_LEN..VALKEY_GEN_PREFIX_LEN])?;
  let space = head_raw[VALKEY_GEN_PREFIX_LEN];
  if space != VALKEY_SPACE_IDENTITY && space != VALKEY_SPACE_ROTATION && space != VALKEY_SPACE_ADMIN
  {
    return None;
  }
  let db_id = be_u64(&head_raw[VALKEY_GEN_PREFIX_LEN + 1..VALKEY_DB_HEAD_LEN])?;
  Some((
    ValkeyDbHead::new(OrgId::new(org), org_gen, space, db_id),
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

/// Rejects the reserved org identifier before building its handle.
fn destroy_org(org: u64) -> Result<OrgId> {
  if org == 0 {
    return Err(Error::Scope("valkey range uses the reserved org"));
  }
  Ok(OrgId::new(org))
}

/// Rejects the admin generation wherever an interval names one.
fn check_destroy_org_gen(org_gen: u64) -> Result<()> {
  if org_gen == VALKEY_ADMIN_ORG_GEN {
    return Err(Error::Scope("valkey range targets admin generation"));
  }
  Ok(())
}

/// Rejects every space except the identity and rotation business spaces.
fn check_destroy_space(space: u8) -> Result<()> {
  if !matches!(space, VALKEY_SPACE_IDENTITY | VALKEY_SPACE_ROTATION) {
    return Err(Error::Scope("valkey range targets non-business space"));
  }
  Ok(())
}

/// Parses one database head and applies the shared destroy guards.
fn parse_destroy_db_head(start: &[u8]) -> Result<(ValkeyDbHead, &[u8])> {
  let (head, rest) = parse_valkey_db_head(start).ok_or(Error::Scope(
    "valkey range uses reserved org or unknown space",
  ))?;
  check_destroy_org_gen(head.org_gen)?;
  check_destroy_space(head.space)?;
  Ok((head, rest))
}

/// Validates and parses one half-open Valkey range authorized for `delete_range`.
///
/// Only four exact half-open intervals are legal:
/// - Whole org: `[v{oid}, prefix_end(v{oid}))`
/// - Org generation: `[v{oid}{gen}, prefix_end(v{oid}{gen}))`
/// - Physical database: `[v{oid}{gen}{space}{db}, prefix_end(v{oid}{gen}{space}{db}))`
/// - Container version: `[v{oid}{gen}{space}{db}V{biject(ver)}, prefix_end(...))`
///
/// Rejecting `Control` keys, org `0`, the admin org generation and space,
/// non-business spaces, metadata prefixes (`M`/`S`), sub-family prefixes, and
/// any end key not equal to the strict prefix successor prevents range
/// destruction from ever touching a `SYS_VALKEY_*` table, admin metadata, or an
/// adjacent org, generation, database, or version.
pub fn parse_valkey_destroy_scope(start: &[u8], end: &[u8]) -> Result<ValkeyDestroyScope> {
  if valkey_key_domain(start) != Some(ValkeyDomain::Data) {
    return Err(Error::Scope(
      "valkey destroy range does not target data domain",
    ));
  }
  let want_end = prefix_end(start).ok_or(Error::Scope("valkey destroy prefix has no successor"))?;
  if end != want_end.as_slice() {
    return Err(Error::Scope(
      "valkey range is not the exact half-open interval",
    ));
  }
  match start.len() {
    VALKEY_ORG_PREFIX_LEN => {
      let org = be_u64(&start[1..VALKEY_ORG_PREFIX_LEN])
        .ok_or(Error::Scope("malformed valkey org range"))?;
      Ok(ValkeyDestroyScope::Org {
        org_id: destroy_org(org)?,
      })
    }
    VALKEY_GEN_PREFIX_LEN => {
      let org = be_u64(&start[1..VALKEY_ORG_PREFIX_LEN])
        .ok_or(Error::Scope("malformed valkey generation range"))?;
      let org_id = destroy_org(org)?;
      let org_gen = be_u64(&start[VALKEY_ORG_PREFIX_LEN..VALKEY_GEN_PREFIX_LEN])
        .ok_or(Error::Scope("malformed valkey generation range"))?;
      check_destroy_org_gen(org_gen)?;
      Ok(ValkeyDestroyScope::OrgGen { org_id, org_gen })
    }
    VALKEY_DB_HEAD_LEN => {
      let (head, rest) = parse_destroy_db_head(start)?;
      if !rest.is_empty() {
        return Err(Error::Scope("malformed valkey database range"));
      }
      Ok(ValkeyDestroyScope::Db {
        org_id: head.org_id,
        org_gen: head.org_gen,
        space: head.space,
        db_id: head.db_id,
      })
    }
    VALKEY_VERSION_START_LEN => {
      let (head, rest) = parse_destroy_db_head(start)?;
      if rest.first() != Some(&VALKEY_VERSION_TAG) {
        return Err(Error::Scope(
          "valkey range does not name one version interval",
        ));
      }
      let ver_raw = be_u64(&rest[1..]).ok_or(Error::Scope("malformed valkey version range"))?;
      Ok(ValkeyDestroyScope::Version {
        org_id: head.org_id,
        org_gen: head.org_gen,
        space: head.space,
        db_id: head.db_id,
        version: unbiject64(ver_raw),
      })
    }
    _ => Err(Error::Scope(
      "valkey range does not name an org, generation, database, or version",
    )),
  }
}

/// Validates one Valkey logical destroy range `[start, end)`.
#[inline]
pub fn validate_valkey_destroy_range(start: &[u8], end: &[u8]) -> Result<()> {
  parse_valkey_destroy_scope(start, end).map(|_| ())
}

/// Whether `[start, end)` is exactly one org namespace.
pub fn is_valkey_org_bounds(start: &[u8], end: &[u8]) -> bool {
  matches!(
    parse_valkey_destroy_scope(start, end),
    Ok(ValkeyDestroyScope::Org { .. })
  )
}

/// Whether `[start, end)` is exactly one org generation interval.
pub fn is_valkey_gen_range(start: &[u8], end: &[u8]) -> bool {
  matches!(
    parse_valkey_destroy_scope(start, end),
    Ok(ValkeyDestroyScope::OrgGen { .. })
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
