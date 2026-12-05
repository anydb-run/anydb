//! Reserved `<prefix>_sys` tenant tables and byte-comparable key layout.
//!
//! Every row follows `b't' || encode_i64(sys_table_id) || b"_r"` and leads with
//! a one-byte row tag. Tenant and role names have globally unique index rows so
//! two stateless compute nodes can never commit the same name: TiKV rejects the
//! conflicting index write. The reserved range starts above the catalog tables
//! and stays inside the `[1, 64)` metadata window.

use core::str;

use anydb_base::{EngineKind, KeyBound, KeyRange, RoleId, TenantId, Tso};
use anydb_tuple::{ID_LEN, PREFIX_LEN, RECORD_PREFIX_SEP, TABLE_PREFIX, decode_i64, encode_i64};

use crate::cache::TenantInvalidation;

/// Tenant metadata rows in `<prefix>_sys`.
pub const SYS_TENANT: i64 = 16;
/// Per-engine allocation rows in `<prefix>_sys`.
pub const SYS_TENANT_ALLOC: i64 = 17;
/// Tenant role rows (including credentials) in `<prefix>_sys`.
pub const SYS_TENANT_ROLE: i64 = 18;
/// Tenant ACL rows (including credentials) in `<prefix>_sys`.
pub const SYS_TENANT_ACL: i64 = 19;
/// Platform role bindings in `<prefix>_sys`.
pub const SYS_TENANT_BINDING: i64 = 20;
/// Durable per-node connection-quota slices in `<prefix>_sys`.
///
/// This table sits outside [`tenant_stream_range`] on purpose: a quota slice
/// update must not invalidate the cached tenant snapshot.
pub const SYS_CONN_LEASE: i64 = 21;
/// Exclusive end of the tenant control-plane table range.
pub const TENANT_TABLE_END: i64 = 21;

/// Handle tag of one primary tenant row.
const TENANT_MAIN_TAG: u8 = b'r';
/// Handle tag of the unique tenant-name index row.
const TENANT_NAME_TAG: u8 = b'n';
/// Handle tag of one primary tenant role row.
const ROLE_MAIN_TAG: u8 = b'r';
/// Handle tag of the unique engine-local role-name index row.
const ROLE_NAME_TAG: u8 = b'n';

/// Builds `b't' || encode_i64(table_id) || b"_r"` with exact tail capacity.
#[inline]
fn table_prefix_with(table_id: i64, tail_len: usize) -> Vec<u8> {
  let mut out = Vec::with_capacity(PREFIX_LEN + tail_len);
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(table_id));
  out.extend_from_slice(&RECORD_PREFIX_SEP);
  out
}

/// Builds the exclusive upper bound `b't' || encode_i64(table_id)`.
///
/// The nine-byte form sorts below every record (`_r`) and index (`_i`) key of
/// `table_id`, so a half-open range ending here excludes the whole table.
#[inline]
fn table_upper_bound(table_id: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + ID_LEN);
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(table_id));
  out
}

/// Key of one primary tenant row.
pub fn tenant_key(tenant_id: TenantId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT, 1 + ID_LEN);
  out.push(TENANT_MAIN_TAG);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out
}

/// Key of the unique tenant routing-name index row.
pub fn tenant_name_key(name: &str) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT, 1 + name.len());
  out.push(TENANT_NAME_TAG);
  out.extend_from_slice(name.as_bytes());
  out
}

/// Prefix covering every tenant row.
pub fn tenant_prefix() -> Vec<u8> {
  table_prefix_with(SYS_TENANT, 0)
}

/// Key of one engine allocation row.
pub fn engine_alloc_key(tenant_id: TenantId, engine: EngineKind) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_ALLOC, ID_LEN + 1);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(engine as u8);
  out
}

/// Prefix covering the engine allocations of one tenant.
pub fn engine_alloc_prefix(tenant_id: TenantId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_ALLOC, ID_LEN);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out
}

/// Key of one primary tenant role row.
pub fn tenant_role_key(tenant_id: TenantId, engine: EngineKind, role_id: RoleId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_ROLE, ID_LEN + 1 + 1 + ID_LEN);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(engine as u8);
  out.push(ROLE_MAIN_TAG);
  out.extend_from_slice(&role_id.get().to_be_bytes());
  out
}

/// Key of the unique engine-local role-name index row.
pub fn tenant_role_name_key(tenant_id: TenantId, engine: EngineKind, name: &str) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_ROLE, ID_LEN + 1 + 1 + name.len());
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(engine as u8);
  out.push(ROLE_NAME_TAG);
  out.extend_from_slice(name.as_bytes());
  out
}

/// Prefix covering the roles of one tenant.
pub fn tenant_role_prefix(tenant_id: TenantId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_ROLE, ID_LEN);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out
}

/// Key of one ACL row.
pub fn acl_key(tenant_id: TenantId, engine: EngineKind, role_id: RoleId, pattern: &str) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_ACL, ID_LEN + 1 + ID_LEN + pattern.len());
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(engine as u8);
  out.extend_from_slice(&role_id.get().to_be_bytes());
  out.extend_from_slice(pattern.as_bytes());
  out
}

/// Prefix covering the ACL rows of one tenant.
pub fn acl_prefix(tenant_id: TenantId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_ACL, ID_LEN);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out
}

/// Key of one platform role binding row.
pub fn platform_binding_key(tenant_id: TenantId, engine: EngineKind, role_id: RoleId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_BINDING, ID_LEN + 1 + ID_LEN);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(engine as u8);
  out.extend_from_slice(&role_id.get().to_be_bytes());
  out
}

/// Key of one durable per-node connection quota slice.
pub fn conn_lease_key(tenant_id: TenantId, engine: EngineKind, node_id: u32) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_CONN_LEASE, ID_LEN + 1 + 4);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(engine as u8);
  out.extend_from_slice(&node_id.to_be_bytes());
  out
}

/// Prefix covering every node quota slice of one tenant.
pub fn conn_lease_prefix(tenant_id: TenantId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_CONN_LEASE, ID_LEN);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out
}

/// Prefix covering the platform role bindings of one tenant.
pub fn platform_binding_prefix(tenant_id: TenantId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_BINDING, ID_LEN);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out
}

/// Whether `key` belongs to the tenant control-plane table range.
#[inline]
pub fn is_tenant_key(key: &[u8]) -> bool {
  table_id_of(key).is_some_and(|table_id| (SYS_TENANT..TENANT_TABLE_END).contains(&table_id))
}

/// Extracts the leading tenant id of one primary tenant-plane row.
///
/// The tenant-name index row carries its tenant id in the value, so it has no
/// key-embedded id and reports `None`.
pub fn tenant_id_of(key: &[u8]) -> Option<TenantId> {
  match table_id_of(key)? {
    SYS_TENANT => {
      let tag = *key.get(PREFIX_LEN)?;
      if tag != TENANT_MAIN_TAG {
        return None;
      }
      fixed_tenant_id(key, PREFIX_LEN + 1)
    }
    SYS_TENANT_ALLOC..=SYS_TENANT_BINDING => fixed_tenant_id(key, PREFIX_LEN),
    _ => None,
  }
}

/// Half-open range covering every tenant control-plane row.
pub fn tenant_stream_range() -> KeyRange {
  KeyRange::with_bound(
    KeyBound::Included(tenant_prefix()),
    KeyBound::Excluded(table_upper_bound(TENANT_TABLE_END)),
  )
}

/// Kind of one persisted tenant-plane row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TenantRowKind {
  /// Primary tenant metadata row.
  Tenant,
  /// Tenant-name unique index row.
  TenantName,
  /// Engine allocation row.
  Allocation,
  /// Primary role row.
  Role,
  /// Engine-local role-name unique index row.
  RoleName,
  /// ACL row.
  Acl,
  /// Platform role binding row.
  Binding,
}

/// Classifies one persisted tenant-plane key.
pub(crate) fn row_kind(key: &[u8]) -> Option<TenantRowKind> {
  match table_id_of(key)? {
    SYS_TENANT => match *key.get(PREFIX_LEN)? {
      TENANT_MAIN_TAG => Some(TenantRowKind::Tenant),
      TENANT_NAME_TAG => Some(TenantRowKind::TenantName),
      _ => None,
    },
    SYS_TENANT_ALLOC => Some(TenantRowKind::Allocation),
    SYS_TENANT_ROLE => match *key.get(PREFIX_LEN + ID_LEN + 1)? {
      ROLE_MAIN_TAG => Some(TenantRowKind::Role),
      ROLE_NAME_TAG => Some(TenantRowKind::RoleName),
      _ => None,
    },
    SYS_TENANT_ACL => Some(TenantRowKind::Acl),
    SYS_TENANT_BINDING => Some(TenantRowKind::Binding),
    _ => None,
  }
}

/// Parsed identity of one ACL row key.
pub(crate) type AclKeyParts<'a> = (TenantId, EngineKind, RoleId, &'a str);

/// Parses the tenant id of one primary tenant row.
pub(crate) fn parse_tenant_key(key: &[u8]) -> Option<TenantId> {
  if table_id_of(key)? != SYS_TENANT || *key.get(PREFIX_LEN)? != TENANT_MAIN_TAG {
    return None;
  }
  fixed_tenant_id(key, PREFIX_LEN + 1)
}

/// Parses the routing name of one tenant-name index row.
pub(crate) fn parse_tenant_name_key(key: &[u8]) -> Option<&str> {
  if table_id_of(key)? != SYS_TENANT || *key.get(PREFIX_LEN)? != TENANT_NAME_TAG {
    return None;
  }
  str::from_utf8(key.get(PREFIX_LEN + 1..)?).ok()
}

/// Parses the engine allocation identity of one allocation row.
pub(crate) fn parse_alloc_key(key: &[u8]) -> Option<(TenantId, EngineKind)> {
  if table_id_of(key)? != SYS_TENANT_ALLOC {
    return None;
  }
  let tenant_id = fixed_tenant_id(key, PREFIX_LEN)?;
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + ID_LEN)?)?;
  Some((tenant_id, engine))
}

/// Parses the role identity of one primary role row.
pub(crate) fn parse_role_key(key: &[u8]) -> Option<(TenantId, EngineKind, RoleId)> {
  if table_id_of(key)? != SYS_TENANT_ROLE {
    return None;
  }
  let tenant_id = fixed_tenant_id(key, PREFIX_LEN)?;
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + ID_LEN)?)?;
  if *key.get(PREFIX_LEN + ID_LEN + 1)? != ROLE_MAIN_TAG {
    return None;
  }
  let role_id = fixed_role_id(key, PREFIX_LEN + ID_LEN + 2)?;
  Some((tenant_id, engine, role_id))
}

/// Parses the engine-local role name of one role-name index row.
pub(crate) fn parse_role_name_key(key: &[u8]) -> Option<(TenantId, EngineKind, &str)> {
  if table_id_of(key)? != SYS_TENANT_ROLE {
    return None;
  }
  let tenant_id = fixed_tenant_id(key, PREFIX_LEN)?;
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + ID_LEN)?)?;
  if *key.get(PREFIX_LEN + ID_LEN + 1)? != ROLE_NAME_TAG {
    return None;
  }
  let name = str::from_utf8(key.get(PREFIX_LEN + ID_LEN + 2..)?).ok()?;
  Some((tenant_id, engine, name))
}

/// Parses the ACL identity of one ACL row.
pub(crate) fn parse_acl_key(key: &[u8]) -> Option<AclKeyParts<'_>> {
  if table_id_of(key)? != SYS_TENANT_ACL {
    return None;
  }
  let tenant_id = fixed_tenant_id(key, PREFIX_LEN)?;
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + ID_LEN)?)?;
  let role_id = fixed_role_id(key, PREFIX_LEN + ID_LEN + 1)?;
  let pattern = str::from_utf8(key.get(PREFIX_LEN + ID_LEN + 1 + ID_LEN..)?).ok()?;
  Some((tenant_id, engine, role_id, pattern))
}

/// Parses the binding identity of one platform binding row.
pub(crate) fn parse_binding_key(key: &[u8]) -> Option<(TenantId, EngineKind, RoleId)> {
  if table_id_of(key)? != SYS_TENANT_BINDING {
    return None;
  }
  let tenant_id = fixed_tenant_id(key, PREFIX_LEN)?;
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + ID_LEN)?)?;
  let role_id = fixed_role_id(key, PREFIX_LEN + ID_LEN + 1)?;
  Some((tenant_id, engine, role_id))
}

/// Reads a big-endian tenant id at `offset` with an exact eight-byte bound.
fn fixed_tenant_id(key: &[u8], offset: usize) -> Option<TenantId> {
  let raw = key.get(offset..offset + ID_LEN)?;
  let raw: [u8; ID_LEN] = raw.try_into().ok()?;
  Some(TenantId::new(u64::from_be_bytes(raw)))
}

/// Reads a big-endian role id at `offset` with an exact eight-byte bound.
fn fixed_role_id(key: &[u8], offset: usize) -> Option<RoleId> {
  let raw = key.get(offset..offset + ID_LEN)?;
  let raw: [u8; ID_LEN] = raw.try_into().ok()?;
  Some(RoleId::new(u64::from_be_bytes(raw)))
}

/// Physical table id encoded at the start of `key`.
///
/// The record separator is validated, so truncated keys, index keys and keys
/// with a malformed separator never reach the tenant classification below.
fn table_id_of(key: &[u8]) -> Option<i64> {
  if key.len() < PREFIX_LEN || key.first().copied()? != TABLE_PREFIX {
    return None;
  }
  if key.get(1 + ID_LEN..PREFIX_LEN)? != RECORD_PREFIX_SEP {
    return None;
  }
  decode_i64(key.get(1..1 + ID_LEN)?).ok()
}

/// CDC projection helper for the tenant control plane.
///
/// The shared `engine/cdc` layer feeds committed keys through
/// [`TenantStream::invalidation`]; the resulting `Copy` message is applied by
/// [`crate::TenantPlane::apply_invalidation`] on every worker core.
pub struct TenantStream;

impl TenantStream {
  /// Observed key range of every tenant control-plane table.
  #[inline]
  pub fn range() -> KeyRange {
    tenant_stream_range()
  }

  /// Projects one committed key into a tenant invalidation message.
  #[inline]
  pub fn invalidation(key: &[u8], commit_ts: Tso) -> Option<TenantInvalidation> {
    tenant_id_of(key).map(|tenant_id| TenantInvalidation {
      tenant_id,
      commit_ts,
    })
  }
}
