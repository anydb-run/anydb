//! Reserved `<prefix>_sys` tenant tables and byte-comparable key layout.
//!
//! Every row follows `b't' || encode_i64(sys_table_id) || b"_r"` and leads with
//! the fixed-width tenant id, so TiKV transactions, Row v2 and CDC all see the
//! tenant plane as ordinary system tables. The reserved range starts above the
//! catalog tables and stays inside the `[1, 64)` metadata window.

use anydb_base::{EngineKind, KeyBound, KeyRange, TenantId};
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
/// Exclusive end of the tenant control-plane table range.
pub const TENANT_TABLE_END: i64 = 21;

/// Builds `b't' || encode_i64(table_id) || b"_r"`.
fn table_prefix(table_id: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(PREFIX_LEN);
  out.push(TABLE_PREFIX);
  out.extend_from_slice(&encode_i64(table_id));
  out.extend_from_slice(&RECORD_PREFIX_SEP);
  out
}

/// Key of one tenant row.
pub fn tenant_key(tenant_id: TenantId) -> Vec<u8> {
  let mut out = table_prefix(SYS_TENANT);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out
}

/// Prefix covering every tenant row.
pub fn tenant_prefix() -> Vec<u8> {
  table_prefix(SYS_TENANT)
}

/// Key of one engine allocation row.
pub fn engine_alloc_key(tenant_id: TenantId, engine: EngineKind) -> Vec<u8> {
  let mut out = table_prefix(SYS_TENANT_ALLOC);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(engine as u8);
  out
}

/// Prefix covering the engine allocations of one tenant.
pub fn engine_alloc_prefix(tenant_id: TenantId) -> Vec<u8> {
  let mut out = table_prefix(SYS_TENANT_ALLOC);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out
}

/// Key of one tenant role row.
pub fn tenant_role_key(tenant_id: TenantId, engine: EngineKind, role_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_TENANT_ROLE);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(engine as u8);
  out.extend_from_slice(&role_id.to_be_bytes());
  out
}

/// Prefix covering the roles of one tenant.
pub fn tenant_role_prefix(tenant_id: TenantId) -> Vec<u8> {
  let mut out = table_prefix(SYS_TENANT_ROLE);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out
}

/// Key of one ACL row.
pub fn acl_key(tenant_id: TenantId, engine: EngineKind, role_id: u64, pattern: &str) -> Vec<u8> {
  let mut out = table_prefix(SYS_TENANT_ACL);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(engine as u8);
  out.extend_from_slice(&role_id.to_be_bytes());
  out.extend_from_slice(pattern.as_bytes());
  out
}

/// Prefix covering the ACL rows of one tenant.
pub fn acl_prefix(tenant_id: TenantId) -> Vec<u8> {
  let mut out = table_prefix(SYS_TENANT_ACL);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out
}

/// Key of one platform role binding row.
pub fn platform_binding_key(tenant_id: TenantId, role_id: u64) -> Vec<u8> {
  let mut out = table_prefix(SYS_TENANT_BINDING);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(&role_id.to_be_bytes());
  out
}

/// Prefix covering the platform role bindings of one tenant.
pub fn platform_binding_prefix(tenant_id: TenantId) -> Vec<u8> {
  let mut out = table_prefix(SYS_TENANT_BINDING);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out
}

/// Whether `key` belongs to the tenant control-plane table range.
#[inline]
pub fn is_tenant_key(key: &[u8]) -> bool {
  table_id_of(key).is_some_and(|table_id| (SYS_TENANT..TENANT_TABLE_END).contains(&table_id))
}

/// Extracts the leading tenant id of one tenant-plane key.
pub fn tenant_id_of(key: &[u8]) -> Option<TenantId> {
  if !is_tenant_key(key) {
    return None;
  }
  let raw = key.get(PREFIX_LEN..PREFIX_LEN + ID_LEN)?;
  let bytes: [u8; ID_LEN] = raw.try_into().ok()?;
  Some(TenantId::new(u64::from_be_bytes(bytes)))
}

/// Half-open range covering every tenant control-plane row.
pub fn tenant_stream_range() -> KeyRange {
  KeyRange::with_bound(
    KeyBound::Included(table_prefix(SYS_TENANT)),
    KeyBound::Excluded(table_prefix(TENANT_TABLE_END)),
  )
}

/// Kind of one persisted tenant-plane row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TenantRowKind {
  /// Tenant metadata row.
  Tenant,
  /// Engine allocation row.
  Allocation,
  /// Role row.
  Role,
  /// ACL row.
  Acl,
  /// Platform role binding row.
  Binding,
}

/// Classifies one persisted tenant-plane key.
pub(crate) fn row_kind(key: &[u8]) -> Option<TenantRowKind> {
  Some(match table_id_of(key)? {
    SYS_TENANT => TenantRowKind::Tenant,
    SYS_TENANT_ALLOC => TenantRowKind::Allocation,
    SYS_TENANT_ROLE => TenantRowKind::Role,
    SYS_TENANT_ACL => TenantRowKind::Acl,
    SYS_TENANT_BINDING => TenantRowKind::Binding,
    _ => return None,
  })
}

/// Physical table id encoded at the start of `key`.
fn table_id_of(key: &[u8]) -> Option<i64> {
  let raw = key.strip_prefix(&[TABLE_PREFIX])?;
  decode_i64(raw).ok()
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
  pub fn invalidation(key: &[u8]) -> Option<TenantInvalidation> {
    tenant_id_of(key).map(|tenant_id| TenantInvalidation { tenant_id })
  }
}
