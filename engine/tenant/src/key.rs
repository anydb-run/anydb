//! Reserved `<prefix>_sys` tenant tables and byte-comparable key layout.
//!
//! Every tenant row follows `b't' || encode_i64(sys_table_id) || b"_r"` and
//! leads with a one-byte row tag. Tenant and role names have globally unique
//! index rows so two stateless compute nodes can never commit the same name:
//! TiKV rejects the conflicting index write. The control-plane tables stay
//! inside the `[1, 64)` metadata window. Durable connection-quota leases use a
//! separate table above [`META_STREAM_END`] because a hot lease rewrite must
//! never invalidate the cached tenant snapshot.

use core::str;

use anydb_base::{DatabaseId, EngineKind, KeyBound, KeyRange, NodeId, RoleId, TenantId, Tso};
use anydb_catalog::{META_STREAM_END, table_boundary, table_id_of, table_prefix_with};
use anydb_tuple::{ID_LEN, PREFIX_LEN, RECORD_PREFIX_SEP};

use crate::{
  cache::TenantInvalidation,
  error::{Error, Result},
};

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
/// Generic protocol ACL documents keyed by `(tenant, engine, kind, name)`.
pub const SYS_TENANT_ACL_DOC: i64 = 21;
/// Durable per-node connection-quota slices in `<prefix>_sys`.
///
/// Slot `71` sits above the CDC metadata window, so a quota slice rewrite never
/// reaches [`tenant_stream_range`] or `anydb_catalog::meta_stream_range`.
pub const SYS_CONN_LEASE: i64 = 71;
/// Exclusive end of the tenant control-plane table range.
pub const TENANT_TABLE_END: i64 = 22;

const _: () = assert!(TENANT_TABLE_END <= META_STREAM_END);
const _: () = assert!(SYS_CONN_LEASE >= META_STREAM_END);

/// Handle tag of one primary tenant row.
const TENANT_MAIN_TAG: u8 = b'r';
/// Handle tag of the unique tenant-name index row.
const TENANT_NAME_TAG: u8 = b'n';
/// Handle tag of one primary tenant role row.
const ROLE_MAIN_TAG: u8 = b'r';
/// Handle tag of the unique engine-local role-name index row.
const ROLE_NAME_TAG: u8 = b'n';
/// Handle tag of one forward role-membership edge (`role -> member`).
const ROLE_MEMBER_TAG: u8 = b'm';
/// Handle tag of one reverse role-membership edge (`member -> role`).
const ROLE_MEMBER_REV_TAG: u8 = b'x';

/// Handle tag of a connection-quota fence row.
const LEASE_FENCE_TAG: u8 = b'f';
/// Handle tag of a connection-quota node-slice row.
const LEASE_SLICE_TAG: u8 = b's';
/// Scope tag of a tenant-wide quota.
const LEASE_SCOPE_TENANT: u8 = b't';
/// Scope tag of an engine-wide quota.
const LEASE_SCOPE_ENGINE: u8 = b'e';
/// Scope tag of a database-wide quota.
const LEASE_SCOPE_DATABASE: u8 = b'd';
/// Scope tag of a role-wide quota.
const LEASE_SCOPE_ROLE: u8 = b'r';

/// One of the four connection-quota dimensions.
///
/// Every layer owns its own slice keyspace, so a node that only holds an engine
/// slice cannot accidentally satisfy a tenant, database or role layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConnLeaseScope {
  /// Connections counted across every engine of one tenant.
  Tenant {
    /// Tenant owning the quota.
    tenant_id: TenantId,
  },
  /// Connections counted for one engine of one tenant.
  Engine {
    /// Tenant owning the quota.
    tenant_id: TenantId,
    /// Protocol engine whose connections are counted.
    engine: EngineKind,
  },
  /// Connections counted for one database of one engine.
  Database {
    /// Tenant owning the quota.
    tenant_id: TenantId,
    /// Protocol engine whose connections are counted.
    engine: EngineKind,
    /// Logical database identifier.
    db_id: DatabaseId,
  },
  /// Connections counted for one role of one engine.
  Role {
    /// Tenant owning the quota.
    tenant_id: TenantId,
    /// Protocol engine whose connections are counted.
    engine: EngineKind,
    /// Engine-local role identifier.
    role_id: RoleId,
  },
}

impl ConnLeaseScope {
  /// Tenant owning this quota scope.
  #[inline]
  pub const fn tenant_id(self) -> TenantId {
    match self {
      Self::Tenant { tenant_id }
      | Self::Engine { tenant_id, .. }
      | Self::Database { tenant_id, .. }
      | Self::Role { tenant_id, .. } => tenant_id,
    }
  }

  /// Scope discriminator byte.
  #[inline]
  const fn tag(self) -> u8 {
    match self {
      Self::Tenant { .. } => LEASE_SCOPE_TENANT,
      Self::Engine { .. } => LEASE_SCOPE_ENGINE,
      Self::Database { .. } => LEASE_SCOPE_DATABASE,
      Self::Role { .. } => LEASE_SCOPE_ROLE,
    }
  }

  /// Byte length of the scope body after the tenant id and scope tag.
  #[inline]
  const fn body_len(self) -> usize {
    match self {
      Self::Tenant { .. } => 0,
      Self::Engine { .. } => 1,
      Self::Database { .. } | Self::Role { .. } => 1 + ID_LEN,
    }
  }

  /// Appends the scope body after the tenant id and scope tag.
  #[inline]
  fn push_body(self, out: &mut Vec<u8>) {
    match self {
      Self::Tenant { .. } => {}
      Self::Engine { engine, .. } => out.push(engine as u8),
      Self::Database { engine, db_id, .. } => {
        out.push(engine as u8);
        out.extend_from_slice(&db_id.get().to_be_bytes());
      }
      Self::Role {
        engine, role_id, ..
      } => {
        out.push(engine as u8);
        out.extend_from_slice(&role_id.get().to_be_bytes());
      }
    }
  }
}

/// Kind of one parsed connection-quota row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConnLeaseRow {
  /// Fence row carrying the monotonic scope generation.
  Fence,
  /// Slice row owned by one compute node.
  Slice(NodeId),
}

/// Builds the shared lease prefix with room for `tail` trailer bytes.
#[inline]
fn lease_prefix_with(scope: ConnLeaseScope, tail: usize) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_CONN_LEASE, ID_LEN + 1 + scope.body_len() + tail);
  out.extend_from_slice(&scope.tenant_id().get().to_be_bytes());
  out.push(scope.tag());
  scope.push_body(&mut out);
  out
}

/// Key of one node connection-quota slice.
pub fn conn_lease_key(scope: ConnLeaseScope, node_id: NodeId) -> Vec<u8> {
  let mut out = lease_prefix_with(scope, 1 + ID_LEN);
  out.push(LEASE_SLICE_TAG);
  out.extend_from_slice(&node_id.get().to_be_bytes());
  out
}

/// Key of the fence row shared by every node slice of one scope.
pub fn conn_lease_fence_key(scope: ConnLeaseScope) -> Vec<u8> {
  let mut out = lease_prefix_with(scope, 1);
  out.push(LEASE_FENCE_TAG);
  out
}

/// Prefix covering every row of one quota scope.
pub fn conn_lease_scope_prefix(scope: ConnLeaseScope) -> Vec<u8> {
  lease_prefix_with(scope, 0)
}

/// Prefix covering every quota scope of one tenant.
pub fn conn_lease_tenant_prefix(tenant_id: TenantId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_CONN_LEASE, ID_LEN);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out
}

/// Parses one connection-quota key into its scope and row kind.
pub fn parse_conn_lease_key(key: &[u8]) -> Option<(ConnLeaseScope, ConnLeaseRow)> {
  if record_table_id_of(key)? != SYS_CONN_LEASE {
    return None;
  }
  let tenant_id = fixed_tenant_id(key, PREFIX_LEN)?;
  let scope_tag = *key.get(PREFIX_LEN + ID_LEN)?;
  let body = PREFIX_LEN + ID_LEN + 1;
  let (scope, row_offset) = match scope_tag {
    LEASE_SCOPE_TENANT => (ConnLeaseScope::Tenant { tenant_id }, body),
    LEASE_SCOPE_ENGINE => {
      let engine = EngineKind::from_tag(*key.get(body)?)?;
      (ConnLeaseScope::Engine { tenant_id, engine }, body + 1)
    }
    LEASE_SCOPE_DATABASE => {
      let engine = EngineKind::from_tag(*key.get(body)?)?;
      let db_id = DatabaseId::new(read_u64(key, body + 1)?);
      (
        ConnLeaseScope::Database {
          tenant_id,
          engine,
          db_id,
        },
        body + 1 + ID_LEN,
      )
    }
    LEASE_SCOPE_ROLE => {
      let engine = EngineKind::from_tag(*key.get(body)?)?;
      let role_id = RoleId::new(read_u64(key, body + 1)?);
      (
        ConnLeaseScope::Role {
          tenant_id,
          engine,
          role_id,
        },
        body + 1 + ID_LEN,
      )
    }
    _ => return None,
  };
  match *key.get(row_offset)? {
    LEASE_FENCE_TAG if key.len() == row_offset + 1 => Some((scope, ConnLeaseRow::Fence)),
    LEASE_SLICE_TAG if key.len() == row_offset + 1 + ID_LEN => {
      let node_id = NodeId::new(read_u64(key, row_offset + 1)?)?;
      Some((scope, ConnLeaseRow::Slice(node_id)))
    }
    _ => None,
  }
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

/// Prefix covering only the primary role rows of one engine inside a tenant.
pub fn tenant_role_main_prefix(tenant_id: TenantId, engine: EngineKind) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_ROLE, ID_LEN + 1 + 1);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(engine as u8);
  out.push(ROLE_MAIN_TAG);
  out
}

/// Builds one forward membership edge key `(tenant, 'm', engine, role, member)`.
pub fn tenant_role_member_key(
  tenant_id: TenantId,
  engine: EngineKind,
  role_id: RoleId,
  member_id: RoleId,
) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_ROLE, ID_LEN + 1 + 1 + ID_LEN + ID_LEN);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(ROLE_MEMBER_TAG);
  out.push(engine as u8);
  out.extend_from_slice(&role_id.get().to_be_bytes());
  out.extend_from_slice(&member_id.get().to_be_bytes());
  out
}

/// Builds one reverse membership edge key `(tenant, 'x', engine, member, role)`.
pub fn tenant_role_member_rev_key(
  tenant_id: TenantId,
  engine: EngineKind,
  member_id: RoleId,
  role_id: RoleId,
) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_ROLE, ID_LEN + 1 + 1 + ID_LEN + ID_LEN);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(ROLE_MEMBER_REV_TAG);
  out.push(engine as u8);
  out.extend_from_slice(&member_id.get().to_be_bytes());
  out.extend_from_slice(&role_id.get().to_be_bytes());
  out
}

/// Prefix covering every forward membership edge of one tenant.
pub fn tenant_role_member_tenant_prefix(tenant_id: TenantId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_ROLE, ID_LEN + 1);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(ROLE_MEMBER_TAG);
  out
}

/// Prefix covering every member granted one role.
pub fn tenant_role_member_prefix(
  tenant_id: TenantId,
  engine: EngineKind,
  role_id: RoleId,
) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_ROLE, ID_LEN + 1 + 1 + ID_LEN);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(ROLE_MEMBER_TAG);
  out.push(engine as u8);
  out.extend_from_slice(&role_id.get().to_be_bytes());
  out
}

/// Prefix covering every role granted to one member.
pub fn tenant_role_member_rev_prefix(
  tenant_id: TenantId,
  engine: EngineKind,
  member_id: RoleId,
) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_ROLE, ID_LEN + 1 + 1 + ID_LEN);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(ROLE_MEMBER_REV_TAG);
  out.push(engine as u8);
  out.extend_from_slice(&member_id.get().to_be_bytes());
  out
}

/// Parsed identity of one membership edge.
///
/// The boolean is `true` for the reverse (`member -> role`) edge.
pub(crate) type RoleMemberKeyTuple = (TenantId, EngineKind, RoleId, RoleId, bool);

/// Parses one forward or reverse membership edge key.
pub(crate) fn parse_role_member_key(key: &[u8]) -> Option<RoleMemberKeyTuple> {
  if record_table_id_of(key)? != SYS_TENANT_ROLE {
    return None;
  }
  let tenant_id = fixed_tenant_id(key, PREFIX_LEN)?;
  let tag = *key.get(PREFIX_LEN + ID_LEN)?;
  let rev = match tag {
    ROLE_MEMBER_TAG => false,
    ROLE_MEMBER_REV_TAG => true,
    _ => return None,
  };
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + ID_LEN + 1)?)?;
  let first = fixed_role_id(key, PREFIX_LEN + ID_LEN + 2)?;
  let second = fixed_role_id(key, PREFIX_LEN + ID_LEN + 2 + ID_LEN)?;
  if key.len() != PREFIX_LEN + ID_LEN + 2 + 2 * ID_LEN {
    return None;
  }
  Some(if rev {
    (tenant_id, engine, second, first, true)
  } else {
    (tenant_id, engine, first, second, false)
  })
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

/// Prefix covering the platform role bindings of one tenant.
pub fn platform_binding_prefix(tenant_id: TenantId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_BINDING, ID_LEN);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out
}

/// Key of one generic ACL document: `(tenant, engine, kind, name)`.
pub fn acl_doc_key(tenant_id: TenantId, engine: EngineKind, kind: u8, name: &str) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_ACL_DOC, ID_LEN + 1 + 1 + name.len());
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(engine as u8);
  out.push(kind);
  out.extend_from_slice(name.as_bytes());
  out
}

/// Prefix covering every ACL document of one tenant across all engines.
pub fn acl_doc_tenant_prefix(tenant_id: TenantId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_ACL_DOC, ID_LEN);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out
}

/// Prefix covering every ACL document of one engine inside a tenant.
pub fn acl_doc_prefix(tenant_id: TenantId, engine: EngineKind) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_TENANT_ACL_DOC, ID_LEN + 1);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.push(engine as u8);
  out
}

/// Parsed identity of one generic ACL document key.
pub type AclDocKeyTuple<'a> = (TenantId, EngineKind, u8, &'a str);

/// Parses one ACL document key into `(tenant, engine, kind, name)`.
pub fn parse_acl_doc_key(key: &[u8]) -> Option<AclDocKeyTuple<'_>> {
  if record_table_id_of(key)? != SYS_TENANT_ACL_DOC {
    return None;
  }
  let tenant_id = fixed_tenant_id(key, PREFIX_LEN)?;
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + ID_LEN)?)?;
  let kind = *key.get(PREFIX_LEN + ID_LEN + 1)?;
  let name = str::from_utf8(key.get(PREFIX_LEN + ID_LEN + 2..)?).ok()?;
  Some((tenant_id, engine, kind, name))
}

/// Whether `key` belongs to the tenant control-plane table range.
#[inline]
pub fn is_tenant_key(key: &[u8]) -> bool {
  record_table_id_of(key).is_some_and(|table_id| (SYS_TENANT..TENANT_TABLE_END).contains(&table_id))
}

/// Extracts the leading tenant id of one primary tenant-plane row.
///
/// The tenant-name index row carries its tenant id in the value, so it has no
/// key-embedded id and reports `None`.
pub fn tenant_id_of(key: &[u8]) -> Option<TenantId> {
  match record_table_id_of(key)? {
    SYS_TENANT => {
      let tag = *key.get(PREFIX_LEN)?;
      if tag != TENANT_MAIN_TAG {
        return None;
      }
      fixed_tenant_id(key, PREFIX_LEN + 1)
    }
    SYS_TENANT_ALLOC..TENANT_TABLE_END => fixed_tenant_id(key, PREFIX_LEN),
    _ => None,
  }
}

/// Half-open range covering every tenant control-plane row.
pub fn tenant_stream_range() -> KeyRange {
  KeyRange::with_bound(
    KeyBound::Included(tenant_prefix()),
    KeyBound::Excluded(table_boundary(TENANT_TABLE_END)),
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
  /// Forward or reverse role-membership edge row.
  RoleMember,
  /// ACL row.
  Acl,
  /// Platform role binding row.
  Binding,
  /// Generic ACL document row.
  AclDoc,
}

/// Classifies one persisted tenant-plane key.
pub(crate) fn row_kind(key: &[u8]) -> Option<TenantRowKind> {
  match record_table_id_of(key)? {
    SYS_TENANT => match *key.get(PREFIX_LEN)? {
      TENANT_MAIN_TAG => Some(TenantRowKind::Tenant),
      TENANT_NAME_TAG => Some(TenantRowKind::TenantName),
      _ => None,
    },
    SYS_TENANT_ALLOC => Some(TenantRowKind::Allocation),
    SYS_TENANT_ROLE => match *key.get(PREFIX_LEN + ID_LEN)? {
      ROLE_MEMBER_TAG | ROLE_MEMBER_REV_TAG => Some(TenantRowKind::RoleMember),
      _ => match *key.get(PREFIX_LEN + ID_LEN + 1)? {
        ROLE_MAIN_TAG => Some(TenantRowKind::Role),
        ROLE_NAME_TAG => Some(TenantRowKind::RoleName),
        _ => None,
      },
    },
    SYS_TENANT_ACL => Some(TenantRowKind::Acl),
    SYS_TENANT_BINDING => Some(TenantRowKind::Binding),
    SYS_TENANT_ACL_DOC => Some(TenantRowKind::AclDoc),
    _ => None,
  }
}

/// Parsed identity of one ACL row key.
pub(crate) type AclKeyTuple<'a> = (TenantId, EngineKind, RoleId, &'a str);

/// Parses the tenant id of one primary tenant row.
pub(crate) fn parse_tenant_key(key: &[u8]) -> Option<TenantId> {
  if record_table_id_of(key)? != SYS_TENANT || *key.get(PREFIX_LEN)? != TENANT_MAIN_TAG {
    return None;
  }
  fixed_tenant_id(key, PREFIX_LEN + 1)
}

/// Parses the routing name of one tenant-name index row.
pub(crate) fn parse_tenant_name_key(key: &[u8]) -> Option<&str> {
  if record_table_id_of(key)? != SYS_TENANT || *key.get(PREFIX_LEN)? != TENANT_NAME_TAG {
    return None;
  }
  str::from_utf8(key.get(PREFIX_LEN + 1..)?).ok()
}

/// Parses the engine allocation identity of one allocation row.
pub(crate) fn parse_alloc_key(key: &[u8]) -> Option<(TenantId, EngineKind)> {
  if record_table_id_of(key)? != SYS_TENANT_ALLOC {
    return None;
  }
  let tenant_id = fixed_tenant_id(key, PREFIX_LEN)?;
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + ID_LEN)?)?;
  Some((tenant_id, engine))
}

/// Parses the role identity of one primary role row.
pub(crate) fn parse_role_key(key: &[u8]) -> Option<(TenantId, EngineKind, RoleId)> {
  if record_table_id_of(key)? != SYS_TENANT_ROLE {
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
  if record_table_id_of(key)? != SYS_TENANT_ROLE {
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
pub(crate) fn parse_acl_key(key: &[u8]) -> Option<AclKeyTuple<'_>> {
  if record_table_id_of(key)? != SYS_TENANT_ACL {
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
  if record_table_id_of(key)? != SYS_TENANT_BINDING {
    return None;
  }
  let tenant_id = fixed_tenant_id(key, PREFIX_LEN)?;
  let engine = EngineKind::from_tag(*key.get(PREFIX_LEN + ID_LEN)?)?;
  let role_id = fixed_role_id(key, PREFIX_LEN + ID_LEN + 1)?;
  Some((tenant_id, engine, role_id))
}

/// Reads a big-endian tenant id at `offset` with an exact eight-byte bound.
fn fixed_tenant_id(key: &[u8], offset: usize) -> Option<TenantId> {
  Some(TenantId::new(read_u64(key, offset)?))
}

/// Reads a big-endian role id at `offset` with an exact eight-byte bound.
fn fixed_role_id(key: &[u8], offset: usize) -> Option<RoleId> {
  Some(RoleId::new(read_u64(key, offset)?))
}

/// Reads one big-endian `u64` at `offset` with an exact eight-byte bound.
fn read_u64(key: &[u8], offset: usize) -> Option<u64> {
  decode_u64_be(key.get(offset..offset + ID_LEN)?).ok()
}

/// Decodes one exact eight-byte big-endian `u64` shared by every tenant row
/// parser and codec.
pub(crate) fn decode_u64_be(raw: &[u8]) -> Result<u64> {
  let raw: [u8; ID_LEN] = raw.try_into().map_err(|_| Error::CorruptValue)?;
  Ok(u64::from_be_bytes(raw))
}

/// Physical table id encoded at the start of one record key.
///
/// The record separator is validated, so truncated keys, index keys and keys
/// with a malformed separator never reach the tenant classification above.
fn record_table_id_of(key: &[u8]) -> Option<i64> {
  let table_id = table_id_of(key)?;
  if key.get(1 + ID_LEN..PREFIX_LEN)? != RECORD_PREFIX_SEP {
    return None;
  }
  Some(table_id)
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
  ///
  /// The routing-name index row invalidates the name hash and the primary or
  /// child rows invalidate the tenant. Connection-quota rows never invalidate a
  /// tenant snapshot.
  #[inline]
  pub fn invalidation(key: &[u8], commit_ts: Tso) -> Option<TenantInvalidation> {
    match record_table_id_of(key)? {
      SYS_TENANT => match *key.get(PREFIX_LEN)? {
        TENANT_MAIN_TAG => {
          parse_tenant_key(key).map(|id| TenantInvalidation::tenant(id, commit_ts))
        }
        TENANT_NAME_TAG => {
          parse_tenant_name_key(key).map(|name| TenantInvalidation::name(name, commit_ts))
        }
        _ => None,
      },
      SYS_TENANT_ALLOC..TENANT_TABLE_END => {
        tenant_id_of(key).map(|id| TenantInvalidation::tenant(id, commit_ts))
      }
      _ => None,
    }
  }
}
