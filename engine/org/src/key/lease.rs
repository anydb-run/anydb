//! Connection-quota key layout and parser.

use anydb_base::{DatabaseId, EngineKind, NodeId, OrgId, RoleId};
use anydb_catalog::table_prefix_with;
use anydb_tuple::{ID_LEN, PREFIX_LEN};

use super::{SYS_CONN_LEASE, fixed_org_id, read_u64, record_table_id_of};

/// Handle tag of a connection-quota fence row.
const LEASE_FENCE_TAG: u8 = b'f';
/// Handle tag of a connection-quota node-slice row.
const LEASE_SLICE_TAG: u8 = b's';
/// Scope tag of an org-wide quota.
const LEASE_SCOPE_ORG: u8 = b't';
/// Scope tag of an engine-wide quota.
const LEASE_SCOPE_ENGINE: u8 = b'e';
/// Scope tag of a database-wide quota.
const LEASE_SCOPE_DATABASE: u8 = b'd';
/// Scope tag of a role-wide quota.
const LEASE_SCOPE_ROLE: u8 = b'r';

/// One of the four connection-quota dimensions.
///
/// Every layer owns its own slice keyspace, so a node that only holds an engine
/// slice cannot accidentally satisfy an org, database or role layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConnLeaseScope {
  /// Connections counted across every engine of one org.
  Org {
    /// Org owning the quota.
    org_id: OrgId,
  },
  /// Connections counted for one engine of one org.
  Engine {
    /// Org owning the quota.
    org_id: OrgId,
    /// Protocol engine whose connections are counted.
    engine: EngineKind,
  },
  /// Connections counted for one database of one engine.
  Database {
    /// Org owning the quota.
    org_id: OrgId,
    /// Protocol engine whose connections are counted.
    engine: EngineKind,
    /// Logical database identifier.
    db_id: DatabaseId,
  },
  /// Connections counted for one role of one engine.
  Role {
    /// Org owning the quota.
    org_id: OrgId,
    /// Protocol engine whose connections are counted.
    engine: EngineKind,
    /// Engine-local role identifier.
    role_id: RoleId,
  },
}

impl ConnLeaseScope {
  /// Org owning this quota scope.
  #[inline]
  pub const fn org_id(self) -> OrgId {
    match self {
      Self::Org { org_id }
      | Self::Engine { org_id, .. }
      | Self::Database { org_id, .. }
      | Self::Role { org_id, .. } => org_id,
    }
  }

  /// Scope discriminator byte.
  #[inline]
  const fn tag(self) -> u8 {
    match self {
      Self::Org { .. } => LEASE_SCOPE_ORG,
      Self::Engine { .. } => LEASE_SCOPE_ENGINE,
      Self::Database { .. } => LEASE_SCOPE_DATABASE,
      Self::Role { .. } => LEASE_SCOPE_ROLE,
    }
  }

  /// Byte length of the scope body after the org id and scope tag.
  #[inline]
  const fn body_len(self) -> usize {
    match self {
      Self::Org { .. } => 0,
      Self::Engine { .. } => 1,
      Self::Database { .. } | Self::Role { .. } => 1 + ID_LEN,
    }
  }

  /// Appends the scope body after the org id and scope tag.
  #[inline]
  fn push_body(self, out: &mut Vec<u8>) {
    match self {
      Self::Org { .. } => {}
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
  out.extend_from_slice(&scope.org_id().get().to_be_bytes());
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

/// Prefix covering every quota scope of one org.
pub fn conn_lease_org_prefix(org_id: OrgId) -> Vec<u8> {
  let mut out = table_prefix_with(SYS_CONN_LEASE, ID_LEN);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out
}

/// Parses one connection-quota key into its scope and row kind.
pub fn parse_conn_lease_key(key: &[u8]) -> Option<(ConnLeaseScope, ConnLeaseRow)> {
  if record_table_id_of(key)? != SYS_CONN_LEASE {
    return None;
  }
  let org_id = fixed_org_id(key, PREFIX_LEN)?;
  let scope_tag = *key.get(PREFIX_LEN + ID_LEN)?;
  let body = PREFIX_LEN + ID_LEN + 1;
  let (scope, row_offset) = match scope_tag {
    LEASE_SCOPE_ORG => (ConnLeaseScope::Org { org_id }, body),
    LEASE_SCOPE_ENGINE => {
      let engine = EngineKind::from_tag(*key.get(body)?)?;
      (ConnLeaseScope::Engine { org_id, engine }, body + 1)
    }
    LEASE_SCOPE_DATABASE => {
      let engine = EngineKind::from_tag(*key.get(body)?)?;
      let db_id = DatabaseId::new(read_u64(key, body + 1)?);
      (
        ConnLeaseScope::Database {
          org_id,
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
          org_id,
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
