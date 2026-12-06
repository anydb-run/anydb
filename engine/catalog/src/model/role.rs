//! Tenant-scoped roles and membership flags.

use core::fmt;

use anydb_base::{DatabaseId, RoleId, RoleScope, TenantId, TimeoutCeiling};
use hipstr::LocalHipStr;

use crate::{codec, error::Result};

/// One tenant-scoped PG role or login user.
///
/// The primary key is `(tenant_id, role_id)` and the name index is
/// `(tenant_id, name)`, so different tenants own independent namespaces and
/// can each define `app`, `readonly` or `admin` without conflicting.
#[derive(Clone, PartialEq, Eq)]
pub struct RoleMeta {
  /// Logical role identifier.
  pub role_id: RoleId,
  /// Tenant owning the role; the platform superuser uses tenant zero.
  pub tenant_id: TenantId,
  /// PostgreSQL OID exposed on the wire.
  pub pg_oid: u32,
  /// Role name inside the tenant namespace.
  pub name: LocalHipStr<'static>,
  /// Administrative breadth of the role.
  pub scope: RoleScope,
  /// Database the role is confined to, if any.
  pub allowed_db_id: Option<DatabaseId>,
  /// `rolcanlogin`.
  pub can_login: bool,
  /// `rolcreatedb`.
  pub can_create_db: bool,
  /// `rolcreaterole`.
  pub can_create_role: bool,
  /// `rolbypassrls`.
  pub bypass_rls: bool,
  /// `rolreplication`.
  pub can_replicate: bool,
  /// `rolconnlimit`; `-1` inherits the tenant connection cap.
  pub conn_limit: i32,
  /// `rolvaliduntil` in microseconds since the Unix epoch.
  pub valid_until_us: Option<i64>,
  /// SCRAM-SHA-256 verifier; `None` disables password login.
  pub scram_verifier: Option<Vec<u8>>,
  /// Hard upper bounds this role imposes on its own sessions.
  pub timeout_ceiling: TimeoutCeiling,
}

impl fmt::Debug for RoleMeta {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    // The SCRAM verifier is a credential, so it is never rendered by `{:?}`.
    f.debug_struct("RoleMeta")
      .field("role_id", &self.role_id)
      .field("tenant_id", &self.tenant_id)
      .field("pg_oid", &self.pg_oid)
      .field("name", &self.name)
      .field("scope", &self.scope)
      .field("allowed_db_id", &self.allowed_db_id)
      .field("can_login", &self.can_login)
      .field("can_create_db", &self.can_create_db)
      .field("can_create_role", &self.can_create_role)
      .field("bypass_rls", &self.bypass_rls)
      .field("can_replicate", &self.can_replicate)
      .field("conn_limit", &self.conn_limit)
      .field("valid_until_us", &self.valid_until_us)
      .field("timeout_ceiling", &self.timeout_ceiling)
      .finish_non_exhaustive()
  }
}

impl RoleMeta {
  /// Encodes the descriptor.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_role(self)
  }

  /// Decodes the descriptor.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_role(raw)
  }
}

/// Flags of one `pg_auth_members` row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RoleMemberMeta {
  /// `admin_option`.
  pub admin_option: bool,
  /// `inherit_option`, added in PostgreSQL 16.
  pub inherit_option: bool,
  /// `set_option`, added in PostgreSQL 16.
  pub set_option: bool,
}

impl RoleMemberMeta {
  /// Encodes the flags.
  pub fn encode(&self) -> [u8; 3] {
    codec::encode_role_member(self)
  }

  /// Decodes the flags.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_role_member(raw)
  }
}
