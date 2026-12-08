//! Database and tenant descriptors.

use anydb_base::{DatabaseId, RoleId, TimeoutCeiling};
use hipstr::LocalHipStr;

use crate::{codec, error::Result};

/// One `pg_database` row.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct DatabaseMeta {
  /// PostgreSQL OID.
  pub pg_oid: u32,
  /// Logical database identifier inside the tenant.
  pub db_id: DatabaseId,
  /// Owner role.
  pub owner_role_id: RoleId,
  /// Database name.
  pub name: LocalHipStr<'static>,
  /// `datlocale`.
  pub datlocale: LocalHipStr<'static>,
  /// `datlocprovider`: `'i'`, `'c'` or `'b'`.
  pub datlocprovider: char,
  /// `pg_encoding_to_char(encoding)`.
  pub encoding: i32,
  /// `datcollate`.
  pub collate: LocalHipStr<'static>,
  /// `datctype`.
  pub ctype: LocalHipStr<'static>,
  /// Hard upper bounds this database imposes on its roles and sessions.
  pub timeout_ceiling: TimeoutCeiling,
  /// Connection cap of this database; zero inherits the tenant cap.
  pub max_conn: u32,
}

impl DatabaseMeta {
  /// Encodes the descriptor.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_database(self)
  }

  /// Decodes the descriptor.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_database(raw)
  }
}

/// Tenant policy a database descriptor must stay within.
///
/// The tenant row lives in `anydb_tenant` (`SYS_TENANT`), so the catalog cannot
/// read or lock it. Callers pass the resolved policy explicitly, which also
/// keeps the catalog free of a second tenant source of truth.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TenantPolicy {
  /// Hard upper bounds resolved against database, role and session policy.
  pub timeout_ceiling: TimeoutCeiling,
  /// Connection cap of this tenant; zero means unlimited.
  pub max_conn: u32,
}

impl TenantPolicy {
  /// Builds one tenant policy.
  #[inline]
  pub const fn new(timeout_ceiling: TimeoutCeiling, max_conn: u32) -> Self {
    Self {
      timeout_ceiling,
      max_conn,
    }
  }
}
