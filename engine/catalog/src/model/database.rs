//! Database and tenant descriptors.

use anydb_base::{DatabaseId, RoleId, TenantId, TimeoutCeiling};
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

/// One tenant row and its non-bypassable timeout policy.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TenantMeta {
  /// Tenant identifier.
  pub tenant_id: TenantId,
  /// Tenant name.
  pub name: LocalHipStr<'static>,
  /// Logical catalog epoch bumped on every tenant-level DDL.
  pub catalog_epoch: u64,
  /// Hard upper bounds resolved against database, role and session policy.
  pub timeout_ceiling: TimeoutCeiling,
  /// Connection cap of this tenant; zero means unlimited.
  pub max_conn: u32,
  /// Whether every session of this tenant must negotiate TLS.
  pub require_tls: bool,
}

impl TenantMeta {
  /// Encodes the descriptor.
  pub fn encode(&self) -> Result<Vec<u8>> {
    codec::encode_tenant(self)
  }

  /// Decodes the descriptor.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    codec::decode_tenant(raw)
  }
}
