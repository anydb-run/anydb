//! Cache identity of one table.

use anydb_base::{DatabaseId, SchemaId, TableId, TenantId};

/// Object identity of one catalog cache entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TableKey {
  /// Tenant identifier.
  pub tenant_id: u64,
  /// Database identifier.
  pub db_id: u64,
  /// Schema identifier.
  pub schema_id: u64,
  /// Table identifier.
  pub table_id: u64,
}

impl TableKey {
  /// Builds a key from the four-level identity.
  #[inline]
  pub fn new(
    tenant_id: TenantId,
    db_id: DatabaseId,
    schema_id: SchemaId,
    table_id: TableId,
  ) -> Self {
    Self {
      tenant_id: tenant_id.get(),
      db_id: db_id.get(),
      schema_id: schema_id.get(),
      table_id: table_id.get(),
    }
  }

  /// Borrows the identity as typed identifiers.
  #[inline]
  pub fn typed(self) -> (TenantId, DatabaseId, SchemaId, TableId) {
    (
      TenantId::new(self.tenant_id),
      DatabaseId::new(self.db_id),
      SchemaId::new(self.schema_id),
      TableId::new(self.table_id),
    )
  }
}
