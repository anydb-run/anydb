//! Test-only helpers for building detached Mode A catalog snapshots.

use anydb_base::{DatabaseId, SchemaId, ScopeId, SqlType, TableId, TenantId};
use anydb_plan::{DetachedTableSpec, TableSnapshot};

/// Description of a Mode A table built by [`shared_table`].
#[derive(Debug, Clone, Copy)]
pub struct SharedTableSpec<'a> {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning database.
  pub db_id: DatabaseId,
  /// Owning schema.
  pub schema_id: SchemaId,
  /// Logical table identifier.
  pub table_id: TableId,
  /// Table name.
  pub name: &'a str,
  /// Mode A isolation scope.
  pub scope_id: ScopeId,
  /// Shared physical template id.
  pub phys_table_id: i64,
  /// Columns in declaration order.
  pub col_li: &'a [(&'a str, SqlType)],
}

/// Convenience constructor for a Mode A table in tests.
pub fn shared_table(spec: SharedTableSpec<'_>) -> TableSnapshot {
  let SharedTableSpec {
    tenant_id,
    db_id,
    schema_id,
    table_id,
    name,
    scope_id,
    phys_table_id,
    col_li,
  } = spec;
  TableSnapshot::from_columns(DetachedTableSpec {
    tenant_id,
    db_id,
    schema_id,
    table_id,
    name,
    scope_id,
    phys_table_id,
    col_li,
  })
}
