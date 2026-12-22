//! Compile-time static `TableSchema` registry for all 21 core R03 control-plane tables.

mod identity;
mod ops;

use anydb_spi_rel::TableSchema;
use anydb_spi_type::{ColId, ColSchema, SqlType, TableId};

pub use identity::{
  CREDENTIAL_COL_VERIFIER, CREDENTIAL_SCHEMA, GLOBAL_ALLOC_SCHEMA, GLOBAL_NAME_SCHEMA,
  GLOBAL_ROUTE_SCHEMA, GRANT_SCHEMA, PRINCIPAL_MEMBER_SCHEMA, PRINCIPAL_PG_SCHEMA,
  PRINCIPAL_SCHEMA, RESOURCE_SCHEMA, TENANT_CHILD_SCHEMA, TENANT_RETIRE_TASK_SCHEMA, TENANT_SCHEMA,
};
pub use ops::{
  CRON_JOB_SCHEMA, CRON_RUN_SCHEMA, OUTBOX_SCHEMA, TRIGGER_ERROR_SCHEMA, TRIGGER_RULE_SCHEMA,
  USAGE_DELTA_SCHEMA, USAGE_META_DELTA_SCHEMA, USAGE_PUB_SCHEMA, USAGE_ROLLUP_SCHEMA,
};

/// Builds a compile-time [`ColSchema`] entry.
pub(super) const fn col(
  col_id: u32,
  name: &'static str,
  ty: SqlType,
  not_null: bool,
) -> ColSchema {
  ColSchema {
    col_id: ColId::new(col_id),
    name,
    ty,
    not_null,
  }
}

/// Ordered slice of all 21 core R03 static control-plane table schemas.
pub const CONTROL_PLANE_SCHEMA_LI: &[TableSchema] = &[
  TENANT_SCHEMA,
  PRINCIPAL_SCHEMA,
  CREDENTIAL_SCHEMA,
  RESOURCE_SCHEMA,
  GRANT_SCHEMA,
  USAGE_DELTA_SCHEMA,
  TRIGGER_RULE_SCHEMA,
  TRIGGER_ERROR_SCHEMA,
  TENANT_CHILD_SCHEMA,
  TENANT_RETIRE_TASK_SCHEMA,
  PRINCIPAL_PG_SCHEMA,
  USAGE_ROLLUP_SCHEMA,
  USAGE_PUB_SCHEMA,
  PRINCIPAL_MEMBER_SCHEMA,
  CRON_JOB_SCHEMA,
  CRON_RUN_SCHEMA,
  USAGE_META_DELTA_SCHEMA,
  OUTBOX_SCHEMA,
  GLOBAL_ALLOC_SCHEMA,
  GLOBAL_ROUTE_SCHEMA,
  GLOBAL_NAME_SCHEMA,
];

/// Looks up one static R03 control-plane table schema by reserved [`TableId`].
#[inline]
pub fn control_plane_schema(id: TableId) -> Option<&'static TableSchema> {
  CONTROL_PLANE_SCHEMA_LI
    .iter()
    .find(|schema| schema.table_id == id)
}
