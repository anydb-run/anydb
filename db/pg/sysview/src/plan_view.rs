//! Planner-facing view of the static system catalog.
//!
//! [`RELATION_LI`](crate::RELATION_LI) is the single source of truth for
//! PostgreSQL virtual relations. [`virtual_relation`] materializes one of those
//! specs as the [`TableSnapshot`] the shared planner resolves names through.
//! Keeping the definitions here leaves `sql/plan` free of PostgreSQL catalog
//! tables.

use core::num::NonZeroU32;

use anydb_base::{ColId, RoleId, TableId, TierPolicy};
use anydb_catalog::{ColumnMeta, ConstraintMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_plan::{OFFLINE_DB_ID, OFFLINE_ORG_ID, TableSnapshot};

use crate::{relation_in, system_schema_of};

/// Base logical table identifier assigned to a synthesized relation.
const VIRTUAL_TABLE_BASE: u64 = 9_000_000;
/// First constraint OID reserved for virtual `NOT NULL` constraints.
const VIRTUAL_CONSTRAINT_BASE: u32 = 100_000;
/// Column stride of one relation's virtual constraint OID block.
const VIRTUAL_CONSTRAINT_STRIDE: u32 = 64;

/// Builds one synthesized system relation from the static registry.
pub fn virtual_relation(schema: &str, name: &str) -> Option<TableSnapshot> {
  let spec = relation_in(schema, name)?;
  let schema_id = system_schema_of(spec.schema)?;
  let table_id = TableId::new(VIRTUAL_TABLE_BASE.saturating_add(u64::from(spec.oid)));
  let mut column_li = Vec::with_capacity(spec.col_li.len());
  let mut constraint_li = Vec::new();
  for (index, col) in spec.col_li.iter().enumerate() {
    let col_id = ColId::new(u32::try_from(index + 1).ok()?);
    let mut column = ColumnMeta::new(col_id, col.name, col.sql_type);
    column.not_null = col.not_null;
    if col.not_null {
      let con_oid = FIRST_USER_OID
        .saturating_add(VIRTUAL_CONSTRAINT_BASE)
        .saturating_add(spec.oid.saturating_mul(VIRTUAL_CONSTRAINT_STRIDE))
        .saturating_add(col_id.get());
      constraint_li.push(ConstraintMeta::not_null(
        &format!("{}_{}_not_null", spec.name, col.name),
        NonZeroU32::new(con_oid)?,
        vec![col_id],
      ));
    }
    column_li.push(column);
  }
  let meta = TableMeta {
    org_id: OFFLINE_ORG_ID,
    db_id: OFFLINE_DB_ID,
    schema_id,
    table_id,
    name: spec.name.into(),
    pg_oid: spec.oid,
    phys_table_id: table_id.get() as i64,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li,
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  Some(TableSnapshot::from_meta(meta))
}
