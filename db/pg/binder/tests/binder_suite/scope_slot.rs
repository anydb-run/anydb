//! Scope shadowing and non-sequential column slot binding checks.

use anydb_base::{
  ColId, DatabaseId, OrgId, RoleId, SQLSTATE_UNDEFINED_COLUMN, SchemaId, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_pg_binder::SchemaSnapshotExt;
use anydb_plan::{Error, PlanIr, SchemaSnapshot, Slot, TableSnapshot};
use anydb_spi_type::SqlType;
use hipstr::LocalHipStr;

use crate::support::bind;

#[test]
fn innermost_scope_shadows_outer_column_via_bind() -> Result<(), Error> {
  let schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE outer_t (id int8, name text);\
     CREATE TABLE inner_t (id int8, val int8);",
  )?;

  let shadowed = bind(
    &schema,
    "SELECT outer_t.name FROM outer_t WHERE EXISTS (SELECT 1 FROM inner_t WHERE id = 42)",
  )?;
  assert!(
    !shadowed
      .slot_li()
      .iter()
      .any(|slot| matches!(slot, Slot::OuterRef(_))),
    "inner_t.id must shadow outer_t.id without creating an outer reference"
  );

  let correlated = bind(
    &schema,
    "SELECT outer_t.name FROM outer_t WHERE EXISTS (SELECT 1 FROM inner_t WHERE id = 42 AND name = 'ok')",
  )?;
  assert_eq!(
    correlated
      .slot_li()
      .iter()
      .filter(|slot| matches!(slot, Slot::OuterRef(_)))
      .count(),
    1,
    "only non-shadowed outer_t.name should resolve as an outer reference"
  );
  Ok(())
}

#[test]
fn non_sequential_column_ids_and_using_joins_resolve_cleanly() -> Result<(), Error> {
  let mut schema = SchemaSnapshot::from_ddl(
    "CREATE TABLE t1 (id int8, a int8, b text);\
     CREATE TABLE t2 (id int8, c int8);",
  )?;
  let joined = bind(
    &schema,
    "SELECT * FROM t1 JOIN t2 USING (id) WHERE b = 'ok' ORDER BY a",
  )?;
  let joined_ref = PlanIr::as_ref(&joined);
  let out_names: Vec<&str> = joined
    .output_li()
    .iter()
    .map(|col| joined_ref.name(col.name_id))
    .collect();
  assert_eq!(out_names, vec!["id", "a", "b", "c"]);

  let gap_meta = TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(900),
    name: LocalHipStr::from("gap_t"),
    pg_oid: FIRST_USER_OID + 900,
    phys_table_id: 900,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(10), "col_a", SqlType::Int4),
      ColumnMeta::new(ColId::new(20), "col_b", SqlType::Int4),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  };
  schema.with_table(TableSnapshot::from_meta(gap_meta));

  let gap_plan = bind(&schema, "SELECT col_a, col_b FROM gap_t WHERE col_b > 0")?;
  assert_eq!(gap_plan.output_li().len(), 2);
  let err = bind(&schema, "SELECT missing FROM gap_t")
    .err()
    .ok_or(Error::UndefinedColumn {
      name: String::from("missing").into(),
    })?;
  assert_eq!(err.sqlstate(), SQLSTATE_UNDEFINED_COLUMN);
  Ok(())
}
