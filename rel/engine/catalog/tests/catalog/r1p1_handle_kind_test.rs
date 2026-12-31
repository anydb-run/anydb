//! Handle-kind derivation survives a catalog descriptor roundtrip.

use core::num::NonZeroU32;
use std::error;

use anydb_base::{ColId, DatabaseId, HandleKind, OrgId, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta,
};
use anydb_spi_type::SqlType;

type TestResult = Result<(), Box<dyn error::Error>>;

fn meta_with(pg_type: Option<SqlType>) -> TableMeta {
  let mut column_li = vec![ColumnMeta::new(
    ColId::new(1),
    "k",
    pg_type.unwrap_or(SqlType::Text),
  )];
  let mut constraint_li = Vec::new();
  if let Some(_ty) = pg_type {
    column_li[0].not_null = true;
    constraint_li.push(ConstraintMeta {
      name: "t_pkey".into(),
      pg_oid: NonZeroU32::new(1).expect("non-zero oid"),
      kind: ConstraintKind::PrimaryKey,
      conenforced: true,
      conperiod: false,
      convalidated: true,
      col_li: vec![ColId::new(1)],
      expr_raw: None,
    });
  }
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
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
  }
}

#[test]
fn handle_kind_survives_descriptor_roundtrip() -> TestResult {
  for (pg_type, expected) in [
    (Some(SqlType::Int8), HandleKind::IntHandle),
    (Some(SqlType::Text), HandleKind::CommonHandle),
    (None, HandleKind::IntHandle),
  ] {
    let meta = meta_with(pg_type);
    let raw = meta.encode(1)?;
    let decoded = TableMeta::decode(&raw)?;
    assert_eq!(decoded.try_handle_kind()?, expected);
    assert_eq!(decoded, meta);
  }
  Ok(())
}
