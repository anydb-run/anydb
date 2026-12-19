//! Canonical datum codec for unsigned 128-bit values.

use std::error;

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, ReplicaIdentity, TableMeta};

type TestResult = Result<(), Box<dyn error::Error>>;

fn table_with(value: OwnedDatum) -> TableMeta {
  let mut column = ColumnMeta::new(ColId::new(1), "v", SqlType::Uint8);
  column.default_val = Some(value);
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "t".into(),
    pg_oid: 20_000,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![column],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

#[test]
fn uint128_above_i128_max_round_trip() -> TestResult {
  for value in [
    OwnedDatum::Uint128(u128::MAX.into()),
    OwnedDatum::Uint128((i128::MAX as u128 + 1).into()),
  ] {
    let meta = table_with(value.clone());
    let decoded = TableMeta::decode(&meta.encode(1)?)?;
    assert_eq!(decoded.column_li[0].default_val, Some(value));
  }
  Ok(())
}
